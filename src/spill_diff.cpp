#include "nkdiff/spill_diff.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "nkdiff/encode.h"
#include "lz4.h"

namespace nkdiff {

namespace {

// Record layout in a partition: [u64 hash][i8 sign][u32 len][len bytes of encode_row].
constexpr size_t kHeader = 13;

double now() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

int hw_threads(int t) {
  if (t > 0) return t;
  unsigned h = std::thread::hardware_concurrency();
  return h ? static_cast<int>(h) : 1;
}

// Runs fn(worker, item) over [0, n) on `threads` threads; rethrows the first error.
template <typename Fn>
void parallel_for(size_t n, int threads, Fn fn) {
  std::atomic<size_t> next{0};
  std::atomic<bool> failed{false};
  std::exception_ptr err;
  std::mutex err_mu;
  auto worker = [&](int w) {
    try {
      for (size_t i; !failed && (i = next.fetch_add(1)) < n;) fn(w, i);
    } catch (...) {
      std::lock_guard<std::mutex> g(err_mu);
      if (!err) err = std::current_exception();
      failed = true;
    }
  };
  const int t = static_cast<int>(std::min<size_t>(static_cast<size_t>(threads), std::max<size_t>(n, 1)));
  if (t <= 1) {
    worker(0);
  } else {
    std::vector<std::thread> ts;
    for (int i = 0; i < t; ++i) ts.emplace_back(worker, i);
    for (auto& th : ts) th.join();
  }
  if (err) std::rethrow_exception(err);
}

// Per-thread working memory for finish(), reused from one partition to the next so
// large buffers are neither zero-filled nor faulted in again for every partition.
struct Scratch {
  struct E { uint64_t h; const char* p; uint32_t len; int64_t net; };
  struct D { const char* p; uint32_t len; int64_t net; };
  std::unique_ptr<char[]> a, b, c;  // partition as read; regrouped by sub-partition; compressed file
  size_t a_cap = 0, b_cap = 0, c_cap = 0;
  std::string mem;               // in-memory mode: the partition's own buffer
  std::vector<E> table;
  std::vector<D> diffs;
  std::vector<uint64_t> sub_bytes, sub_rows, cursor;

  static char* ensure(std::unique_ptr<char[]>& buf, size_t& cap, size_t n) {
    if (cap < n) {
      cap = n + n / 4;
      buf.reset(new char[cap]);  // not value-initialized: no zero fill
    }
    return buf.get();
  }
};

}  // namespace

int suggest_partitions(uint64_t estimated_spill_bytes, uint64_t memory_budget, int threads) {
  // A partition being cancelled needs its bytes plus a hash table: budget ~3x.
  uint64_t per_part = std::max<uint64_t>(memory_budget / static_cast<uint64_t>(hw_threads(threads)) / 3, 16ULL << 20);
  uint64_t want = estimated_spill_bytes / per_part + 1;
  int p = 16;
  while (static_cast<uint64_t>(p) < want && p < 4096) p <<= 1;
  return p;
}

// ---------------------------------------------------------------- partition store

struct SpillDiff::Store {
  struct Part {
    std::mutex mu;
    FILE* f = nullptr;
    std::string path;
    std::string mem;  // in-memory mode
    uint64_t bytes = 0;  // stored (compressed) bytes
    uint64_t raw = 0;    // row records before compression
  };
  bool in_memory;
  bool lz4 = false;
  std::vector<Part> parts;
  std::atomic<uint64_t> rows_in[2] = {0, 0};
  std::atomic<int> open_feeders{0};
  bool finished = false;

  // Compressed file layout: blocks of [u32 raw length][u32 compressed length][LZ4 block].
  Store(const std::string& dir, int n, SpillCompression c)
      : in_memory(dir.empty()), lz4(!dir.empty() && c == SpillCompression::LZ4), parts(static_cast<size_t>(n)) {
    for (int p = 0; p < n; ++p) parts[static_cast<size_t>(p)].path = dir + "/nkdiff-p" + std::to_string(p) + ".spill";
  }
  ~Store() {
    for (auto& p : parts) {
      if (p.f) std::fclose(p.f);
      if (!in_memory && p.bytes) std::remove(p.path.c_str());
    }
  }
  void append(int i, const std::string& buf) {
    Part& p = parts[static_cast<size_t>(i)];
    const char* data = buf.data();
    size_t size = buf.size();
    thread_local std::string cbuf;  // compressed outside the partition's lock
    if (lz4) {
      if (buf.size() > static_cast<size_t>(LZ4_MAX_INPUT_SIZE)) throw std::runtime_error("spill block too large for LZ4");
      const int raw = static_cast<int>(buf.size());
      cbuf.resize(8 + static_cast<size_t>(LZ4_compressBound(raw)));
      const int c = LZ4_compress_default(buf.data(), cbuf.data() + 8, raw, static_cast<int>(cbuf.size() - 8));
      if (c <= 0) throw std::runtime_error("LZ4 compression failed");
      const uint32_t hdr[2] = {static_cast<uint32_t>(raw), static_cast<uint32_t>(c)};
      std::memcpy(cbuf.data(), hdr, 8);
      data = cbuf.data();
      size = 8 + static_cast<size_t>(c);
    }
    std::lock_guard<std::mutex> g(p.mu);
    if (in_memory) {
      p.mem.append(buf);
    } else {
      if (!p.f) {
        p.f = std::fopen(p.path.c_str(), "wb");
        if (!p.f) throw std::runtime_error("cannot create spill file " + p.path);
      }
      if (std::fwrite(data, 1, size, p.f) != size)
        throw std::runtime_error("write to " + p.path + " failed (disk full?)");
    }
    p.bytes += size;
    p.raw += buf.size();
  }
  void close_files() {
    for (auto& p : parts)
      if (p.f) {
        int rc = std::fclose(p.f);
        p.f = nullptr;
        if (rc != 0) throw std::runtime_error("closing " + p.path + " failed (disk full?)");
      }
  }
  // Returns the partition's bytes (n of them) in `sc`'s buffers and drops the file.
  const char* load(int i, Scratch& sc, size_t& n) {
    Part& p = parts[static_cast<size_t>(i)];
    n = p.raw;
    if (n == 0) return nullptr;
    if (in_memory) {
      sc.mem.clear();
      sc.mem.swap(p.mem);
      p.bytes = p.raw = 0;
      return sc.mem.data();
    }
    char* buf = Scratch::ensure(sc.a, sc.a_cap, n);
    char* file = lz4 ? Scratch::ensure(sc.c, sc.c_cap, p.bytes) : buf;
    FILE* f = std::fopen(p.path.c_str(), "rb");
    if (!f) throw std::runtime_error("cannot open " + p.path);
    size_t got = std::fread(file, 1, p.bytes, f);
    std::fclose(f);
    if (got != p.bytes) throw std::runtime_error("short read of " + p.path);
    if (lz4) {
      size_t in = 0, out = 0;
      while (in < p.bytes) {
        uint32_t hdr[2];
        if (p.bytes - in < 8) throw std::runtime_error("corrupt spill file " + p.path);
        std::memcpy(hdr, file + in, 8);
        in += 8;
        if (hdr[1] > p.bytes - in || hdr[0] > n - out) throw std::runtime_error("corrupt spill file " + p.path);
        const int d = LZ4_decompress_safe(file + in, buf + out, static_cast<int>(hdr[1]), static_cast<int>(hdr[0]));
        if (d != static_cast<int>(hdr[0])) throw std::runtime_error("corrupt spill file " + p.path);
        in += hdr[1];
        out += hdr[0];
      }
      if (out != n) throw std::runtime_error("corrupt spill file " + p.path);
    }
    std::remove(p.path.c_str());
    p.bytes = p.raw = 0;
    return buf;
  }
};

SpillDiff::SpillDiff(Schema schema, SpillDiffOptions opts) : schema_(std::move(schema)), opts_(std::move(opts)) {
  const int n = opts_.partitions;
  if (n < 1 || n > (1 << 20) || (n & (n - 1))) throw std::invalid_argument("partitions must be a power of two");
  while ((1 << pbits_) < n) ++pbits_;
  store_ = std::make_unique<Store>(opts_.spill_dir, n, opts_.compression);
}

SpillDiff::~SpillDiff() = default;

uint64_t SpillDiff::spill_bytes() const {
  uint64_t n = 0;
  for (const auto& p : store_->parts) n += p.bytes;
  return n;
}

uint64_t SpillDiff::spill_raw_bytes() const {
  uint64_t n = 0;
  for (const auto& p : store_->parts) n += p.raw;
  return n;
}

// ---------------------------------------------------------------- feeder

struct SpillDiff::Feeder::State {
  SpillDiff* owner;
  std::vector<std::string> buf;
  std::vector<uint64_t> hashes;
  uint64_t rows[2] = {0, 0};
  bool open = true;
};

SpillDiff::Feeder::Feeder(SpillDiff* owner) : s_(std::make_unique<State>()) {
  s_->owner = owner;
  s_->buf.resize(owner->store_->parts.size());
  ++owner->store_->open_feeders;
}
SpillDiff::Feeder::Feeder(Feeder&&) noexcept = default;
SpillDiff::Feeder& SpillDiff::Feeder::operator=(Feeder&& o) noexcept {
  if (this != &o) {
    try { close(); } catch (...) {}
    s_ = std::move(o.s_);
  }
  return *this;
}
SpillDiff::Feeder::~Feeder() {
  try { close(); } catch (...) {}
}

SpillDiff::Feeder SpillDiff::feeder() {
  if (store_->finished) throw std::logic_error("SpillDiff: feeder() after finish()");
  return Feeder(this);
}

void SpillDiff::Feeder::add(Side side, const Batch& batch) {
  if (!s_ || !s_->open) throw std::logic_error("SpillDiff::Feeder::add after close");
  SpillDiff& d = *s_->owner;
  const Schema& schema = d.schema_;
  if (batch.columns.size() != schema.num_columns()) throw std::invalid_argument("batch does not match the schema");
  const size_t n = batch.num_rows;
  if (n == 0) return;
  s_->hashes.resize(n);
  hash_rows(schema, batch, d.opts_.hash, s_->hashes.data());
  const int pbits = d.pbits_;
  const char sign = side == Side::LeftExtra ? 1 : -1;
  const size_t flush = d.opts_.flush_bytes;
  for (size_t r = 0; r < n; ++r) {
    const uint64_t h = s_->hashes[r];
    const size_t p = pbits ? static_cast<size_t>(h >> (64 - pbits)) : 0;
    std::string& out = s_->buf[p];
    const size_t at = out.size();
    out.append(kHeader, '\0');
    std::memcpy(&out[at], &h, 8);
    out[at + 8] = sign;
    encode_row(schema, batch, r, d.opts_.hash.normalize_float, out);
    const uint32_t len = static_cast<uint32_t>(out.size() - at - kHeader);
    std::memcpy(&out[at + 9], &len, 4);
    if (out.size() >= flush) {
      d.store_->append(static_cast<int>(p), out);
      out.clear();
    }
  }
  s_->rows[side == Side::LeftExtra ? 0 : 1] += n;
}

void SpillDiff::Feeder::close() {
  if (!s_ || !s_->open) return;
  s_->open = false;
  Store& st = *s_->owner->store_;
  st.rows_in[0] += s_->rows[0];
  st.rows_in[1] += s_->rows[1];
  --st.open_feeders;
  for (size_t p = 0; p < s_->buf.size(); ++p)
    if (!s_->buf[p].empty()) {
      st.append(static_cast<int>(p), s_->buf[p]);
      std::string().swap(s_->buf[p]);
    }
}

// ---------------------------------------------------------------- finish

SpillDiffStats SpillDiff::finish(DiffSink& sink) {
  std::mutex mu;
  sink.begin(schema_);
  auto st = run_finish([&](int, const std::function<void(DiffSink&)>& rows) {
    std::lock_guard<std::mutex> g(mu);
    rows(sink);
  });
  sink.finish();
  return st;
}

SpillDiffStats SpillDiff::finish(const SinkFactory& make_sink) {
  return run_finish([&](int p, const std::function<void(DiffSink&)>& rows) {
    std::unique_ptr<DiffSink> sink = make_sink(p);
    if (!sink) throw std::invalid_argument("SpillDiff: sink factory returned null");
    sink->begin(schema_);
    rows(*sink);
    sink->finish();
  });
}

SpillDiffStats SpillDiff::run_finish(
    const std::function<void(int, const std::function<void(DiffSink&)>&)>& emit) {
  Store& st = *store_;
  if (st.finished) throw std::logic_error("SpillDiff: finish() called twice");
  if (st.open_feeders.load() != 0) throw std::logic_error("SpillDiff: close every feeder before finish()");
  st.finished = true;
  st.close_files();

  SpillDiffStats res;
  res.partitions = opts_.partitions;
  res.rows_in[0] = st.rows_in[0];
  res.rows_in[1] = st.rows_in[1];
  res.spill_bytes = spill_bytes();
  res.spill_raw_bytes = spill_raw_bytes();
  const double t0 = now();
  std::mutex stat_mu;

  const int threads = hw_threads(opts_.threads);
  std::vector<Scratch> scratch(static_cast<size_t>(std::max(threads, 1)));
  parallel_for(st.parts.size(), threads, [&](int w, size_t pi) {
    const int p = static_cast<int>(pi);
    Scratch& sc = scratch[static_cast<size_t>(w)];
    size_t nbytes = 0;
    const char* all = st.load(p, sc, nbytes);
    if (nbytes == 0) return;

    // 1. Regroup the partition by the next hash bits into sub-partitions that fit in
    //    cache (a radix pass: count, then scatter whole records).
    int sbits = 0;
    const size_t sub_target = std::max<size_t>(opts_.sub_partition_bytes, 1);
    while (sbits < 16 && sbits + pbits_ < 64 && (nbytes >> sbits) > sub_target) ++sbits;
    const size_t nsub = size_t{1} << sbits;
    const int shift = 64 - pbits_ - sbits;
    const uint64_t smask = nsub - 1;
    auto sub_of = [&](uint64_t h) { return sbits ? static_cast<size_t>((h >> shift) & smask) : size_t{0}; };
    sc.sub_bytes.assign(nsub + 1, 0);
    sc.sub_rows.assign(nsub, 0);
    for (size_t pos = 0; pos < nbytes;) {
      uint64_t h;
      uint32_t len;
      std::memcpy(&h, all + pos, 8);
      std::memcpy(&len, all + pos + 9, 4);
      const size_t s = sub_of(h);
      sc.sub_bytes[s + 1] += kHeader + len;
      ++sc.sub_rows[s];
      pos += kHeader + len;
    }
    for (size_t s = 0; s < nsub; ++s) sc.sub_bytes[s + 1] += sc.sub_bytes[s];
    const char* grouped = all;
    if (nsub > 1) {
      char* b = Scratch::ensure(sc.b, sc.b_cap, nbytes);
      sc.cursor.assign(sc.sub_bytes.begin(), sc.sub_bytes.end() - 1);
      for (size_t pos = 0; pos < nbytes;) {
        uint64_t h;
        uint32_t len;
        std::memcpy(&h, all + pos, 8);
        std::memcpy(&len, all + pos + 9, 4);
        const size_t rec = kHeader + len;
        std::memcpy(b + sc.cursor[sub_of(h)], all + pos, rec);
        sc.cursor[sub_of(h)] += rec;
        pos += rec;
      }
      grouped = b;
    }

    // 2. Cancel each sub-partition with a small open-addressing table on a remix of
    //    the hash; equal hashes count as the same row only if the row bytes are equal.
    uint64_t collisions = 0;
    uint64_t drows[2] = {0, 0}, ddist[2] = {0, 0};
    sc.diffs.clear();
    for (size_t s = 0; s < nsub; ++s) {
      const size_t nrec = sc.sub_rows[s];
      if (nrec == 0) continue;
      size_t cap = 16;
      while (cap < nrec * 2) cap <<= 1;
      sc.table.assign(cap, Scratch::E{0, nullptr, 0, 0});
      Scratch::E* table = sc.table.data();
      const size_t mask = cap - 1;
      for (size_t pos = sc.sub_bytes[s], end = sc.sub_bytes[s + 1]; pos < end;) {
        uint64_t h;
        uint32_t len;
        std::memcpy(&h, grouped + pos, 8);
        const int8_t sign = static_cast<int8_t>(grouped[pos + 8]);
        std::memcpy(&len, grouped + pos + 9, 4);
        const char* rp = grouped + pos + kHeader;
        pos += kHeader + len;
        size_t i = static_cast<size_t>(mix64(h)) & mask;
        while (true) {
          Scratch::E& e = table[i];
          if (!e.p) { e = Scratch::E{h, rp, len, sign}; break; }
          if (e.h == h) {
            if (e.len == len && std::memcmp(e.p, rp, len) == 0) { e.net += sign; break; }
            ++collisions;
          }
          i = (i + 1) & mask;
        }
      }
      for (size_t i = 0; i < cap; ++i) {
        const Scratch::E& e = table[i];
        if (!e.p || e.net == 0) continue;
        sc.diffs.push_back(Scratch::D{e.p, e.len, e.net});
        const int side = e.net > 0 ? 0 : 1;
        drows[side] += static_cast<uint64_t>(e.net > 0 ? e.net : -e.net);
        ++ddist[side];
      }
    }

    // 3. Emit the differing rows, sub-partition by sub-partition, so the sink reads
    //    row bytes from one cache-sized region at a time.
    if (!sc.diffs.empty()) {
      emit(p, [&](DiffSink& sink) {
        sink.reserve(sc.diffs.size());
        for (const Scratch::D& d : sc.diffs) {
          const Side side = d.net > 0 ? Side::LeftExtra : Side::RightExtra;
          sink.on_row(side, static_cast<uint64_t>(d.net > 0 ? d.net : -d.net), d.p, d.len);
        }
      });
    }
    std::lock_guard<std::mutex> g(stat_mu);
    res.hash_collisions += collisions;
    for (int s = 0; s < 2; ++s) {
      res.diff_rows[s] += drows[s];
      res.diff_distinct[s] += ddist[s];
    }
  });
  res.seconds_finish = now() - t0;
  return res;
}

}  // namespace nkdiff
