// Internal: the partition store and helpers shared by SpillDiff (spill_diff.cpp) and
// KeyedDiff (keyed_diff.cpp). Not part of the public headers.
//
// Every record in a partition starts with its u64 hash; the rest of the layout is
// the caller's, so regroup() takes a function that returns a record's total size.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "lz4.h"
#include "nkdiff/spill_diff.h"

namespace nkdiff {
namespace detail {

inline double now() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline int hw_threads(int t) {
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
  std::unique_ptr<char[]> a, b, c;  // partition as read; regrouped by sub-partition; compressed file
  size_t a_cap = 0, b_cap = 0, c_cap = 0;
  std::string mem;  // in-memory mode: the partition's own buffer
  std::vector<uint64_t> sub_bytes, sub_rows, cursor;

  static char* ensure(std::unique_ptr<char[]>& buf, size_t& cap, size_t n) {
    if (cap < n) {
      cap = n + n / 4;
      buf.reset(new char[cap]);  // not value-initialized: no zero fill
    }
    return buf.get();
  }
};

// Partitions on disk (one file each, optionally LZ4 blocks) or in memory.
struct PartitionStore {
  struct Part {
    std::mutex mu;
    FILE* f = nullptr;
    std::string path;
    std::string mem;     // in-memory mode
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
  PartitionStore(const std::string& dir, int n, SpillCompression c, const char* prefix = "nkdiff-p")
      : in_memory(dir.empty()), lz4(!dir.empty() && c == SpillCompression::LZ4), parts(static_cast<size_t>(n)) {
    for (int p = 0; p < n; ++p) parts[static_cast<size_t>(p)].path = dir + "/" + prefix + std::to_string(p) + ".spill";
  }
  ~PartitionStore() {
    for (auto& p : parts) {
      if (p.f) std::fclose(p.f);
      if (!in_memory && p.bytes) std::remove(p.path.c_str());
    }
  }
  uint64_t bytes() const {
    uint64_t n = 0;
    for (const auto& p : parts) n += p.bytes;
    return n;
  }
  uint64_t raw_bytes() const {
    uint64_t n = 0;
    for (const auto& p : parts) n += p.raw;
    return n;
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

// Regroups one partition's records by the next hash bits below the partition bits
// into sub-partitions of about `sub_target` bytes (a radix pass: count, then scatter
// whole records). On return sc.sub_bytes[s]..sc.sub_bytes[s+1] is sub-partition s
// inside the returned buffer and sc.sub_rows[s] its record count.
// rec_size(p) returns the size of the record starting at p.
template <typename RecSize>
const char* regroup(const char* all, size_t nbytes, int pbits, size_t sub_target, Scratch& sc, RecSize rec_size,
                    size_t* nsub_out) {
  int sbits = 0;
  sub_target = std::max<size_t>(sub_target, 1);
  while (sbits < 16 && sbits + pbits < 64 && (nbytes >> sbits) > sub_target) ++sbits;
  const size_t nsub = size_t{1} << sbits;
  const int shift = 64 - pbits - sbits;
  const uint64_t smask = nsub - 1;
  auto sub_of = [&](uint64_t h) { return sbits ? static_cast<size_t>((h >> shift) & smask) : size_t{0}; };
  sc.sub_bytes.assign(nsub + 1, 0);
  sc.sub_rows.assign(nsub, 0);
  for (size_t pos = 0; pos < nbytes;) {
    uint64_t h;
    std::memcpy(&h, all + pos, 8);
    const size_t rec = rec_size(all + pos);
    const size_t s = sub_of(h);
    sc.sub_bytes[s + 1] += rec;
    ++sc.sub_rows[s];
    pos += rec;
  }
  for (size_t s = 0; s < nsub; ++s) sc.sub_bytes[s + 1] += sc.sub_bytes[s];
  *nsub_out = nsub;
  if (nsub == 1) return all;
  char* b = Scratch::ensure(sc.b, sc.b_cap, nbytes);
  sc.cursor.assign(sc.sub_bytes.begin(), sc.sub_bytes.end() - 1);
  for (size_t pos = 0; pos < nbytes;) {
    uint64_t h;
    std::memcpy(&h, all + pos, 8);
    const size_t rec = rec_size(all + pos);
    const size_t s = sub_of(h);
    std::memcpy(b + sc.cursor[s], all + pos, rec);
    sc.cursor[s] += rec;
    pos += rec;
  }
  return b;
}

}  // namespace detail
}  // namespace nkdiff
