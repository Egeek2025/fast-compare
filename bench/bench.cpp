// Benchmark on generated data.
//
// Usage: nkdiff_bench [rows_per_side=10000000] [threads=4] [change_ppm=100] [--baseline] [--bits=16]
//
// Left: N rows of an 8-column table (~1% exact duplicate rows, ~5-10% NULLs).
// Right: the same rows in a different order, with change_ppm parts per million
// of the rows deleted, updated (one column changed), duplicated, and the same
// number of new rows inserted.
// --baseline also runs a naive exact multiset diff (hash map over all encoded rows)
// to check the result and compare speed.
#include <sys/resource.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "nkdiff/diff.h"
#include "nkdiff/encode.h"

using namespace nkdiff;

static double now() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

static inline uint64_t sm(uint64_t x) {  // splitmix64
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

static Schema bench_schema() {
  Schema s;
  s.types = {Type::Int64, Type::Int64, Type::Int32, Type::Float64, Type::Bool, Type::String, Type::String, Type::Int64};
  s.names = {"order_id", "user_id", "qty", "price", "paid", "city", "note", "ts"};
  return s;
}

static const char* kCities[] = {"Taipei", "Kaohsiung", "Taichung", "Tainan", "Hsinchu", "Keelung", "Chiayi",
                                "Yilan", "Hualien", "Taitung", "Pingtung", "Miaoli", "Nantou", "Yunlin"};

// Appends the row generated from `key`; `variant` != 0 changes qty (an UPDATE).
static void append_row(OwnedBatch& b, uint64_t key, uint64_t variant) {
  uint64_t r0 = sm(key), r1 = sm(r0), r2 = sm(r1), r3 = sm(r2);
  auto& c = b.columns;
  auto push_valid = [](OwnedColumn& col, bool valid) {
    col.validity.push_back(valid ? 1 : 0);
    if (!valid) col.has_nulls = true;
  };
  push_valid(c[0], true); c[0].i64.push_back(static_cast<int64_t>(key / 3));          // not unique
  push_valid(c[1], true); c[1].i64.push_back(static_cast<int64_t>(r0 % 2000000));
  push_valid(c[2], true); c[2].i32.push_back(static_cast<int32_t>(r1 % 20 + 1 + variant * 100));  // UPDATE changes qty
  bool price_ok = (r1 >> 32) % 20 != 0;                                              // 5% NULL
  push_valid(c[3], price_ok); c[3].f64.push_back(price_ok ? (r2 % 100000) / 100.0 : 0.0);
  push_valid(c[4], true); c[4].b8.push_back(static_cast<uint8_t>(r2 >> 63));
  push_valid(c[5], true); c[5].data.append(kCities[r3 % 14]);
  c[5].offsets.push_back(static_cast<int64_t>(c[5].data.size()));
  bool note_ok = (r3 >> 40) % 10 != 0;                                               // 10% NULL
  push_valid(c[6], note_ok);
  if (note_ok) {
    char buf[64];
    int n = std::snprintf(buf, sizeof buf, "order %llu shipped via route %llu",
                          static_cast<unsigned long long>(key), static_cast<unsigned long long>(r3 % 977));
    c[6].data.append(buf, static_cast<size_t>(n));
  }
  c[6].offsets.push_back(static_cast<int64_t>(c[6].data.size()));
  push_valid(c[7], true); c[7].i64.push_back(static_cast<int64_t>(1700000000000LL + (r0 >> 40)));
  ++b.num_rows;
}

// About 1% of rows reuse an earlier key, giving exact duplicate rows.
static uint64_t key_of(uint64_t i) {
  uint64_t h = sm(i ^ 0xD0D0);
  return (h % 100 == 0 && i > 0) ? (h >> 8) % i : i;
}

struct Gen {
  Schema schema = bench_schema();
  size_t batch_rows = 65536;
  std::vector<std::vector<OwnedBatch>> left, right;  // partitions
  uint64_t deletes = 0, updates = 0, dups = 0, inserts = 0;

  void new_batch(std::vector<OwnedBatch>& part) {
    part.emplace_back(schema);
    for (auto& col : part.back().columns) col.reserve(batch_rows, 24);
  }

  void build(uint64_t n, size_t parts, uint64_t change_ppm) {
    left.assign(parts, {});
    right.assign(parts, {});
    for (uint64_t i = 0; i < n; ++i) {
      auto& p = left[(i / batch_rows) % parts];
      if (p.empty() || p.back().num_rows >= batch_rows) new_batch(p);
      append_row(p.back(), key_of(i), 0);
    }
    // Right side in a permuted order: j -> (a*j + c) mod n with gcd(a, n) = 1.
    uint64_t a = 2654435761ULL % n;
    auto gcd = [](uint64_t x, uint64_t y) { while (y) { uint64_t t = x % y; x = y; y = t; } return x; };
    while (gcd(a, n) != 1) ++a;
    uint64_t c = 12345 % n, out = 0;
    auto emit = [&](uint64_t key, uint64_t variant) {
      auto& p = right[(out / batch_rows) % parts];
      if (p.empty() || p.back().num_rows >= batch_rows) new_batch(p);
      append_row(p.back(), key, variant);
      ++out;
    };
    const uint64_t q = change_ppm;  // each kind gets change_ppm/4 per million
    for (uint64_t j = 0; j < n; ++j) {
      uint64_t i = static_cast<uint64_t>((static_cast<unsigned __int128>(a) * j + c) % n);
      uint64_t e = sm(i ^ 0xEDED) % 4000000;
      uint64_t key = key_of(i);
      if (e < q) { ++deletes; continue; }
      if (e < 2 * q) { ++updates; emit(key, 1 + e % 7); continue; }
      emit(key, 0);
      if (e < 3 * q) { ++dups; emit(key, 0); }
    }
    uint64_t ins = n * q / 4000000;
    for (uint64_t t = 0; t < ins; ++t) { emit(n + 1000000000ULL + t, 0); ++inserts; }
  }
};

static size_t bytes_of(const std::vector<std::vector<OwnedBatch>>& parts) {
  size_t s = 0;
  for (auto& p : parts)
    for (auto& b : p)
      for (auto& c : b.columns)
        s += c.validity.size() + c.i64.size() * 8 + c.i32.size() * 4 + c.f64.size() * 8 + c.b8.size() +
             c.offsets.size() * 8 + c.data.size();
  return s;
}

int main(int argc, char** argv) {
  uint64_t n = 10000000;
  int threads = 4;
  uint64_t ppm = 100;
  bool baseline = false;
  int bits = 16;
  int pos = 0;
  for (int i = 1; i < argc; ++i) {
    if (!std::strcmp(argv[i], "--baseline")) { baseline = true; continue; }
    if (!std::strncmp(argv[i], "--bits=", 7)) { bits = std::atoi(argv[i] + 7); continue; }
    if (pos == 0) n = std::strtoull(argv[i], nullptr, 10);
    else if (pos == 1) threads = std::atoi(argv[i]);
    else if (pos == 2) ppm = std::strtoull(argv[i], nullptr, 10);
    ++pos;
  }

  std::printf("rows per side %llu, threads %d, changes %llu ppm, bucket bits %d\n",
              static_cast<unsigned long long>(n), threads, static_cast<unsigned long long>(ppm), bits);
  Gen g;
  double t = now();
  g.build(n, 64, ppm);
  std::printf("generated in %.1fs: left %.0f MB, right %.0f MB in memory (columnar)\n", now() - t,
              bytes_of(g.left) / 1e6, bytes_of(g.right) / 1e6);
  std::printf("edits: %llu deletes, %llu updates, %llu extra duplicates, %llu inserts\n",
              (unsigned long long)g.deletes, (unsigned long long)g.updates, (unsigned long long)g.dups,
              (unsigned long long)g.inserts);

  std::vector<std::unique_ptr<VectorSource>> srcs;
  std::vector<TableSource*> L, R;
  for (auto& p : g.left) { srcs.push_back(std::make_unique<VectorSource>(&p)); L.push_back(srcs.back().get()); }
  for (auto& p : g.right) { srcs.push_back(std::make_unique<VectorSource>(&p)); R.push_back(srcs.back().get()); }
  const Schema& schema = g.schema;

  // Raw stage-1 hashing throughput, one thread.
  {
    std::vector<uint64_t> h(g.batch_rows);
    uint64_t rows = 0, sink = 0;
    size_t bytes = bytes_of(g.left);
    t = now();
    for (auto& p : g.left)
      for (auto& b : p) {
        Batch v = b.view();
        hash_rows(schema, v, {}, h.data());
        rows += v.num_rows;
        sink ^= h[0];
      }
    double dt = now() - t;
    std::printf("\nstage 1 hashing, 1 thread: %.2fs for %llu rows = %.1f M rows/s, %.2f GB/s (chk %llx)\n", dt,
                (unsigned long long)rows, rows / dt / 1e6, bytes / dt / 1e9, (unsigned long long)(sink & 0xff));
  }

  uint64_t lib_left = 0, lib_right = 0, lib_distinct = 0;
  struct Run { int threads; bool reuse; };
  for (Run run : {Run{1, false}, Run{threads, false}, Run{threads, true}}) {
    int th = run.threads;
    DiffOptions o;
    o.bucket_bits = bits;
    o.threads = th;
    o.reuse_stage1_hashes = run.reuse;
    CountingSink cs;
    t = now();
    DiffStats st = diff_tables(schema, L, R, cs, o);
    double dt = now() - t;
    std::printf("\nfull diff, %d thread(s)%s: %.2fs total (stage 1+2 %.2fs, stage 3 %.2fs)\n", th,
                run.reuse ? ", stage 1 hashes reused" : "", dt,
                st.seconds_stage12, st.seconds_stage3);
    std::printf("  %.1f M rows/s over both tables\n", (st.left_rows + st.right_rows) / dt / 1e6);
    std::printf("  buckets mismatched %u / %u (%.2f%%), stage 3 kept %llu of %llu rows (%.3f%%), %u pass(es), %.1f MB\n",
                st.mismatched_buckets, st.buckets, 100.0 * st.mismatched_buckets / st.buckets,
                (unsigned long long)st.stage3_rows, (unsigned long long)(st.left_rows + st.right_rows),
                100.0 * st.stage3_rows / (st.left_rows + st.right_rows), st.passes, st.stage3_peak_bytes / 1e6);
    std::printf("  diff: left extra %llu distinct / %llu rows, right extra %llu distinct / %llu rows, hash collisions %llu\n",
                (unsigned long long)cs.left_distinct, (unsigned long long)cs.left_rows,
                (unsigned long long)cs.right_distinct, (unsigned long long)cs.right_rows,
                (unsigned long long)st.cancel.hash_collisions);
    uint64_t exp_left = g.deletes + g.updates, exp_right = g.updates + g.dups + g.inserts;
    // The edit log is only an upper bound: a delete and an extra duplicate that hit two
    // copies of the same base row cancel out. --baseline gives the exact check.
    std::printf("  edit log (upper bound): left %llu, right %llu\n", (unsigned long long)exp_left,
                (unsigned long long)exp_right);
    lib_left = cs.left_rows;
    lib_right = cs.right_rows;
    lib_distinct = cs.left_distinct + cs.right_distinct;
  }

  if (baseline) {
    // Naive exact multiset diff: hash map keyed by the full encoded row.
    t = now();
    std::unordered_map<std::string, int64_t> m;
    m.reserve(n * 2);
    std::string buf;
    auto scan = [&](std::vector<std::vector<OwnedBatch>>& parts, int sign) {
      for (auto& p : parts)
        for (auto& b : p) {
          Batch v = b.view();
          for (size_t r = 0; r < v.num_rows; ++r) {
            buf.clear();
            encode_row(schema, v, r, true, buf);
            m[buf] += sign;
          }
        }
    };
    scan(g.left, +1);
    scan(g.right, -1);
    uint64_t lrows = 0, rrows = 0, distinct = 0;
    for (auto& [k, v] : m) {
      if (v > 0) lrows += static_cast<uint64_t>(v);
      else rrows += static_cast<uint64_t>(-v);
      if (v != 0) ++distinct;
    }
    std::printf("\nnaive full hash map diff, 1 thread: %.2fs, %zu distinct rows in memory; left %llu rows, right %llu rows\n",
                now() - t, m.size(), (unsigned long long)lrows, (unsigned long long)rrows);
    bool ok = lrows == lib_left && rrows == lib_right && distinct == lib_distinct;
    std::printf("  library result vs naive exact diff: %s\n", ok ? "identical counts" : "DIFFERENT");
    if (!ok) return 1;
  }
  rusage ru{};
  getrusage(RUSAGE_SELF, &ru);
  std::printf("\npeak RSS of the benchmark process (includes both generated tables): %.0f MB\n", ru.ru_maxrss / 1024.0);
  return 0;
}
