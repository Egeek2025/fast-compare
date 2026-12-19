// Unit tests for nkdiff. Self-contained (no test framework dependency).
#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <memory>
#include <cstdio>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <unistd.h>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "nkdiff/diff.h"
#include "nkdiff/encode.h"
#include "nkdiff/spill_diff.h"

#include <atomic>
#include <filesystem>
#include <stdexcept>
#include <thread>

using namespace nkdiff;



static int g_failed = 0, g_checks = 0;
#define CHECK(cond)                                                        \
  do {                                                                     \
    ++g_checks;                                                            \
    if (!(cond)) {                                                         \
      ++g_failed;                                                          \
      std::fprintf(stderr, "  FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
    }                                                                      \
  } while (0)

static std::vector<std::pair<const char*, std::function<void()>>>& registry() {
  static std::vector<std::pair<const char*, std::function<void()>>> r;
  return r;
}
struct Reg {
  Reg(const char* n, std::function<void()> f) { registry().emplace_back(n, std::move(f)); }
};
#define TEST(name)                     \
  static void name();                  \
  static Reg reg_##name(#name, name);  \
  static void name()

// ---------------------------------------------------------------- helpers

static Schema mixed_schema() {
  Schema s;
  s.types = {Type::Int64, Type::String, Type::Float64, Type::Int32, Type::Bool};
  s.names = {"id", "name", "amount", "qty", "flag"};
  return s;
}

static std::string encode_one(const Schema& s, const Row& r, bool norm = true) {
  OwnedBatch b(s);
  b.append_row(r);
  std::string out;
  encode_row(s, b.view(), 0, norm, out);
  return out;
}

static uint64_t hash_one(const Schema& s, const Row& r, const HashOptions& opt = {}) {
  OwnedBatch b(s);
  b.append_row(r);
  uint64_t h;
  hash_rows(s, b.view(), opt, &h);
  return h;
}

// Splits rows into batches of `batch_rows`, grouped in `parts` partitions.
struct Table {
  std::vector<std::vector<OwnedBatch>> parts;
  std::vector<std::unique_ptr<VectorSource>> sources;
  std::vector<TableSource*> ptrs;
  Table(const Schema& s, const std::vector<Row>& rows, size_t parts_n = 1, size_t batch_rows = 7) {
    parts.resize(parts_n);
    for (size_t i = 0; i < rows.size(); ++i) {
      auto& p = parts[i % parts_n];
      if (p.empty() || p.back().num_rows >= batch_rows) p.emplace_back(s);
      p.back().append_row(rows[i]);
    }
    for (auto& p : parts) sources.push_back(std::make_unique<VectorSource>(&p));
    for (auto& s2 : sources) ptrs.push_back(s2.get());
  }
};

// Net multiset difference keyed by canonical encoding: >0 left extra, <0 right extra.
using Net = std::map<std::string, int64_t>;

static Net reference_diff(const Schema& s, const std::vector<Row>& left, const std::vector<Row>& right) {
  Net m;
  for (const auto& r : left) m[encode_one(s, r)] += 1;
  for (const auto& r : right) m[encode_one(s, r)] -= 1;
  for (auto it = m.begin(); it != m.end();) it = it->second == 0 ? m.erase(it) : std::next(it);
  return m;
}

static Net sink_to_net(const Schema& s, const MemorySink& sink, bool* dup_key = nullptr) {
  Net m;
  for (const auto& r : sink.rows()) {
    std::string k = encode_one(s, r.values);
    if (m.count(k) && dup_key) *dup_key = true;
    m[k] += r.side == Side::LeftExtra ? static_cast<int64_t>(r.count) : -static_cast<int64_t>(r.count);
  }
  return m;
}

static DiffStats run_diff(const Schema& s, const std::vector<Row>& left, const std::vector<Row>& right,
                          MemorySink& sink, DiffOptions opt = {}, size_t parts = 1, size_t batch_rows = 7) {
  Table L(s, left, parts, batch_rows), R(s, right, parts, batch_rows);
  return diff_tables(s, L.ptrs, R.ptrs, sink, opt);
}

static Row R5(int64_t id, const char* name, double amt, int64_t qty, bool flag) {
  return {Value::int64(id), name ? Value::str(name) : Value::null(), Value::float64(amt), Value::int64(qty),
          Value::boolean(flag)};
}

// ---------------------------------------------------------------- hashing / encoding

TEST(null_empty_zero_and_literal_null_all_differ) {
  Schema s;
  s.types = {Type::String, Type::Int64};
  std::vector<Row> rows = {
      {Value::null(), Value::int64(0)},
      {Value::str(""), Value::int64(0)},
      {Value::str("NULL"), Value::int64(0)},
      {Value::str("0"), Value::int64(0)},
      {Value::null(), Value::null()},
      {Value::str(""), Value::null()},
  };
  std::vector<uint64_t> hs;
  std::vector<std::string> es;
  for (auto& r : rows) {
    hs.push_back(hash_one(s, r));
    es.push_back(encode_one(s, r));
  }
  for (size_t i = 0; i < rows.size(); ++i)
    for (size_t j = i + 1; j < rows.size(); ++j) {
      CHECK(hs[i] != hs[j]);
      CHECK(es[i] != es[j]);
    }
}

TEST(column_order_and_value_shift_differ) {
  Schema s;
  s.types = {Type::String, Type::String};
  // ("ab","c") vs ("a","bc") vs ("c","ab"): concatenation would make the first two equal
  uint64_t a = hash_one(s, {Value::str("ab"), Value::str("c")});
  uint64_t b = hash_one(s, {Value::str("a"), Value::str("bc")});
  uint64_t c = hash_one(s, {Value::str("c"), Value::str("ab")});
  CHECK(a != b);
  CHECK(a != c);
  CHECK(b != c);
  Schema t;
  t.types = {Type::Int64, Type::Int64};
  CHECK(hash_one(t, {Value::int64(1), Value::int64(2)}) != hash_one(t, {Value::int64(2), Value::int64(1)}));
  CHECK(hash_one(t, {Value::null(), Value::int64(1)}) != hash_one(t, {Value::int64(1), Value::null()}));
}

TEST(string_length_is_part_of_hash) {
  Schema s;
  s.types = {Type::String};
  CHECK(hash_one(s, {Value::str("ab")}) != hash_one(s, {Value::str(std::string("ab\0", 3))}));
  CHECK(hash_one(s, {Value::str(std::string(8, '\0'))}) != hash_one(s, {Value::str("")}));
  CHECK(hash_one(s, {Value::str(std::string(16, 'x'))}) != hash_one(s, {Value::str(std::string(17, 'x'))}));
}

TEST(float_normalization) {
  Schema s;
  s.types = {Type::Float64};
  double nan1 = std::numeric_limits<double>::quiet_NaN();
  double nan2 = -std::nan("123");
  CHECK(hash_one(s, {Value::float64(0.0)}) == hash_one(s, {Value::float64(-0.0)}));
  CHECK(hash_one(s, {Value::float64(nan1)}) == hash_one(s, {Value::float64(nan2)}));
  CHECK(encode_one(s, {Value::float64(0.0)}) == encode_one(s, {Value::float64(-0.0)}));
  CHECK(encode_one(s, {Value::float64(nan1)}) == encode_one(s, {Value::float64(nan2)}));
  HashOptions raw;
  raw.normalize_float = false;
  CHECK(hash_one(s, {Value::float64(0.0)}, raw) != hash_one(s, {Value::float64(-0.0)}, raw));
  CHECK(hash_one(s, {Value::float64(1.5)}) != hash_one(s, {Value::float64(2.5)}));
}

TEST(hash_is_independent_of_batching) {
  Schema s = mixed_schema();
  std::vector<Row> rows;
  for (int i = 0; i < 100; ++i)
    rows.push_back(R5(i, i % 3 ? "x" : nullptr, i * 0.5, i % 7, i % 2));
  OwnedBatch all(s);
  for (auto& r : rows) all.append_row(r);
  std::vector<uint64_t> h(rows.size());
  hash_rows(s, all.view(), {}, h.data());
  for (size_t i = 0; i < rows.size(); ++i) CHECK(h[i] == hash_one(s, rows[i]));
}

TEST(encoding_roundtrip) {
  Schema s = mixed_schema();
  Row r = R5(-42, "héllo, \"world\"", 3.25, -7, true);
  Row d = decode_row(s, encode_one(s, r));
  CHECK(d.size() == 5);
  CHECK(d[0].i == -42 && d[1].s == "héllo, \"world\"" && d[2].d == 3.25 && d[3].i == -7 && d[4].i == 1);
  Row n = {Value::null(), Value::str(""), Value::null(), Value::null(), Value::null()};
  Row dn = decode_row(s, encode_one(s, n));
  CHECK(dn[0].is_null && !dn[1].is_null && dn[1].s.empty() && dn[4].is_null);
}

// ---------------------------------------------------------------- fingerprints

TEST(xor_blind_spot_is_caught_by_sums) {
  // Left {A, A}, right {B, B}: same COUNT, XOR is 0 on both sides.
  Schema s = mixed_schema();
  Row A = R5(1, "a", 1.0, 1, true), B = R5(2, "b", 2.0, 2, false);
  uint64_t ha = hash_one(s, A), hb = hash_one(s, B);
  Fingerprint L(0), R(0);  // one bucket so both land together
  L.add(&ha, 1); L.add(&ha, 1);
  R.add(&hb, 1); R.add(&hb, 1);
  CHECK(L.bucket(0).count == R.bucket(0).count);
  CHECK(L.bucket(0).xr == R.bucket(0).xr);
  CHECK(mismatched_buckets(L, R, PruneCheck::kCountXor).empty());   // original design misses it
  CHECK(mismatched_buckets(L, R, PruneCheck::kFull).size() == 1);   // sums catch it

  // End to end with 0 bucket bits: COUNT+XOR prunes the only bucket and reports nothing.
  DiffOptions o;
  o.bucket_bits = 0;
  o.prune = PruneCheck::kCountXor;
  MemorySink miss;
  run_diff(s, {A, A}, {B, B}, miss, o);
  CHECK(miss.rows().empty());
  o.prune = PruneCheck::kFull;
  MemorySink hit;
  run_diff(s, {A, A}, {B, B}, hit, o);
  CHECK(sink_to_net(s, hit) == reference_diff(s, {A, A}, {B, B}));
}

TEST(mod_prime_sum_catches_power_of_two_count_change) {
  // Left has A 2^k times more than right and B 2^k times fewer. In a mod-2^64 sum,
  // 2^k * (hA - hB) can vanish when hA - hB has >= 64-k trailing zero bits.
  // Construct exactly that with raw hashes: hA - hB = 2^60, k = 4.
  uint64_t hb = 0x0123456789abcdefULL & ~(0xFULL << 60);
  uint64_t ha = hb + (1ULL << 60);
  Fingerprint L(0), R(0);
  for (int i = 0; i < 16; ++i) { L.add(&ha, 1); R.add(&hb, 1); }
  CHECK(L.bucket(0).count == R.bucket(0).count);
  CHECK(L.bucket(0).xr == R.bucket(0).xr);    // 16 copies: XOR = 0 both sides
  CHECK(L.bucket(0).sum == R.bucket(0).sum);  // 16 * 2^60 = 0 mod 2^64
  CHECK(L.bucket(0).msum != R.bucket(0).msum);
  CHECK(mismatched_buckets(L, R).size() == 1);
}

TEST(fingerprint_merge_equals_single_pass) {
  std::mt19937_64 rng(7);
  std::vector<uint64_t> h(5000);
  for (auto& x : h) x = rng();
  Fingerprint whole(8), a(8), b(8);
  whole.add(h.data(), h.size());
  a.add(h.data(), 1234);
  b.add(h.data() + 1234, h.size() - 1234);
  a.merge(b);
  CHECK(mismatched_buckets(whole, a).empty());
  CHECK(a.total_rows() == 5000);
}

// ---------------------------------------------------------------- end-to-end diff

TEST(identical_tables_with_duplicates_in_any_order) {
  Schema s = mixed_schema();
  std::vector<Row> left, right;
  for (int i = 0; i < 300; ++i) {
    Row r = R5(i % 50, i % 4 ? "n" : nullptr, (i % 9) * 1.25, i % 3, i % 2);
    left.push_back(r);
  }
  right.assign(left.rbegin(), left.rend());
  MemorySink sink;
  DiffOptions o;
  o.bucket_bits = 6;
  DiffStats st = run_diff(s, left, right, sink, o, 3, 11);
  CHECK(st.identical());
  CHECK(st.passes == 0);
  CHECK(sink.rows().empty());
  CHECK(st.left_rows == 300 && st.right_rows == 300);
}

TEST(duplicate_count_difference) {
  Schema s = mixed_schema();
  Row A = R5(1, "a", 1.0, 1, true), B = R5(2, "b", 2.0, 2, false);
  std::vector<Row> left = {A, A, A, B}, right = {A, B, B, B, B};
  MemorySink sink;
  run_diff(s, left, right, sink);
  Net got = sink_to_net(s, sink);
  CHECK(got.size() == 2);
  CHECK(got[encode_one(s, A)] == 2);   // left has 2 extra A
  CHECK(got[encode_one(s, B)] == -3);  // right has 3 extra B
  for (const auto& r : sink.rows()) {
    if (r.values[0].i == 1) CHECK(r.side == Side::LeftExtra && r.count == 2);
    if (r.values[0].i == 2) CHECK(r.side == Side::RightExtra && r.count == 3);
  }
}

TEST(update_is_delete_plus_insert) {
  Schema s = mixed_schema();
  std::vector<Row> left, right;
  for (int i = 0; i < 1000; ++i) left.push_back(R5(i, "same", i * 1.0, i, false));
  right = left;
  right[500][2] = Value::float64(500.5);  // UPDATE amount of one row
  MemorySink sink;
  DiffStats st = run_diff(s, left, right, sink, {}, 2, 64);
  CHECK(sink.rows().size() == 2);
  CHECK(st.mismatched_buckets <= 2);
  CHECK(st.stage3_rows < 10);  // only the rows of 1-2 buckets out of 4096 were looked at
  for (const auto& r : sink.rows()) {
    CHECK(r.values[0].i == 500 && r.count == 1);
    if (r.side == Side::LeftExtra) CHECK(r.values[2].d == 500.0);
    else CHECK(r.values[2].d == 500.5);
  }
}

TEST(update_of_one_duplicate_copy) {
  // Three identical copies on the left; one of them is updated on the right.
  Schema s = mixed_schema();
  Row A = R5(9, "dup", 9.0, 9, true), A2 = R5(9, "dup", 9.0, 10, true);
  MemorySink sink;
  run_diff(s, {A, A, A}, {A, A2, A}, sink);
  Net got = sink_to_net(s, sink);
  CHECK(got.size() == 2 && got[encode_one(s, A)] == 1 && got[encode_one(s, A2)] == -1);
}

TEST(null_changes_are_detected) {
  Schema s = mixed_schema();
  Row a = R5(1, nullptr, 1.0, 1, true);
  Row b = R5(1, "", 1.0, 1, true);
  Row c = a;
  c[3] = Value::null();
  MemorySink sink;
  run_diff(s, {a, b}, {b, c}, sink);
  CHECK(sink_to_net(s, sink) == reference_diff(s, {a, b}, {b, c}));
  CHECK(sink.rows().size() == 2);
}

TEST(forced_hash_collisions_still_exact) {
  // Mask the hash to 4 bits: thousands of different rows share a hash value. Stage 3
  // must still separate them by row bytes. Pruning is disabled because, with a
  // degenerate hash, fingerprints cannot be trusted (see README).
  Schema s = mixed_schema();
  std::mt19937 rng(11);
  std::vector<Row> left, right;
  for (int i = 0; i < 2000; ++i) {
    Row r = R5(rng() % 300, (rng() % 5) ? "v" : nullptr, (rng() % 4) * 0.5, rng() % 3, rng() % 2);
    left.push_back(r);
    if (rng() % 10) right.push_back(r);
    if (rng() % 17 == 0) right.push_back(R5(rng() % 300, "w", 1.0, 1, true));
  }
  DiffOptions o;
  o.bucket_bits = 0;
  o.disable_pruning = true;
  o.hash.debug_hash_mask = 0xF;
  MemorySink sink;
  DiffStats st = run_diff(s, left, right, sink, o, 2, 50);
  bool dup = false;
  CHECK(sink_to_net(s, sink, &dup) == reference_diff(s, left, right));
  CHECK(!dup);
  CHECK(st.cancel.hash_collisions > 0);
}

TEST(randomized_against_reference) {
  // Small value domains so there are many exact duplicates; random deletes,
  // inserts, updates and duplicate-count changes; various bucket bits, partition
  // counts, thread counts and memory budgets (tiny budget forces many passes).
  std::mt19937 rng(12345);
  Schema s = mixed_schema();
  const char* names[] = {"a", "b", "", "long string value that spans more than sixteen bytes", nullptr};
  auto rand_row = [&]() {
    double v = (rng() % 5) * 0.25;
    if (v == 0.0 && rng() % 2) v = -0.0;  // -0.0 must equal 0.0
    return R5(rng() % 40, names[rng() % 5], v, rng() % 3, rng() % 2);
  };
  for (int iter = 0; iter < 60; ++iter) {
    std::vector<Row> left, right;
    size_t n = 50 + rng() % 600;
    for (size_t i = 0; i < n; ++i) left.push_back(rand_row());
    for (const auto& r : left) {
      unsigned op = rng() % 100;
      if (op < 3) continue;                           // delete
      if (op < 6) { Row u = r; u[3] = Value::int64(static_cast<int64_t>(rng() % 3)); right.push_back(u); continue; }  // update
      right.push_back(r);
      if (op < 8) right.push_back(r);                 // extra duplicate
    }
    for (int k = rng() % 5; k > 0; --k) right.push_back(rand_row());  // inserts
    std::shuffle(right.begin(), right.end(), rng);
    if (iter % 7 == 0) right = left;                  // some identical cases

    DiffOptions o;
    o.bucket_bits = static_cast<int>(rng() % 13);
    o.threads = 1 + static_cast<int>(rng() % 4);
    o.memory_budget_bytes = (rng() % 2) ? 512 : (size_t{1} << 30);
    o.reuse_stage1_hashes = rng() % 2;
    MemorySink sink;
    DiffStats st = run_diff(s, left, right, sink, o, 1 + rng() % 4, 1 + rng() % 64);
    bool dup = false;
    Net expect = reference_diff(s, left, right);
    CHECK(sink_to_net(s, sink, &dup) == expect);
    CHECK(!dup);
    CHECK(st.identical() == expect.empty());
    CHECK(st.left_rows == left.size() && st.right_rows == right.size());
  }
}

TEST(passes_respect_budget) {
  Schema s = mixed_schema();
  std::vector<Row> left, right;
  for (int i = 0; i < 2000; ++i) left.push_back(R5(i, "x", 1.0, 1, true));
  for (int i = 0; i < 2000; ++i) right.push_back(R5(i, "y", 1.0, 1, true));  // everything differs
  DiffOptions o;
  o.bucket_bits = 6;
  o.memory_budget_bytes = 16 * 1024;
  MemorySink sink;
  DiffStats st = run_diff(s, left, right, sink, o, 1, 256);
  CHECK(st.passes > 1);
  CHECK(sink.rows().size() == 4000);
  CHECK(sink_to_net(s, sink) == reference_diff(s, left, right));
}

// ---------------------------------------------------------------- golden values
// Fixed inputs whose hashes must be identical on every platform and compiler (x86-64,
// aarch64; with or without -march=native). If one of these numbers changes, hashes
// written by one build no longer match another (for example fingerprint files made
// on two machines), so treat a change here as a format break.
static std::vector<Row> golden_rows() {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<Row> rows;
  rows.push_back(R5(0, "", 0.0, 0, false));
  rows.push_back(R5(-1, "a", -0.0, -1, true));
  rows.push_back(R5(std::numeric_limits<int64_t>::min(), "\xe6\x95\xb0\xe6\x8d\xae", nan, 2147483647, true));
  rows.push_back(R5(std::numeric_limits<int64_t>::max(), "exactly8", 1e300, -2147483647, false));
  rows.push_back(R5(42, "fifteen chars!!", -1.5, 7, true));
  rows.push_back({Value::null(), Value::null(), Value::null(), Value::null(), Value::null()});
  rows.push_back(R5(1, nullptr, 3.25, 0, false));
  std::string bytes;
  for (int c = 0; c < 256; ++c) bytes.push_back(static_cast<char>(c));  // high bytes: char signedness must not matter
  rows.push_back({Value::int64(9), Value::str(bytes), Value::float64(2.5), Value::int64(3), Value::boolean(true)});
  return rows;
}

TEST(golden_hashes_are_stable_across_platforms) {
  Schema s = mixed_schema();
  std::vector<Row> rows = golden_rows();
  OwnedBatch b(s);
  for (const auto& r : rows) b.append_row(r);
  std::vector<uint64_t> h(rows.size());
  hash_rows(s, b.view(), HashOptions{}, h.data());
  uint64_t enc = 0;  // hash of all encodings, pins the row encoding too
  for (size_t i = 0; i < rows.size(); ++i) {
    std::string e;
    encode_row(s, b.view(), i, true, e);
    enc = hash_bytes(e.data(), e.size(), enc);
  }
  const std::vector<uint64_t> want = {
      0xa3bd17b953935a88ULL, 0x6f6508f4738f7cacULL, 0x9a731813fc6cd256ULL, 0xc67da688fa5e5518ULL,
      0x0d47e53e96c09235ULL, 0x72a5de31872c683cULL, 0xb5923a7bc7800925ULL, 0xa312f90eaa93a824ULL};
  const uint64_t want_enc = 0xc78ebc601c351db9ULL;
  if (std::getenv("NKDIFF_PRINT_GOLDEN")) {
    for (uint64_t x : h) std::printf("0x%016llxULL, ", static_cast<unsigned long long>(x));
    std::printf("\nenc 0x%016llxULL\n", static_cast<unsigned long long>(enc));
  }
  CHECK(h == want);
  CHECK(enc == want_enc);
  CHECK(hash_bytes("fast-compare", 12, 0) == 0xe4741c3cf23d7c7bULL);
  if (std::getenv("NKDIFF_PRINT_GOLDEN"))
    std::printf("bytes 0x%016llxULL\n", static_cast<unsigned long long>(hash_bytes("fast-compare", 12, 0)));
}

// ---------------------------------------------------------------- single-pass SpillDiff

// Feeds both tables through `threads` concurrent feeders, batches of `batch_rows`.
static void feed_spill(SpillDiff& d, const Schema& s, const std::vector<Row>& left, const std::vector<Row>& right,
                       int threads, size_t batch_rows) {
  Table L(s, left, static_cast<size_t>(threads), batch_rows), R(s, right, static_cast<size_t>(threads), batch_rows);
  std::vector<std::thread> ts;
  for (int t = 0; t < threads; ++t) {
    ts.emplace_back([&, t]() {
      auto f = d.feeder();
      for (const auto& b : L.parts[static_cast<size_t>(t)]) f.add(Side::LeftExtra, b.view());
      for (const auto& b : R.parts[static_cast<size_t>(t)]) f.add(Side::RightExtra, b.view());
      f.close();
    });
  }
  for (auto& th : ts) th.join();
}

static std::string make_temp_dir() {
  static std::atomic<int> n{0};
  auto p = std::filesystem::temp_directory_path() /
           ("nkdiff-test-" + std::to_string(::getpid()) + "-" + std::to_string(n++));
  std::filesystem::create_directories(p);
  return p.string();
}

TEST(spill_diff_randomized_against_reference) {
  // Same data shapes as above; partitions 1..256, on disk and in memory, 1-4 feeders,
  // tiny flush size (many appends per partition) and the default.
  std::mt19937 rng(777);
  Schema s = mixed_schema();
  const char* names[] = {"a", "b", "", "long string value that spans more than sixteen bytes", nullptr};
  auto rand_row = [&]() {
    double v = (rng() % 5) * 0.25;
    if (v == 0.0 && rng() % 2) v = -0.0;
    return R5(rng() % 40, names[rng() % 5], v, rng() % 3, rng() % 2);
  };
  for (int iter = 0; iter < 40; ++iter) {
    std::vector<Row> left, right;
    size_t n = 50 + rng() % 800;
    for (size_t i = 0; i < n; ++i) left.push_back(rand_row());
    for (const auto& r : left) {
      unsigned op = rng() % 100;
      if (op < 3) continue;
      if (op < 6) { Row u = r; u[3] = Value::int64(static_cast<int64_t>(rng() % 3)); right.push_back(u); continue; }
      right.push_back(r);
      if (op < 8) right.push_back(r);
    }
    for (int k = rng() % 5; k > 0; --k) right.push_back(rand_row());
    std::shuffle(right.begin(), right.end(), rng);
    if (iter % 7 == 0) right = left;

    SpillDiffOptions o;
    o.partitions = 1 << (rng() % 9);
    o.threads = 1 + static_cast<int>(rng() % 4);
    o.flush_bytes = (rng() % 2) ? 1 : (64 << 10);
    const size_t subs[] = {1, 64, 4096, 512 << 10};  // 1 byte: as many sub-partitions as allowed
    o.sub_partition_bytes = subs[rng() % 4];
    std::string dir;
    if (iter % 2) o.spill_dir = dir = make_temp_dir();
    if (rng() % 2) o.compression = SpillCompression::LZ4;
    SpillDiff d(s, o);
    feed_spill(d, s, left, right, 1 + static_cast<int>(rng() % 4), 1 + rng() % 64);
    MemorySink sink;
    SpillDiffStats st = d.finish(sink);
    bool dup = false;
    Net expect = reference_diff(s, left, right);
    CHECK(sink_to_net(s, sink, &dup) == expect);
    CHECK(!dup);
    CHECK(st.rows_in[0] == left.size() && st.rows_in[1] == right.size());
    uint64_t lrows = 0, rrows = 0;
    for (const auto& [k, v] : expect) (v > 0 ? lrows : rrows) += static_cast<uint64_t>(v > 0 ? v : -v);
    CHECK(st.diff_rows[0] == lrows && st.diff_rows[1] == rrows);
    if (!dir.empty()) {
      CHECK(std::filesystem::is_empty(dir));  // partition files are removed
      std::filesystem::remove_all(dir);
    }
  }
}

TEST(spill_diff_large_partitions_with_sub_partitioning) {
  // ~300k rows per side in 2 partitions: each partition is several MB, so the default
  // sub-partition size (512 KB) regroups it into many sub-partitions.
  std::mt19937 rng(4242);
  Schema s = mixed_schema();
  std::vector<Row> left, right;
  for (int i = 0; i < 300000; ++i) {
    Row r = R5(rng() % 100000, (rng() % 7) ? "a fairly ordinary string value" : nullptr, (rng() % 50) * 0.5,
               rng() % 4, rng() % 2);
    left.push_back(r);
    unsigned op = rng() % 10;
    if (op < 6) { r[3] = Value::int64(static_cast<int64_t>(10 + rng() % 3)); }
    right.push_back(r);
    if (op == 9) right.push_back(r);
  }
  for (int mode = 0; mode < 3; ++mode) {
    SpillDiffOptions o;
    o.partitions = 2;
    o.threads = 2;
    std::string dir;
    if (mode) o.spill_dir = dir = make_temp_dir();
    if (mode == 2) o.compression = SpillCompression::LZ4;
    SpillDiff d(s, o);
    feed_spill(d, s, left, right, 3, 4096);
    MemorySink sink;
    SpillDiffStats st = d.finish(sink);
    if (mode == 1) CHECK(st.spill_bytes == st.spill_raw_bytes);
    if (mode == 2) CHECK(st.spill_bytes < st.spill_raw_bytes / 2 + st.spill_raw_bytes / 4);  // repetitive rows compress
    bool dup = false;
    CHECK(sink_to_net(s, sink, &dup) == reference_diff(s, left, right));
    CHECK(!dup);
    if (!dir.empty()) std::filesystem::remove_all(dir);
  }
}

TEST(spill_diff_forced_collisions_still_exact) {
  Schema s = mixed_schema();
  std::mt19937 rng(11);
  std::vector<Row> left, right;
  for (int i = 0; i < 3000; ++i) {
    Row r = R5(rng() % 300, (rng() % 5) ? "v" : nullptr, (rng() % 4) * 0.5, rng() % 3, rng() % 2);
    left.push_back(r);
    if (rng() % 10) right.push_back(r);
    if (rng() % 17 == 0) right.push_back(R5(rng() % 300, "w", 1.0, 1, true));
  }
  SpillDiffOptions o;
  o.partitions = 4;
  o.sub_partition_bytes = 256;                     // sub-partitions see only 2 of the 4 top bits
  o.hash.debug_hash_mask = 0xF000000000000003ULL;  // 16 distinct hash values in total
  SpillDiff d(s, o);
  feed_spill(d, s, left, right, 3, 50);
  MemorySink sink;
  SpillDiffStats st = d.finish(sink);
  bool dup = false;
  CHECK(sink_to_net(s, sink, &dup) == reference_diff(s, left, right));
  CHECK(!dup);
  CHECK(st.hash_collisions > 0);
}

namespace {
struct PartitionProbe : DiffSink {
  int partition;
  std::atomic<int>* begins;
  std::atomic<int>* ends;
  size_t reserved = 0, rows = 0;
  std::vector<DiffRow>* out;
  std::mutex* mu;
  Schema schema;
  PartitionProbe(int p, std::atomic<int>* b, std::atomic<int>* e, std::vector<DiffRow>* o, std::mutex* m)
      : partition(p), begins(b), ends(e), out(o), mu(m) {}
  void begin(const Schema& s) override { schema = s; ++*begins; }
  void reserve(size_t n) override { reserved += n; }
  void on_row(Side side, uint64_t count, const char* enc, size_t len) override {
    ++rows;
    std::lock_guard<std::mutex> g(*mu);
    out->push_back(DiffRow{side, count, decode_row(schema, enc, len)});
  }
  void finish() override {
    ++*ends;
    if (reserved != rows) throw std::runtime_error("reserve hint does not match the rows");
  }
};
}  // namespace

TEST(spill_diff_sink_per_partition) {
  Schema s = mixed_schema();
  std::vector<Row> left, right;
  for (int i = 0; i < 5000; ++i) left.push_back(R5(i, "x", 1.0, i % 7, true));
  for (int i = 0; i < 5000; ++i) right.push_back(R5(i, i % 3 ? "x" : "y", 1.0, i % 7, true));
  SpillDiffOptions o;
  o.partitions = 32;
  o.threads = 4;
  SpillDiff d(s, o);
  feed_spill(d, s, left, right, 2, 100);
  std::atomic<int> begins{0}, ends{0};
  std::vector<DiffRow> rows;
  std::mutex mu;
  std::set<int> seen;
  std::mutex seen_mu;
  SpillDiffStats st = d.finish([&](int p) {
    std::lock_guard<std::mutex> g(seen_mu);
    CHECK(seen.insert(p).second);  // one sink per partition
    return std::make_unique<PartitionProbe>(p, &begins, &ends, &rows, &mu);
  });
  CHECK(begins == ends && begins == static_cast<int>(seen.size()) && begins > 1);
  Net got;
  for (const auto& r : rows)
    got[encode_one(s, r.values)] += r.side == Side::LeftExtra ? static_cast<int64_t>(r.count) : -static_cast<int64_t>(r.count);
  CHECK(got == reference_diff(s, left, right));
  CHECK(st.diff_distinct[0] == 1667 && st.diff_distinct[1] == 1667);
}

TEST(spill_diff_identical_and_empty) {
  Schema s = mixed_schema();
  std::vector<Row> rows;
  for (int i = 0; i < 1000; ++i) rows.push_back(R5(i % 10, "x", 0.5, 1, false));
  std::vector<Row> shuffled = rows;
  std::shuffle(shuffled.begin(), shuffled.end(), std::mt19937(5));
  {
    SpillDiff d(s, SpillDiffOptions{});
    feed_spill(d, s, rows, shuffled, 2, 33);
    int sinks = 0;
    SpillDiffStats st = d.finish([&](int) { ++sinks; return std::make_unique<CountingSink>(); });
    CHECK(sinks == 0);  // no partition has a difference
    CHECK(st.diff_rows[0] == 0 && st.diff_rows[1] == 0);
    CHECK(st.rows_in[0] == 1000 && st.rows_in[1] == 1000);
  }
  {
    SpillDiff d(s, SpillDiffOptions{});
    { auto f = d.feeder(); }  // a feeder that adds nothing
    CountingSink c;
    SpillDiffStats st = d.finish(c);
    CHECK(st.rows_in[0] == 0 && c.left_distinct == 0 && c.right_distinct == 0);
  }
}

TEST(spill_diff_misuse_is_reported) {
  Schema s = mixed_schema();
  bool threw = false;
  try { SpillDiffOptions o; o.partitions = 12; SpillDiff d(s, o); } catch (const std::invalid_argument&) { threw = true; }
  CHECK(threw);
  SpillDiff d(s, SpillDiffOptions{});
  auto f = d.feeder();
  CountingSink c;
  threw = false;
  try { d.finish(c); } catch (const std::logic_error&) { threw = true; }
  CHECK(threw);  // a feeder is still open
  f.close();
  d.finish(c);
  threw = false;
  try { d.finish(c); } catch (const std::logic_error&) { threw = true; }
  CHECK(threw);  // finish twice
  CHECK(suggest_partitions(0, 1ULL << 30, 4) == 16);
  CHECK(suggest_partitions(64ULL << 30, 8ULL << 30, 4) == 128);
}

// ---------------------------------------------------------------- sinks

TEST(csv_sink_format) {
  Schema s;
  s.types = {Type::Int64, Type::String, Type::Float64};
  s.names = {"id", "note", "v"};
  std::vector<Row> left = {{Value::int64(1), Value::str("he said \"hi\", ok"), Value::float64(0.5)},
                           {Value::int64(2), Value::str(""), Value::null()}};
  std::vector<Row> right = {{Value::int64(2), Value::null(), Value::null()}};
  std::ostringstream os;
  CsvSink sink(os);
  Table L(s, left), R(s, right);
  DiffOptions o;
  o.bucket_bits = 0;  // single bucket so output order is the table's insertion order
  diff_tables(s, L.ptrs, R.ptrs, sink, o);
  std::string out = os.str();
  CHECK(out.rfind("_side,_count,id,note,v\n", 0) == 0);
  CHECK(out.find("left,1,1,\"he said \"\"hi\"\", ok\",0.5\n") != std::string::npos);
  CHECK(out.find("left,1,2,\"\",\\N\n") != std::string::npos);
  CHECK(out.find("right,1,2,\\N,\\N\n") != std::string::npos);
}

TEST(columnar_sink_chunks) {
  Schema s = mixed_schema();
  std::vector<Row> left, right;
  for (int i = 0; i < 25; ++i) left.push_back(R5(i, "l", 1.0, 1, true));
  size_t chunks = 0, rows = 0;
  bool schema_ok = false;
  ColumnarSink sink(10, [&](const Schema& os, const OwnedBatch& b) {
    ++chunks;
    rows += b.num_rows;
    schema_ok = os.num_columns() == 7 && os.names[0] == "_side" && os.names[1] == "_count";
    CHECK(b.num_rows <= 10);
    for (size_t r = 0; r < b.num_rows; ++r) {
      Row row = b.row(r);
      CHECK(row[0].i == 0 && row[1].i == 1 && row[3].s == "l");
    }
  });
  Table L(s, left), R(s, right);
  diff_tables(s, L.ptrs, R.ptrs, sink, {});
  CHECK(chunks == 3 && rows == 25 && schema_ok);
}

int main() {
  for (auto& [name, fn] : registry()) {
    int before = g_failed;
    fn();
    std::printf("%s %s\n", g_failed == before ? "[ ok ]" : "[FAIL]", name);
  }
  std::printf("\n%zu tests, %d checks, %d failed\n", registry().size(), g_checks, g_failed);
  return g_failed ? 1 : 0;
}
