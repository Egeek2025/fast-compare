// Unit tests for nkdiff::KeyedDiff (keyed_diff.h). Self-contained, like test_main.cpp.
#include <algorithm>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <map>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <unistd.h>
#include <vector>

#include "nkdiff/encode.h"
#include "nkdiff/keyed_diff.h"

using namespace nkdiff;

static int g_failed = 0, g_checks = 0;
#define CHECK(cond)                                                          \
  do {                                                                       \
    ++g_checks;                                                              \
    if (!(cond)) {                                                           \
      ++g_failed;                                                            \
      std::fprintf(stderr, "  FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
    }                                                                        \
  } while (0)

static std::vector<std::pair<const char*, std::function<void()>>>& registry() {
  static std::vector<std::pair<const char*, std::function<void()>>> r;
  return r;
}
struct Reg {
  Reg(const char* n, std::function<void()> f) { registry().emplace_back(n, std::move(f)); }
};
#define TEST(name)                    \
  static void name();                 \
  static Reg reg_##name(#name, name); \
  static void name()

// ---------------------------------------------------------------- helpers

// Comparable form of a value (NULL < everything, -0.0 == 0.0, NaN == NaN).
using V = std::tuple<int, int64_t, double, std::string>;
static V vkey(const Value& v, Type t) {
  if (v.is_null) return {0, 0, 0.0, ""};
  if (t == Type::Float64) {
    double d = v.d;
    if (d != d) return {2, 0, 0.0, ""};
    if (d == 0.0) d = 0.0;
    return {1, 0, d, ""};
  }
  return {1, v.i, 0.0, v.s};
}
using VRow = std::vector<V>;
static VRow vrow(const Row& r, const Schema& s, const std::vector<size_t>& cols) {
  VRow o;
  for (size_t c : cols) o.push_back(vkey(r[c], s.types[c]));
  return o;
}

struct Out {
  // op: 'I', 'D', 'U', 'X'(duplicate, side in count)
  char op;
  uint64_t count;
  VRow key, val, carry;      // the row (for U: the right row)
  VRow old_val;              // U: left values
  std::vector<uint32_t> changed;
  bool operator<(const Out& o) const {
    return std::tie(op, key, val, carry, count, old_val, changed) <
           std::tie(o.op, o.key, o.val, o.carry, o.count, o.old_val, o.changed);
  }
  bool operator==(const Out& o) const { return !(*this < o) && !(o < *this); }
};

class CollectSink : public KeyedSink {
 public:
  void begin(const KeyedLayout& l) override { L = l; }
  VRow dec(int role, const char* p, uint32_t n) {
    if (L.idx[role].empty()) return {};
    Row r = decode_row(L.sub[role], p, n);
    std::vector<size_t> all(r.size());
    for (size_t i = 0; i < r.size(); ++i) all[i] = i;
    return vrow(r, L.sub[role], all);
  }
  Out mk(char op, uint64_t c, const KeyedRow& r) {
    Out o{op, c, dec(0, r.key, r.key_len), dec(1, r.val, r.val_len), dec(2, r.carry, r.carry_len), {}, {}};
    return o;
  }
  void on_insert(const KeyedRow& r, uint64_t c) override { out.push_back(mk('I', c, r)); }
  void on_delete(const KeyedRow& r, uint64_t c) override { out.push_back(mk('D', c, r)); }
  void on_update(const KeyedRow& a, const KeyedRow& b, const uint32_t* ch, size_t n) override {
    Out o = mk('U', 1, b);
    o.old_val = dec(1, a.val, a.val_len);
    o.changed.assign(ch, ch + n);
    out.push_back(o);
  }
  void on_duplicate(int side, const KeyedRow& r) override { out.push_back(mk('X', static_cast<uint64_t>(side), r)); }
  KeyedLayout L;
  std::vector<Out> out;
};

static OwnedBatch to_batch(const Schema& s, const std::vector<Row>& rows) {
  OwnedBatch b(s);
  for (const auto& r : rows) b.append_row(r);
  return b;
}

static KeyedDiffStats run_keyed(const KeyedLayout& L, const std::vector<Row>& left, const std::vector<Row>& right,
                                KeyedDiffOptions opt, CollectSink& sink, size_t batch_rows = 7, int feeders = 2) {
  KeyedDiff d(L, opt);
  std::vector<KeyedDiff::Feeder> fs;
  for (int i = 0; i < feeders; ++i) fs.push_back(d.feeder());
  int turn = 0;
  for (int side = 0; side < 2; ++side) {
    const auto& rows = side == 0 ? left : right;
    for (size_t i = 0; i < rows.size(); i += batch_rows) {
      std::vector<Row> part(rows.begin() + static_cast<long>(i),
                            rows.begin() + static_cast<long>(std::min(rows.size(), i + batch_rows)));
      OwnedBatch b = to_batch(L.schema, part);
      fs[static_cast<size_t>(turn++ % feeders)].add(side, b.view());
    }
  }
  for (auto& f : fs) f.close();
  return d.finish(sink);
}

// Reference: key mode with at most one row per key, or the Multiset policy.
static std::vector<Out> reference(const KeyedLayout& L, const std::vector<Row>& left, const std::vector<Row>& right,
                                  OnDuplicate policy) {
  const Schema& s = L.schema;
  std::map<VRow, std::vector<Row>> g[2];
  for (const auto& r : left) g[0][vrow(r, s, L.idx[0])].push_back(r);
  for (const auto& r : right) g[1][vrow(r, s, L.idx[0])].push_back(r);
  std::set<VRow> keys;
  for (auto& m : g) for (auto& [k, v] : m) keys.insert(k);
  std::vector<Out> out;
  for (const auto& k : keys) {
    auto& a = g[0][k];
    auto& b = g[1][k];
    if (L.identity_mode()) {
      // no carry in this reference
      if (a.size() > b.size()) out.push_back({'D', a.size() - b.size(), k, {}, {}, {}, {}});
      if (b.size() > a.size()) out.push_back({'I', b.size() - a.size(), k, {}, {}, {}, {}});
      continue;
    }
    if (a.size() <= 1 && b.size() <= 1) {
      if (a.empty()) out.push_back({'I', 1, k, vrow(b[0], s, L.idx[1]), vrow(b[0], s, L.idx[2]), {}, {}});
      else if (b.empty()) out.push_back({'D', 1, k, vrow(a[0], s, L.idx[1]), vrow(a[0], s, L.idx[2]), {}, {}});
      else {
        VRow va = vrow(a[0], s, L.idx[1]), vb = vrow(b[0], s, L.idx[1]);
        if (va == vb) continue;
        Out o{'U', 1, k, vb, vrow(b[0], s, L.idx[2]), va, {}};
        for (uint32_t c = 0; c < va.size(); ++c)
          if (va[c] != vb[c]) o.changed.push_back(c);
        out.push_back(o);
      }
      continue;
    }
    if (policy == OnDuplicate::Separate) {
      for (auto& r : a) out.push_back({'X', 0, k, vrow(r, s, L.idx[1]), vrow(r, s, L.idx[2]), {}, {}});
      for (auto& r : b) out.push_back({'X', 1, k, vrow(r, s, L.idx[1]), vrow(r, s, L.idx[2]), {}, {}});
      continue;
    }
    // multiset on compared values; carry of the leftover rows is not checked here
    std::multiset<VRow> ma, mb;
    for (auto& r : a) ma.insert(vrow(r, s, L.idx[1]));
    for (auto& r : b) mb.insert(vrow(r, s, L.idx[1]));
    for (auto& r : a) {
      VRow v = vrow(r, s, L.idx[1]);
      auto it = mb.find(v);
      if (it != mb.end()) { mb.erase(it); ma.erase(ma.find(v)); }
    }
    for (auto& v : ma) out.push_back({'D', 1, k, v, {}, {}, {}});
    for (auto& v : mb) out.push_back({'I', 1, k, v, {}, {}, {}});
  }
  std::sort(out.begin(), out.end());
  return out;
}

static Schema schema6() {
  Schema s;
  s.types = {Type::Int64, Type::String, Type::Float64, Type::Int32, Type::Bool, Type::String};
  s.names = {"id", "k2", "amount", "qty", "flag", "etl"};
  return s;
}

static Value rnd_val(std::mt19937_64& g, Type t, int domain) {
  if (g() % 10 == 0) return Value::null();
  int x = static_cast<int>(g() % static_cast<uint64_t>(domain));
  switch (t) {
    case Type::Int64: return Value::int64(x);
    case Type::Int32: return Value::int64(x);
    case Type::Float64: return x == 0 ? Value::float64((g() & 1) ? -0.0 : 0.0) : x == 1 ? Value::float64(NAN) : Value::float64(x * 0.5);
    case Type::Bool: return Value::boolean(x & 1);
    case Type::String: return Value::str(std::string(static_cast<size_t>(x % 3), 'a') + std::to_string(x));
  }
  return Value::null();
}

// Strips the carry columns from outputs (they are not part of the reference for dup/multiset).
static std::vector<Out> sorted(std::vector<Out> v, bool drop_carry = false) {
  for (auto& o : v)
    if (drop_carry) o.carry.clear();
  std::sort(v.begin(), v.end());
  return v;
}

// ---------------------------------------------------------------- tests

TEST(key_mode_insert_delete_update_unchanged) {
  Schema s = schema6();
  KeyedLayout L(s, {Role::Key, Role::Key, Role::Compare, Role::Compare, Role::Compare, Role::Carry});
  std::vector<Row> left = {
      {Value::int64(1), Value::str("a"), Value::float64(1.0), Value::int64(1), Value::boolean(true), Value::str("t0")},
      {Value::int64(2), Value::str("a"), Value::float64(2.0), Value::int64(2), Value::boolean(true), Value::str("t0")},
      {Value::int64(3), Value::str("a"), Value::float64(-0.0), Value::null(), Value::boolean(false), Value::str("t0")},
      {Value::int64(4), Value::null(), Value::float64(4.0), Value::int64(4), Value::boolean(false), Value::str("t0")},
  };
  std::vector<Row> right = {
      // 1 unchanged except the carried column -> unchanged
      {Value::int64(1), Value::str("a"), Value::float64(1.0), Value::int64(1), Value::boolean(true), Value::str("t1")},
      // 2: amount and flag changed
      {Value::int64(2), Value::str("a"), Value::float64(2.5), Value::int64(2), Value::boolean(false), Value::str("t1")},
      // 3: -0.0 == 0.0, NULL == NULL -> unchanged
      {Value::int64(3), Value::str("a"), Value::float64(0.0), Value::null(), Value::boolean(false), Value::str("t1")},
      // 4 (NULL key part) deleted, 5 inserted
      {Value::int64(5), Value::str("b"), Value::float64(5.0), Value::int64(5), Value::boolean(true), Value::str("t1")},
  };
  CollectSink sink;
  KeyedDiffOptions opt;
  opt.partitions = 4;
  auto st = run_keyed(L, left, right, opt, sink);
  CHECK(st.inserts == 1 && st.deletes == 1 && st.updates == 1 && st.unchanged == 2);
  CHECK(st.null_key_rows[0] == 1 && st.null_key_rows[1] == 0);
  CHECK(st.col_changed.size() == 3 && st.col_changed[0] == 1 && st.col_changed[1] == 0 && st.col_changed[2] == 1);
  CHECK(st.changed_hist[2] == 1 && st.col_only_changed[0] == 0);
  CHECK(sink.out.size() == 3);
  for (const auto& o : sink.out) {
    if (o.op == 'U') {
      CHECK((o.changed == std::vector<uint32_t>{0, 2}));
      CHECK(std::get<3>(o.carry[0]) == "t1");
    }
    if (o.op == 'D') CHECK(std::get<0>(o.key[1]) == 0);  // NULL key part kept
  }
}

TEST(key_mode_randomized_against_reference) {
  Schema s = schema6();
  for (int trial = 0; trial < 60; ++trial) {
    std::mt19937_64 g(static_cast<uint64_t>(trial) * 7919 + 1);
    const bool two_keys = trial % 2;
    std::vector<Role> roles = {Role::Key, two_keys ? Role::Key : Role::Compare, Role::Compare, Role::Compare,
                               Role::Compare, Role::Carry};
    KeyedLayout L(s, roles);
    const int n = 50 + static_cast<int>(g() % 400);
    // unique keys per side
    std::vector<Row> left, right;
    std::set<std::pair<int64_t, std::string>> used[2];
    for (int side = 0; side < 2; ++side) {
      auto& rows = side == 0 ? left : right;
      for (int i = 0; i < n; ++i) {
        Row r;
        int64_t id = static_cast<int64_t>(g() % static_cast<uint64_t>(n * 2));
        std::string k2 = two_keys ? std::to_string(g() % 3) : "";
        if (!used[side].insert({id, k2}).second) continue;
        r.push_back(Value::int64(id));
        r.push_back(two_keys ? Value::str(k2) : rnd_val(g, Type::String, 4));
        r.push_back(rnd_val(g, Type::Float64, 4));
        r.push_back(rnd_val(g, Type::Int32, 3));
        r.push_back(rnd_val(g, Type::Bool, 2));
        r.push_back(Value::str("etl" + std::to_string(side)));
        rows.push_back(r);
      }
    }
    // shuffle right order
    std::shuffle(right.begin(), right.end(), g);
    for (int parts : {1, 8}) {
      CollectSink sink;
      KeyedDiffOptions opt;
      opt.partitions = parts;
      opt.threads = 1 + trial % 3;
      opt.sub_partition_bytes = trial % 3 == 0 ? 64 : (512 << 10);
      if (trial % 4 == 0) opt.hash.debug_hash_mask = 0x7;  // force collisions
      if (trial % 5 == 0) {
        opt.spill_dir = std::filesystem::temp_directory_path().string();
        opt.compression = trial % 10 == 0 ? SpillCompression::LZ4 : SpillCompression::None;
      }
      auto st = run_keyed(L, left, right, opt, sink, 1 + trial % 13);
      auto got = sorted(sink.out);
      auto exp = reference(L, left, right, OnDuplicate::Fail);
      // the reference's I/D rows carry the carried columns; the delete's carry is the left one
      CHECK(got.size() == exp.size());
      bool same = got == exp;
      CHECK(same);
      if (!same) {
        std::fprintf(stderr, "  trial %d parts %d: got %zu exp %zu\n", trial, parts, got.size(), exp.size());
        break;
      }
      CHECK(st.rows_in[0] == left.size() && st.rows_in[1] == right.size());
      CHECK(st.unchanged + st.updates + st.deletes == left.size());
      CHECK(st.unchanged + st.updates + st.inserts == right.size());
    }
  }
}

TEST(duplicate_keys_policies) {
  Schema s;
  s.types = {Type::Int64, Type::String};
  s.names = {"id", "v"};
  KeyedLayout L(s, {Role::Key, Role::Compare});
  auto R = [](int64_t id, const char* v) { return Row{Value::int64(id), Value::str(v)}; };
  std::vector<Row> left = {R(1, "a"), R(1, "b"), R(2, "x"), R(3, "p")};
  std::vector<Row> right = {R(1, "a"), R(1, "c"), R(2, "y"), R(3, "p"), R(3, "q")};
  {
    CollectSink sink;
    KeyedDiffOptions opt;
    bool threw = false;
    std::string msg;
    try { run_keyed(L, left, right, opt, sink); } catch (const std::exception& e) { threw = true; msg = e.what(); }
    CHECK(threw && msg.find("duplicate key") != std::string::npos);
  }
  {
    CollectSink sink;
    KeyedDiffOptions opt;
    opt.on_duplicate = OnDuplicate::Separate;
    auto st = run_keyed(L, left, right, opt, sink);
    CHECK(st.dup_keys[0] == 1 && st.dup_keys[1] == 2 && st.dup_rows[0] == 2 && st.dup_rows[1] == 4);
    CHECK(st.dup_separated_rows == 7 && st.updates == 1 && st.inserts == 0 && st.deletes == 0);
    CHECK(st.dup_key_samples.size() == 3);
    CHECK(sorted(sink.out) == reference(L, left, right, OnDuplicate::Separate));
  }
  {
    CollectSink sink;
    KeyedDiffOptions opt;
    opt.on_duplicate = OnDuplicate::Multiset;
    auto st = run_keyed(L, left, right, opt, sink);
    // key 1: a matched, b deleted, c inserted; key 3: p matched, q inserted; key 2 updated
    CHECK(st.updates == 1 && st.deletes == 1 && st.inserts == 2 && st.unchanged == 2);
    CHECK(sorted(sink.out) == reference(L, left, right, OnDuplicate::Multiset));
  }
}

TEST(identity_mode_is_a_multiset_diff) {
  Schema s = schema6();
  for (int trial = 0; trial < 30; ++trial) {
    std::mt19937_64 g(static_cast<uint64_t>(trial) + 99);
    KeyedLayout L(s, std::vector<Role>(6, Role::Key));
    std::vector<Row> left, right;
    const int n = 20 + static_cast<int>(g() % 300);
    for (int side = 0; side < 2; ++side)
      for (int i = 0; i < n; ++i) {
        Row r;
        for (size_t c = 0; c < 6; ++c) r.push_back(rnd_val(g, s.types[c], 3));
        (side == 0 ? left : right).push_back(r);
      }
    CollectSink sink;
    KeyedDiffOptions opt;
    opt.partitions = trial % 2 ? 16 : 1;
    opt.threads = 2;
    if (trial % 3 == 0) opt.hash.debug_hash_mask = 0x3;
    auto st = run_keyed(L, left, right, opt, sink, 5);
    CHECK(sorted(sink.out) == reference(L, left, right, OnDuplicate::Fail));
    CHECK(st.unchanged + st.deletes == left.size() && st.unchanged + st.inserts == right.size());
    CHECK(st.updates == 0);
  }
}

TEST(identity_mode_with_carried_columns) {
  // identity = (id, v); etl is carried: copies equal in every column cancel first,
  // the surplus comes from the rest, one output row per copy.
  Schema s;
  s.types = {Type::Int64, Type::String, Type::String};
  s.names = {"id", "v", "etl"};
  KeyedLayout L(s, {Role::Key, Role::Key, Role::Carry});
  auto R = [](int64_t id, const char* v, const char* e) { return Row{Value::int64(id), Value::str(v), Value::str(e)}; };
  std::vector<Row> left = {R(1, "a", "e1"), R(1, "a", "e2"), R(2, "b", "e1"), R(3, "c", "e1"), R(4, "d", "e1")};
  std::vector<Row> right = {R(1, "a", "e1"), R(1, "a", "e2"), R(1, "a", "e3"), R(2, "b", "e9"),
                            R(4, "d", "e2"), R(4, "d", "e3"), R(5, "x", "e5")};
  CollectSink sink;
  KeyedDiffOptions opt;
  auto st = run_keyed(L, left, right, opt, sink);
  // 1: +1 copy (e3); 2: same count, carry differs -> unchanged; 3: -1; 4: +1 (e2 or e3); 5: +1
  CHECK(st.inserts == 3 && st.deletes == 1 && st.unchanged == 4 && st.updates == 0);
  std::map<int64_t, std::vector<std::string>> ins, del;
  for (const auto& o : sink.out) {
    CHECK(o.count == 1);
    (o.op == 'I' ? ins : del)[std::get<1>(o.key[0])].push_back(std::get<3>(o.carry[0]));
  }
  CHECK((ins[1] == std::vector<std::string>{"e3"}));
  CHECK(ins[4].size() == 1 && (ins[4][0] == "e2" || ins[4][0] == "e3"));
  CHECK((ins[5] == std::vector<std::string>{"e5"}));
  CHECK((del[3] == std::vector<std::string>{"e1"}));
  CHECK(ins.size() == 3 && del.size() == 1);
  CHECK(st.dup_keys[0] == 1 && st.dup_keys[1] == 2);
}

TEST(group_counts) {
  Schema s;
  s.types = {Type::Int64, Type::String, Type::Int32};
  s.names = {"id", "v", "month"};
  KeyedLayout L(s, {Role::Key, Role::Compare, Role::Carry});
  auto R = [](int64_t id, const char* v, int m) { return Row{Value::int64(id), Value::str(v), Value::int64(m)}; };
  std::vector<Row> left = {R(1, "a", 1), R(2, "b", 1), R(3, "c", 2), R(4, "d", 2)};
  std::vector<Row> right = {R(1, "a", 1), R(2, "B", 1), R(3, "c", 2), R(5, "e", 3)};
  CollectSink sink;
  KeyedDiffOptions opt;
  opt.group_column = 2;
  auto st = run_keyed(L, left, right, opt, sink);
  CHECK(st.groups.size() == 3);
  std::map<std::string, GroupCounts> g;
  for (const auto& [k, v] : st.groups) g[encoded_value_text(Type::Int32, k.data(), k.size())] = v;
  CHECK(g["1"].unchanged == 1 && g["1"].updates == 1 && g["1"].rows[0] == 2 && g["1"].rows[1] == 2);
  CHECK(g["2"].unchanged == 1 && g["2"].deletes == 1);
  CHECK(g["3"].inserts == 1 && g["3"].rows[1] == 1);
}

TEST(stats_serialize_merge) {
  KeyedDiffStats a;
  a.rows_in[0] = 5; a.inserts = 2; a.col_changed = {1, 2}; a.changed_hist = {0, 3, 1};
  a.dup_key_samples = {"id=1"};
  a.groups["x"].inserts = 4;
  a.seconds_finish = 1.5;
  KeyedDiffStats b = KeyedDiffStats::deserialize(a.serialize());
  CHECK(b.rows_in[0] == 5 && b.inserts == 2 && b.col_changed == a.col_changed && b.changed_hist == a.changed_hist);
  CHECK(b.dup_key_samples == a.dup_key_samples && b.groups["x"].inserts == 4 && b.seconds_finish == 1.5);
  b.merge(a);
  CHECK(b.rows_in[0] == 10 && b.col_changed[1] == 4 && b.groups["x"].inserts == 8);
  bool threw = false;
  try { KeyedDiffStats::deserialize("junk"); } catch (const std::exception&) { threw = true; }
  CHECK(threw);
}

TEST(empty_and_misuse) {
  Schema s;
  s.types = {Type::Int64};
  s.names = {"id"};
  bool threw = false;
  try { KeyedLayout bad(s, {Role::Compare}); } catch (const std::exception&) { threw = true; }
  CHECK(threw);
  KeyedLayout L(s, {Role::Key});
  CollectSink sink;
  auto st = run_keyed(L, {}, {}, {}, sink);
  CHECK(sink.out.empty() && st.rows_in[0] == 0);
  KeyedDiff d(L, {});
  auto f = d.feeder();
  threw = false;
  try { d.finish(sink); } catch (const std::logic_error&) { threw = true; }
  CHECK(threw);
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
