#include "nkdiff/keyed_diff.h"

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <stdexcept>

#include "nkdiff/encode.h"
#include "spill_store.h"

namespace nkdiff {

namespace {

// Record layout in a partition:
//   [u64 key hash][u8 side][u8 pad][u32 key len][u32 val len][u32 carry len][key][val][carry]
constexpr size_t kHeader = 22;

using detail::hw_threads;
using detail::now;
using detail::parallel_for;

struct Rec {
  const char* p;
  uint8_t side() const { return static_cast<uint8_t>(p[8]); }
  uint32_t klen() const { uint32_t v; std::memcpy(&v, p + 10, 4); return v; }
  uint32_t vlen() const { uint32_t v; std::memcpy(&v, p + 14, 4); return v; }
  uint32_t clen() const { uint32_t v; std::memcpy(&v, p + 18, 4); return v; }
  uint64_t hash() const { uint64_t v; std::memcpy(&v, p, 8); return v; }
  const char* key() const { return p + kHeader; }
  const char* val() const { return p + kHeader + klen(); }
  const char* carry() const { return p + kHeader + klen() + vlen(); }
  size_t size() const { return kHeader + klen() + vlen() + clen(); }
  KeyedRow row() const {
    KeyedRow r;
    r.key = key(); r.key_len = klen();
    r.val = val(); r.val_len = vlen();
    r.carry = carry(); r.carry_len = clen();
    return r;
  }
};

size_t value_bytes(Type t, const char* p) {
  if (p[0] == 0) return 1;
  switch (t) {
    case Type::Int64:
    case Type::Float64: return 9;
    case Type::Int32: return 5;
    case Type::Bool: return 2;
    case Type::String: {
      uint32_t n;
      std::memcpy(&n, p + 1, 4);
      return 5 + n;
    }
  }
  return 1;
}

// Actions buffered while a partition is matched, emitted to the sink afterwards.
struct Action {
  enum Kind : uint8_t { Insert, Delete, Update, Dup } kind;
  uint8_t side;  // Dup only
  const char* a; // left (Delete, Update) or the row (Insert, Dup)
  const char* b; // right (Update)
  uint64_t count;
  uint32_t ch_off, ch_n;  // changed columns in Scratch::changed
};

struct Entry {
  uint64_t h;
  const char* first[2];
  uint32_t n[2];
  uint32_t mark;  // 0 = none, else 1 + index into marked list
};

struct Scratch : detail::Scratch {
  std::vector<Entry> table;
  std::vector<Action> actions;
  std::vector<uint32_t> changed;
  std::vector<uint32_t> tmp_changed;
  std::vector<std::pair<uint32_t, const char*>> marked_recs;
  KeyedDiffStats st;  // this thread's totals
};

}  // namespace

// ---------------------------------------------------------------- layout

KeyedLayout::KeyedLayout(Schema s, std::vector<Role> r) : schema(std::move(s)), roles(std::move(r)) {
  if (roles.size() != schema.num_columns()) throw std::invalid_argument("KeyedLayout: one role per column");
  for (size_t i = 0; i < roles.size(); ++i) {
    const int k = static_cast<int>(roles[i]);
    idx[k].push_back(i);
    sub[k].types.push_back(schema.types[i]);
    sub[k].names.push_back(i < schema.names.size() ? schema.names[i] : "c" + std::to_string(i));
  }
  if (idx[0].empty()) throw std::invalid_argument("KeyedLayout: at least one Key column is needed");
}

void encoded_column(const Schema& schema, const char* enc, size_t i, const char** p, size_t* len) {
  const char* q = enc;
  for (size_t c = 0; c < i; ++c) q += value_bytes(schema.types[c], q);
  *p = q;
  *len = value_bytes(schema.types[i], q);
}

std::string encoded_value_text(Type t, const char* p, size_t len) {
  if (len == 0 || p[0] == 0) return "NULL";
  char buf[64];
  switch (t) {
    case Type::Int64: {
      int64_t v; std::memcpy(&v, p + 1, 8);
      std::snprintf(buf, sizeof buf, "%" PRId64, v);
      return buf;
    }
    case Type::Int32: {
      int32_t v; std::memcpy(&v, p + 1, 4);
      std::snprintf(buf, sizeof buf, "%d", v);
      return buf;
    }
    case Type::Float64: {
      double v; std::memcpy(&v, p + 1, 8);
      std::snprintf(buf, sizeof buf, "%.17g", v);
      return buf;
    }
    case Type::Bool: return p[1] ? "true" : "false";
    case Type::String: return std::string(p + 5, len - 5);
  }
  return "";
}

// ---------------------------------------------------------------- stats

void KeyedDiffStats::merge(const KeyedDiffStats& o) {
  for (int s = 0; s < 2; ++s) {
    rows_in[s] += o.rows_in[s];
    null_key_rows[s] += o.null_key_rows[s];
    dup_keys[s] += o.dup_keys[s];
    dup_rows[s] += o.dup_rows[s];
  }
  inserts += o.inserts; deletes += o.deletes; updates += o.updates; unchanged += o.unchanged;
  insert_distinct += o.insert_distinct; delete_distinct += o.delete_distinct;
  dup_separated_rows += o.dup_separated_rows;
  auto add = [](std::vector<uint64_t>& a, const std::vector<uint64_t>& b) {
    if (a.size() < b.size()) a.resize(b.size(), 0);
    for (size_t i = 0; i < b.size(); ++i) a[i] += b[i];
  };
  add(col_changed, o.col_changed);
  add(col_only_changed, o.col_only_changed);
  add(changed_hist, o.changed_hist);
  for (const auto& k : o.dup_key_samples)
    if (dup_key_samples.size() < 20) dup_key_samples.push_back(k);
  for (const auto& [k, g] : o.groups) {
    GroupCounts& t = groups[k];
    t.rows[0] += g.rows[0]; t.rows[1] += g.rows[1];
    t.inserts += g.inserts; t.deletes += g.deletes; t.updates += g.updates; t.unchanged += g.unchanged;
  }
  groups_overflow_rows += o.groups_overflow_rows;
  hash_collisions += o.hash_collisions;
  spill_bytes += o.spill_bytes;
  spill_raw_bytes += o.spill_raw_bytes;
  partitions = std::max(partitions, o.partitions);
  seconds_finish += o.seconds_finish;
}

namespace {
void put64(std::string& s, uint64_t v) { s.append(reinterpret_cast<const char*>(&v), 8); }
void put_str(std::string& s, const std::string& v) { put64(s, v.size()); s.append(v); }
void put_vec(std::string& s, const std::vector<uint64_t>& v) { put64(s, v.size()); for (uint64_t x : v) put64(s, x); }
struct Reader {
  const std::string& s;
  size_t pos = 0;
  uint64_t u64() {
    if (pos + 8 > s.size()) throw std::runtime_error("KeyedDiffStats: truncated");
    uint64_t v; std::memcpy(&v, s.data() + pos, 8); pos += 8; return v;
  }
  std::string str() {
    uint64_t n = u64();
    if (pos + n > s.size()) throw std::runtime_error("KeyedDiffStats: truncated");
    std::string v = s.substr(pos, n); pos += n; return v;
  }
  std::vector<uint64_t> vec() {
    uint64_t n = u64();
    std::vector<uint64_t> v(n);
    for (auto& x : v) x = u64();
    return v;
  }
};
constexpr uint64_t kStatsMagic = 0x6e6b73746174730aULL + 1;  // version 1
}  // namespace

std::string KeyedDiffStats::serialize() const {
  std::string s;
  put64(s, kStatsMagic);
  for (int i = 0; i < 2; ++i) { put64(s, rows_in[i]); put64(s, null_key_rows[i]); put64(s, dup_keys[i]); put64(s, dup_rows[i]); }
  for (uint64_t v : {inserts, deletes, updates, unchanged, insert_distinct, delete_distinct, dup_separated_rows,
                     groups_overflow_rows, hash_collisions, spill_bytes, spill_raw_bytes, static_cast<uint64_t>(partitions)})
    put64(s, v);
  uint64_t ms; std::memcpy(&ms, &seconds_finish, 8); put64(s, ms);
  put_vec(s, col_changed); put_vec(s, col_only_changed); put_vec(s, changed_hist);
  put64(s, dup_key_samples.size());
  for (const auto& k : dup_key_samples) put_str(s, k);
  put64(s, groups.size());
  for (const auto& [k, g] : groups) {
    put_str(s, k);
    for (uint64_t v : {g.rows[0], g.rows[1], g.inserts, g.deletes, g.updates, g.unchanged}) put64(s, v);
  }
  return s;
}

KeyedDiffStats KeyedDiffStats::deserialize(const std::string& s) {
  Reader r{s};
  if (r.u64() != kStatsMagic) throw std::runtime_error("KeyedDiffStats: not a stats blob");
  KeyedDiffStats t;
  for (int i = 0; i < 2; ++i) { t.rows_in[i] = r.u64(); t.null_key_rows[i] = r.u64(); t.dup_keys[i] = r.u64(); t.dup_rows[i] = r.u64(); }
  for (uint64_t* v : {&t.inserts, &t.deletes, &t.updates, &t.unchanged, &t.insert_distinct, &t.delete_distinct,
                      &t.dup_separated_rows, &t.groups_overflow_rows, &t.hash_collisions, &t.spill_bytes, &t.spill_raw_bytes})
    *v = r.u64();
  t.partitions = static_cast<int>(r.u64());
  uint64_t ms = r.u64(); std::memcpy(&t.seconds_finish, &ms, 8);
  t.col_changed = r.vec(); t.col_only_changed = r.vec(); t.changed_hist = r.vec();
  for (uint64_t n = r.u64(); n > 0; --n) t.dup_key_samples.push_back(r.str());
  for (uint64_t n = r.u64(); n > 0; --n) {
    std::string k = r.str();
    GroupCounts& g = t.groups[k];
    g.rows[0] = r.u64(); g.rows[1] = r.u64(); g.inserts = r.u64(); g.deletes = r.u64(); g.updates = r.u64(); g.unchanged = r.u64();
  }
  if (r.pos != s.size()) throw std::runtime_error("KeyedDiffStats: trailing bytes");
  return t;
}

// ---------------------------------------------------------------- store / feeder

struct KeyedDiff::Store : detail::PartitionStore {
  using PartitionStore::PartitionStore;
  std::atomic<uint64_t> null_keys[2] = {0, 0};
};

KeyedDiff::KeyedDiff(KeyedLayout layout, KeyedDiffOptions opts) : layout_(std::move(layout)), opts_(std::move(opts)) {
  const int n = opts_.partitions;
  if (n < 1 || n > (1 << 20) || (n & (n - 1))) throw std::invalid_argument("partitions must be a power of two");
  while ((1 << pbits_) < n) ++pbits_;
  if (opts_.group_column >= 0) {
    const size_t g = static_cast<size_t>(opts_.group_column);
    if (g >= layout_.roles.size()) throw std::invalid_argument("group_column out of range");
    group_role_ = static_cast<int>(layout_.roles[g]);
    const auto& v = layout_.idx[group_role_];
    group_pos_ = static_cast<size_t>(std::find(v.begin(), v.end(), g) - v.begin());
  }
  store_ = std::make_unique<Store>(opts_.spill_dir, n, opts_.compression, "nkdelta-p");
}

KeyedDiff::~KeyedDiff() = default;

uint64_t KeyedDiff::spill_bytes() const { return store_->bytes(); }

struct KeyedDiff::Feeder::State {
  KeyedDiff* owner;
  std::vector<std::string> buf;
  std::vector<uint64_t> hashes;
  Batch sub[3];
  uint64_t rows[2] = {0, 0};
  uint64_t null_keys[2] = {0, 0};
  bool open = true;
};

KeyedDiff::Feeder::Feeder(KeyedDiff* owner) : s_(std::make_unique<State>()) {
  s_->owner = owner;
  s_->buf.resize(owner->store_->parts.size());
  ++owner->store_->open_feeders;
}
KeyedDiff::Feeder::Feeder(Feeder&&) noexcept = default;
KeyedDiff::Feeder& KeyedDiff::Feeder::operator=(Feeder&& o) noexcept {
  if (this != &o) {
    try { close(); } catch (...) {}
    s_ = std::move(o.s_);
  }
  return *this;
}
KeyedDiff::Feeder::~Feeder() {
  try { close(); } catch (...) {}
}

KeyedDiff::Feeder KeyedDiff::feeder() {
  if (store_->finished) throw std::logic_error("KeyedDiff: feeder() after finish()");
  return Feeder(this);
}

void KeyedDiff::Feeder::add(int side, const Batch& batch) {
  if (!s_ || !s_->open) throw std::logic_error("KeyedDiff::Feeder::add after close");
  if (side != 0 && side != 1) throw std::invalid_argument("side must be 0 or 1");
  KeyedDiff& d = *s_->owner;
  const KeyedLayout& L = d.layout_;
  if (batch.columns.size() != L.schema.num_columns()) throw std::invalid_argument("batch does not match the schema");
  const size_t n = batch.num_rows;
  if (n == 0) return;
  for (int k = 0; k < 3; ++k) {
    Batch& b = s_->sub[k];
    b.num_rows = n;
    b.columns.resize(L.idx[k].size());
    for (size_t i = 0; i < L.idx[k].size(); ++i) b.columns[i] = batch.columns[L.idx[k][i]];
  }
  s_->hashes.resize(n);
  hash_rows(L.sub[0], s_->sub[0], d.opts_.hash, s_->hashes.data());
  // NULL keys (key mode only: in identity mode NULL is just a value)
  if (!L.identity_mode()) {
    uint64_t nulls = 0;
    for (size_t r = 0; r < n; ++r) {
      bool any = false;
      for (const Column& c : s_->sub[0].columns) any |= (c.validity && !c.validity[r]);
      nulls += any;
    }
    s_->null_keys[side] += nulls;
  }
  const int pbits = d.pbits_;
  const size_t flush = d.opts_.flush_bytes;
  const bool norm = d.opts_.hash.normalize_float;
  for (size_t r = 0; r < n; ++r) {
    const uint64_t h = s_->hashes[r];
    const size_t p = pbits ? static_cast<size_t>(h >> (64 - pbits)) : 0;
    std::string& out = s_->buf[p];
    const size_t at = out.size();
    out.append(kHeader, '\0');
    std::memcpy(&out[at], &h, 8);
    out[at + 8] = static_cast<char>(side);
    uint32_t len[3];
    for (int k = 0; k < 3; ++k) {
      const size_t before = out.size();
      if (!L.idx[k].empty()) encode_row(L.sub[k], s_->sub[k], r, norm, out);
      len[k] = static_cast<uint32_t>(out.size() - before);
    }
    std::memcpy(&out[at + 10], len, 12);
    if (out.size() >= flush) {
      d.store_->append(static_cast<int>(p), out);
      out.clear();
    }
  }
  s_->rows[side] += n;
}

void KeyedDiff::Feeder::close() {
  if (!s_ || !s_->open) return;
  s_->open = false;
  Store& st = *s_->owner->store_;
  for (int i = 0; i < 2; ++i) {
    st.rows_in[i] += s_->rows[i];
    st.null_keys[i] += s_->null_keys[i];
  }
  --st.open_feeders;
  for (size_t p = 0; p < s_->buf.size(); ++p)
    if (!s_->buf[p].empty()) {
      st.append(static_cast<int>(p), s_->buf[p]);
      std::string().swap(s_->buf[p]);
    }
}

// ---------------------------------------------------------------- finish

KeyedDiffStats KeyedDiff::finish(KeyedSink& sink) {
  std::mutex mu;
  sink.begin(layout_);
  auto st = run_finish([&](int, const std::function<void(KeyedSink&)>& rows) {
    std::lock_guard<std::mutex> g(mu);
    rows(sink);
  });
  sink.finish();
  return st;
}

KeyedDiffStats KeyedDiff::finish(const SinkFactory& make_sink) {
  return run_finish([&](int p, const std::function<void(KeyedSink&)>& rows) {
    std::unique_ptr<KeyedSink> sink = make_sink(p);
    if (!sink) throw std::invalid_argument("KeyedDiff: sink factory returned null");
    sink->begin(layout_);
    rows(*sink);
    sink->finish();
  });
}

KeyedDiffStats KeyedDiff::run_finish(
    const std::function<void(int, const std::function<void(KeyedSink&)>&)>& emit) {
  Store& store = *store_;
  if (store.finished) throw std::logic_error("KeyedDiff: finish() called twice");
  if (store.open_feeders.load() != 0) throw std::logic_error("KeyedDiff: close every feeder before finish()");
  store.finished = true;
  store.close_files();

  const KeyedLayout& L = layout_;
  const bool identity = L.identity_mode();
  const bool has_carry = !L.idx[2].empty();
  const size_t ncmp = L.idx[1].size();
  const OnDuplicate policy = opts_.on_duplicate;
  const Schema& kschema = L.sub[0];
  const Schema& vschema = L.sub[1];

  KeyedDiffStats res;
  res.partitions = opts_.partitions;
  res.rows_in[0] = store.rows_in[0];
  res.rows_in[1] = store.rows_in[1];
  res.null_key_rows[0] = store.null_keys[0];
  res.null_key_rows[1] = store.null_keys[1];
  res.spill_bytes = store.bytes();
  res.spill_raw_bytes = store.raw_bytes();
  res.col_changed.assign(ncmp, 0);
  res.col_only_changed.assign(ncmp, 0);
  res.changed_hist.assign(ncmp + 1, 0);
  const double t0 = now();

  auto key_text = [&](const char* k) {
    std::string s;
    const char* q = k;
    for (size_t c = 0; c < kschema.num_columns(); ++c) {
      const size_t n = value_bytes(kschema.types[c], q);
      if (c) s += ", ";
      s += kschema.names[c] + "=" + encoded_value_text(kschema.types[c], q, n);
      q += n;
    }
    return s;
  };

  const int threads = hw_threads(opts_.threads);
  std::vector<Scratch> scratch(static_cast<size_t>(std::max(threads, 1)));
  for (auto& sc : scratch) {
    sc.st.col_changed.assign(ncmp, 0);
    sc.st.col_only_changed.assign(ncmp, 0);
    sc.st.changed_hist.assign(ncmp + 1, 0);
  }

  parallel_for(store.parts.size(), threads, [&](int w, size_t pi) {
    const int p = static_cast<int>(pi);
    Scratch& sc = scratch[static_cast<size_t>(w)];
    KeyedDiffStats& st = sc.st;
    size_t nbytes = 0;
    const char* all = store.load(p, sc, nbytes);
    if (nbytes == 0) return;
    size_t nsub = 0;
    const char* grouped = detail::regroup(all, nbytes, pbits_, opts_.sub_partition_bytes, sc,
                                          [](const char* r) { return Rec{r}.size(); }, &nsub);
    sc.actions.clear();
    sc.changed.clear();

    auto group_add = [&](const Entry& e, auto&& fn) {
      if (group_role_ < 0) return;
      Rec r{e.first[1] ? e.first[1] : e.first[0]};
      const char* seg = group_role_ == 0 ? r.key() : group_role_ == 1 ? r.val() : r.carry();
      const char* gp;
      size_t gl;
      encoded_column(L.sub[group_role_], seg, group_pos_, &gp, &gl);
      std::string k(gp, gl);
      auto it = st.groups.find(k);
      if (it == st.groups.end()) {
        if (st.groups.size() >= opts_.max_groups) {
          st.groups_overflow_rows += e.n[0] + e.n[1];
          return;
        }
        it = st.groups.emplace(std::move(k), GroupCounts{}).first;
      }
      GroupCounts& g = it->second;
      g.rows[0] += e.n[0];
      g.rows[1] += e.n[1];
      fn(g);
    };

    for (size_t s = 0; s < nsub; ++s) {
      const size_t nrec = sc.sub_rows[s];
      if (nrec == 0) continue;
      size_t cap = 16;
      while (cap < nrec * 2) cap <<= 1;
      sc.table.assign(cap, Entry{0, {nullptr, nullptr}, {0, 0}, 0});
      Entry* table = sc.table.data();
      const size_t mask = cap - 1;
      const size_t begin = sc.sub_bytes[s], end = sc.sub_bytes[s + 1];
      auto lookup = [&](const Rec& r) -> Entry& {
        const uint64_t h = r.hash();
        const uint32_t kl = r.klen();
        size_t i = static_cast<size_t>(mix64(h)) & mask;
        while (true) {
          Entry& e = table[i];
          const char* any = e.first[0] ? e.first[0] : e.first[1];
          if (!any) { e.h = h; return e; }
          if (e.h == h) {
            Rec a{any};
            if (a.klen() == kl && std::memcmp(a.key(), r.key(), kl) == 0) return e;
            ++st.hash_collisions;
          }
          i = (i + 1) & mask;
        }
      };
      for (size_t pos = begin; pos < end;) {
        Rec r{grouped + pos};
        pos += r.size();
        Entry& e = lookup(r);
        const int sd = r.side();
        if (!e.first[sd]) e.first[sd] = r.p;
        ++e.n[sd];
      }

      // Pass over the groups.
      uint32_t nmarked = 0;
      for (size_t i = 0; i < cap; ++i) {
        Entry& e = table[i];
        if (!e.first[0] && !e.first[1]) continue;
        const uint32_t nl = e.n[0], nr = e.n[1];
        for (int sd = 0; sd < 2; ++sd)
          if (e.n[sd] > 1) {
            ++st.dup_keys[sd];
            st.dup_rows[sd] += e.n[sd];
            if (!identity && st.dup_key_samples.size() < 20) st.dup_key_samples.push_back(key_text(Rec{e.first[sd]}.key()));
          }
        if (identity) {
          const uint64_t same = std::min(nl, nr);
          st.unchanged += same;
          if (nl == nr) {
            group_add(e, [&](GroupCounts& g) { g.unchanged += same; });
            continue;
          }
          const int sd = nl > nr ? 0 : 1;
          const uint64_t surplus = sd == 0 ? nl - nr : nr - nl;
          group_add(e, [&](GroupCounts& g) {
            g.unchanged += same;
            (sd == 0 ? g.deletes : g.inserts) += surplus;
          });
          if (sd == 0) { st.deletes += surplus; ++st.delete_distinct; }
          else { st.inserts += surplus; ++st.insert_distinct; }
          if (!has_carry || (e.n[sd] == 1 && e.n[1 - sd] == 0)) {
            sc.actions.push_back(Action{sd == 0 ? Action::Delete : Action::Insert, 0, e.first[sd], nullptr, surplus, 0, 0});
          } else {
            e.mark = ++nmarked;
          }
          continue;
        }
        // key mode
        if (nl <= 1 && nr <= 1) {
          if (nl == 0) {
            ++st.inserts; ++st.insert_distinct;
            group_add(e, [](GroupCounts& g) { ++g.inserts; });
            sc.actions.push_back(Action{Action::Insert, 0, e.first[1], nullptr, 1, 0, 0});
          } else if (nr == 0) {
            ++st.deletes; ++st.delete_distinct;
            group_add(e, [](GroupCounts& g) { ++g.deletes; });
            sc.actions.push_back(Action{Action::Delete, 0, e.first[0], nullptr, 1, 0, 0});
          } else {
            Rec a{e.first[0]}, b{e.first[1]};
            const uint32_t va = a.vlen(), vb = b.vlen();
            if (va == vb && std::memcmp(a.val(), b.val(), va) == 0) {
              ++st.unchanged;
              group_add(e, [](GroupCounts& g) { ++g.unchanged; });
              continue;
            }
            const uint32_t off = static_cast<uint32_t>(sc.changed.size());
            const char* qa = a.val();
            const char* qb = b.val();
            for (size_t c = 0; c < ncmp; ++c) {
              const size_t la = value_bytes(vschema.types[c], qa), lb = value_bytes(vschema.types[c], qb);
              if (la != lb || std::memcmp(qa, qb, la) != 0) sc.changed.push_back(static_cast<uint32_t>(c));
              qa += la;
              qb += lb;
            }
            const uint32_t nch = static_cast<uint32_t>(sc.changed.size()) - off;
            ++st.updates;
            ++st.changed_hist[nch];
            for (uint32_t k = 0; k < nch; ++k) ++st.col_changed[sc.changed[off + k]];
            if (nch == 1) ++st.col_only_changed[sc.changed[off]];
            group_add(e, [](GroupCounts& g) { ++g.updates; });
            sc.actions.push_back(Action{Action::Update, 0, a.p, b.p, 1, off, nch});
          }
          continue;
        }
        // duplicated key
        if (policy == OnDuplicate::Fail) {
          const int sd = nl > 1 ? 0 : 1;
          throw std::runtime_error("duplicate key (" + key_text(Rec{e.first[sd]}.key()) + "): " +
                                   std::to_string(e.n[sd]) + " rows on the " + (sd == 0 ? "left" : "right") +
                                   " side (choose what to do with duplicate keys: separate or multiset)");
        }
        e.mark = ++nmarked;
      }

      if (nmarked == 0) continue;
      // Second pass: collect the rows of marked groups.
      sc.marked_recs.clear();
      for (size_t pos = begin; pos < end;) {
        Rec r{grouped + pos};
        pos += r.size();
        Entry& e = lookup(r);
        if (e.mark) sc.marked_recs.emplace_back(e.mark - 1, r.p);
      }
      std::stable_sort(sc.marked_recs.begin(), sc.marked_recs.end(),
                       [](const auto& x, const auto& y) { return x.first < y.first; });
      std::vector<const char*> side_recs[2];
      for (size_t i = 0; i < sc.marked_recs.size();) {
        size_t j = i;
        side_recs[0].clear();
        side_recs[1].clear();
        while (j < sc.marked_recs.size() && sc.marked_recs[j].first == sc.marked_recs[i].first) {
          Rec r{sc.marked_recs[j].second};
          side_recs[r.side()].push_back(r.p);
          ++j;
        }
        i = j;
        if (!identity && policy == OnDuplicate::Separate) {
          Entry& e = lookup(Rec{side_recs[side_recs[0].empty() ? 1 : 0][0]});
          group_add(e, [](GroupCounts&) {});
          for (int sd = 0; sd < 2; ++sd)
            for (const char* rp : side_recs[sd]) {
              sc.actions.push_back(Action{Action::Dup, static_cast<uint8_t>(sd), rp, nullptr, 1, 0, 0});
              ++st.dup_separated_rows;
            }
          continue;
        }
        // Multiset matching inside the group: identity mode matches on the carried
        // columns (so a copy that is equal in every column is not reported), key
        // mode on the compared columns. Rows are sorted by those bytes, then merged.
        auto seg = [&](const char* rp, const char** q) {
          Rec r{rp};
          *q = identity ? r.carry() : r.val();
          return identity ? r.clen() : r.vlen();
        };
        auto less = [&](const char* x, const char* y) {
          const char *qx, *qy;
          const uint32_t lx = seg(x, &qx), ly = seg(y, &qy);
          const int c = std::memcmp(qx, qy, std::min(lx, ly));
          return c != 0 ? c < 0 : lx < ly;
        };
        std::sort(side_recs[0].begin(), side_recs[0].end(), less);
        std::sort(side_recs[1].begin(), side_recs[1].end(), less);
        std::vector<const char*> rest[2];
        size_t a = 0, b = 0;
        uint64_t matched = 0;
        while (a < side_recs[0].size() || b < side_recs[1].size()) {
          if (b == side_recs[1].size() || (a < side_recs[0].size() && less(side_recs[0][a], side_recs[1][b]))) {
            rest[0].push_back(side_recs[0][a++]);
          } else if (a == side_recs[0].size() || less(side_recs[1][b], side_recs[0][a])) {
            rest[1].push_back(side_recs[1][b++]);
          } else {
            ++a; ++b; ++matched;
          }
        }
        if (identity) {
          // The surplus side keeps |nl - nr| of its unmatched rows; the other side's
          // unmatched rows pair off against the rest (they differ only in carried columns).
          const int sd = side_recs[0].size() > side_recs[1].size() ? 0 : 1;
          const size_t surplus = side_recs[sd].size() - side_recs[1 - sd].size();
          for (size_t k = 0; k < surplus; ++k)
            sc.actions.push_back(Action{sd == 0 ? Action::Delete : Action::Insert, 0, rest[sd][k], nullptr, 1, 0, 0});
        } else {
          Entry& e = lookup(Rec{side_recs[side_recs[0].empty() ? 1 : 0][0]});
          st.unchanged += matched;
          st.deletes += rest[0].size();
          st.inserts += rest[1].size();
          st.delete_distinct += rest[0].size();
          st.insert_distinct += rest[1].size();
          group_add(e, [&](GroupCounts& g) {
            g.unchanged += matched;
            g.deletes += rest[0].size();
            g.inserts += rest[1].size();
          });
          for (const char* rp : rest[0]) sc.actions.push_back(Action{Action::Delete, 0, rp, nullptr, 1, 0, 0});
          for (const char* rp : rest[1]) sc.actions.push_back(Action{Action::Insert, 0, rp, nullptr, 1, 0, 0});
        }
      }
    }

    if (!sc.actions.empty()) {
      emit(p, [&](KeyedSink& sink) {
        sink.reserve(sc.actions.size());
        for (const Action& a : sc.actions) {
          switch (a.kind) {
            case Action::Insert: sink.on_insert(Rec{a.a}.row(), a.count); break;
            case Action::Delete: sink.on_delete(Rec{a.a}.row(), a.count); break;
            case Action::Update:
              sink.on_update(Rec{a.a}.row(), Rec{a.b}.row(), sc.changed.data() + a.ch_off, a.ch_n);
              break;
            case Action::Dup: sink.on_duplicate(a.side, Rec{a.a}.row()); break;
          }
        }
      });
    }
  });

  for (auto& sc : scratch) {
    KeyedDiffStats& t = sc.st;
    t.partitions = 0;
    res.merge(t);
  }
  res.partitions = opts_.partitions;
  res.seconds_finish = now() - t0;
  return res;
}

}  // namespace nkdiff
