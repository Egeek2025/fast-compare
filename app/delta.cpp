#include "delta.h"

#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>

#include "engine.h"
#include "outcol.h"

namespace fastcmp {

namespace {

double now() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

template <typename T>
T ok(arrow::Result<T> r, const std::string& what) {
  if (!r.ok()) throw std::runtime_error(what + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}
void ok(const arrow::Status& s, const std::string& what) {
  if (!s.ok()) throw std::runtime_error(what + ": " + s.ToString());
}

template <typename Fn>
void parallel_for(size_t n, int threads, Fn fn) {
  std::atomic<size_t> next{0};
  std::exception_ptr err;
  std::mutex err_mu;
  auto worker = [&](int tid) {
    try {
      for (size_t i; (i = next.fetch_add(1)) < n;) {
        {
          std::lock_guard<std::mutex> g(err_mu);
          if (err) return;
        }
        fn(tid, i);
      }
    } catch (...) {
      std::lock_guard<std::mutex> g(err_mu);
      if (!err) err = std::current_exception();
    }
  };
  std::vector<std::thread> ts;
  for (int t = 0; t < threads; ++t) ts.emplace_back(worker, t);
  for (auto& t : ts) t.join();
  if (err) std::rethrow_exception(err);
}

std::string lower(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

void skip_encoded(nkdiff::Type t, const char*& q) {
  if (*q++ == 0) return;
  switch (t) {
    case nkdiff::Type::Int64: case nkdiff::Type::Float64: q += 8; break;
    case nkdiff::Type::Int32: q += 4; break;
    case nkdiff::Type::Bool: q += 1; break;
    case nkdiff::Type::String: {
      uint32_t n;
      std::memcpy(&n, q, 4);
      q += 4 + n;
      break;
    }
  }
}

// Days since 1970-01-01 -> civil date (H. Hinnant's algorithm).
void civil(int64_t z, int* y, unsigned* m, unsigned* d) {
  z += 719468;
  const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  const unsigned doe = static_cast<unsigned>(z - era * 146097);
  const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  const int64_t yy = static_cast<int64_t>(yoe) + era * 400;
  const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const unsigned mp = (5 * doy + 2) / 153;
  *d = doy - (153 * mp + 2) / 5 + 1;
  *m = mp < 10 ? mp + 3 : mp - 9;
  *y = static_cast<int>(yy + (*m <= 2));
}

// How the group column of the report is computed.
struct GroupSpec {
  int plan_col = -1;     // plan column it comes from
  std::string unit;      // "", day, month, year
  int64_t per_day = 0;   // timestamp ticks per day (0: date32 days or a string)
  bool derived() const { return !unit.empty(); }
};

GroupSpec parse_group(const Config& cfg, const Plan& plan, std::string* label) {
  GroupSpec g;
  if (cfg.group_by.empty()) return g;
  std::string name = cfg.group_by;
  const auto colon = name.find(':');
  if (colon != std::string::npos) {
    g.unit = name.substr(colon + 1);
    name = name.substr(0, colon);
    if (g.unit != "day" && g.unit != "month" && g.unit != "year")
      throw std::invalid_argument("group_by unit must be day, month or year: " + cfg.group_by);
  }
  for (size_t i = 0; i < plan.cols.size(); ++i)
    if (plan.cols[i].name == name || (cfg.case_insensitive && lower(plan.cols[i].name) == lower(name)))
      g.plan_col = static_cast<int>(i);
  if (g.plan_col < 0) throw std::invalid_argument("group_by column '" + name + "' is not a compared column");
  const auto& c = plan.cols[static_cast<size_t>(g.plan_col)];
  if (g.derived()) {
    if (c.canon->id() == arrow::Type::TIMESTAMP) {
      switch (static_cast<const arrow::TimestampType&>(*c.canon).unit()) {
        case arrow::TimeUnit::SECOND: g.per_day = 86400LL; break;
        case arrow::TimeUnit::MILLI: g.per_day = 86400LL * 1000; break;
        case arrow::TimeUnit::MICRO: g.per_day = 86400LL * 1000000; break;
        case arrow::TimeUnit::NANO: g.per_day = 86400LL * 1000000000; break;
      }
    } else if (c.canon->id() != arrow::Type::DATE32 && c.nk != nkdiff::Type::String) {
      throw std::invalid_argument("group_by " + cfg.group_by + ": a unit needs a date, timestamp or text column");
    }
  }
  *label = g.derived() ? name + "（按" + (g.unit == "day" ? std::string("天") : g.unit == "month" ? "月" : "年") + "）" : name;
  return g;
}

// Builds the derived group column of one batch as a String column.
void derive_group(const GroupSpec& g, const nkdiff::Column& src, size_t n, std::vector<uint8_t>& valid,
                  std::vector<int64_t>& offs, std::string& data, nkdiff::Column& out) {
  valid.assign(n, 1);
  offs.assign(n + 1, 0);
  data.clear();
  const size_t keep = g.unit == "year" ? 4 : g.unit == "month" ? 7 : 10;
  bool nulls = false;
  for (size_t r = 0; r < n; ++r) {
    if (src.validity && !src.validity[r]) {
      valid[r] = 0;
      nulls = true;
    } else if (src.type == nkdiff::Type::String) {
      const int64_t a = src.offsets[r], b = src.offsets[r + 1];
      data.append(src.data + a, static_cast<size_t>(std::min<int64_t>(b - a, static_cast<int64_t>(keep))));
    } else {
      int64_t days;
      if (src.type == nkdiff::Type::Int32) days = static_cast<const int32_t*>(src.values)[r];
      else {
        const int64_t t = static_cast<const int64_t*>(src.values)[r];
        days = t / g.per_day - ((t % g.per_day) < 0 ? 1 : 0);
      }
      int y;
      unsigned m, d;
      civil(days, &y, &m, &d);
      char buf[48];
      std::snprintf(buf, sizeof buf, "%04d-%02u-%02u", y, m, d);
      data.append(buf, keep);
    }
    offs[r + 1] = static_cast<int64_t>(data.size());
  }
  out = nkdiff::Column{};
  out.type = nkdiff::Type::String;
  out.validity = nulls ? valid.data() : nullptr;
  out.offsets = offs.data();
  out.data = data.data();
}

// Writes one partition's change rows: the plan's columns, then fc_op, fc_side, fc_count, fc_changed.
class DeltaParquetSink : public nkdiff::KeyedSink {
 public:
  struct Shared {
    const Plan* plan;
    const Config* cfg;
    const nkdiff::KeyedLayout* layout;
    std::shared_ptr<arrow::Schema> schema, dup_schema;
    const Location* data_dir = nullptr;
    const Location* dup_dir = nullptr;
    bool tombstones = true;  // key mode deletes: key columns only
    std::mutex mu;
    uint64_t files = 0, bytes = 0, rows = 0, dup_files = 0, dup_rows = 0;
    std::once_flag decided;
    std::shared_ptr<parquet::WriterProperties> props;
    std::shared_ptr<parquet::ArrowWriterProperties> arrow_props =
        parquet::ArrowWriterProperties::Builder().store_schema()->build();  // keeps the source types for Arrow readers
    std::vector<std::string> dictionary_off;
  };
  DeltaParquetSink(Shared& sh, int partition) : sh_(sh), partition_(partition) {}

  void begin(const nkdiff::KeyedLayout&) override {
    const size_t n = sh_.plan->cols.size();
    for (int k = 0; k < 2; ++k) {
      cols_[k].clear();
      for (size_t c = 0; c < n; ++c) cols_[k].emplace_back(sh_.plan->cols[c].nk);
    }
  }

  void on_insert(const nkdiff::KeyedRow& r, uint64_t count) override { add('I', count, r, nullptr, 0, true); }
  void on_delete(const nkdiff::KeyedRow& r, uint64_t count) override {
    add('D', count, r, nullptr, 0, !(sh_.tombstones && !sh_.layout->identity_mode()));
  }
  void on_update(const nkdiff::KeyedRow&, const nkdiff::KeyedRow& b, const uint32_t* ch, size_t n) override {
    add('U', 1, b, ch, n, true);
  }
  void on_duplicate(int side, const nkdiff::KeyedRow& r) override {
    if (!sh_.dup_dir) return;
    dup_side_.push_back(side == 0 ? "left" : "right");
    put_row(cols_[1], r, true);
    ++n_[1];
  }

  void finish() override {
    if (n_[0]) write(0);
    if (n_[1]) write(1);
  }

 private:
  void put_row(std::vector<OutColumn>& cols, const nkdiff::KeyedRow& r, bool values) {
    const nkdiff::KeyedLayout& L = *sh_.layout;
    const char* seg[3] = {r.key, r.val, r.carry};
    const size_t nplan = sh_.plan->cols.size();
    for (int k = 0; k < 3; ++k) {
      const char* q = seg[k];
      for (size_t i = 0; i < L.idx[k].size(); ++i) {
        const size_t c = L.idx[k][i];
        if (c >= nplan) { skip_encoded(L.sub[k].types[i], q); continue; }  // derived group column
        if (k == 0 || values) cols[c].append_encoded(q);
        else { skip_encoded(L.sub[k].types[i], q); cols[c].append_null(); }
      }
    }
  }

  void add(char op, uint64_t count, const nkdiff::KeyedRow& r, const uint32_t* ch, size_t nch, bool values) {
    if (!sh_.data_dir) return;
    op_.push_back(op);
    count_.push_back(static_cast<int64_t>(count));
    if (op == 'U') {
      std::string s;
      const auto& names = sh_.layout->sub[1].names;
      for (size_t i = 0; i < nch; ++i) s += (i ? "," : "") + names[ch[i]];
      changed_.push_back(std::move(s));
    } else {
      changed_.emplace_back();
    }
    put_row(cols_[0], r, values);
    ++n_[0];
  }

  void write(int which) {
    const Plan& plan = *sh_.plan;
    const int64_t n = n_[which];
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (size_t c = 0; c < plan.cols.size(); ++c)
      arrays.push_back(to_output(plan.cols[c], phys_to_canon(plan.cols[c], finish_column(cols_[which][c], n))));
    if (which == 0) {  // fc_op, fc_side, fc_count, fc_changed
      arrow::StringBuilder ob, sb, cb;
      arrow::Int64Builder kb;
      for (int64_t i = 0; i < n; ++i) {
        const char op = op_[static_cast<size_t>(i)];
        ok(ob.Append(std::string(1, op)), "append");
        ok(sb.Append(op == 'D' ? "left" : "right"), "append");
        ok(kb.Append(count_[static_cast<size_t>(i)]), "append");
        if (op == 'U') ok(cb.Append(changed_[static_cast<size_t>(i)]), "append");
        else ok(cb.AppendNull(), "append");
      }
      arrays.push_back(ok(ob.Finish(), "finish"));
      arrays.push_back(ok(sb.Finish(), "finish"));
      arrays.push_back(ok(kb.Finish(), "finish"));
      arrays.push_back(ok(cb.Finish(), "finish"));
    } else {  // fc_side
      arrow::StringBuilder sb;
      for (const auto& s : dup_side_) ok(sb.Append(s), "append");
      arrays.push_back(ok(sb.Finish(), "finish"));
    }
    auto batch = arrow::RecordBatch::Make(which == 0 ? sh_.schema : sh_.dup_schema, n, arrays);
    std::call_once(sh_.decided, [&] {
      if (sh_.cfg->out_format == "parquet") sh_.props = writer_props(*sh_.cfg, plan, *batch, &sh_.dictionary_off);
    });
    const Location& dir = which == 0 ? *sh_.data_dir : *sh_.dup_dir;
    char name[64];
    std::snprintf(name, sizeof name, "/part-%05d%s", partition_, output_ext(*sh_.cfg));
    const std::string path = dir.path + name;
    auto file = ok(dir.fs->OpenOutputStream(path), "create " + dir.uri(path));
    auto table = ok(arrow::Table::FromRecordBatches({batch}), "table");
    try {
      write_output_file(*sh_.cfg, file, table, sh_.props, sh_.arrow_props);
    } catch (const std::exception& e) {
      throw std::runtime_error(std::string(e.what()) + ": " + dir.uri(path));
    }
    const uint64_t bytes = static_cast<uint64_t>(ok(file->Tell(), "tell"));
    ok(file->Close(), "close " + dir.uri(path));
    std::lock_guard<std::mutex> g(sh_.mu);
    if (which == 0) { ++sh_.files; sh_.bytes += bytes; sh_.rows += static_cast<uint64_t>(n); }
    else { ++sh_.dup_files; sh_.dup_rows += static_cast<uint64_t>(n); }
  }

  Shared& sh_;
  int partition_;
  int64_t n_[2] = {0, 0};
  std::vector<OutColumn> cols_[2];  // [0] changes, [1] duplicates
  std::vector<char> op_;
  std::vector<int64_t> count_;
  std::vector<std::string> changed_;
  std::vector<std::string> dup_side_;
};

}  // namespace

DeltaResult run_delta(const Config& cfg, const Plan& plan, const Dataset& left, const Dataset& right,
                      const std::string& spill_dir, const Location* data_dir, const Location* dup_dir) {
  DeltaResult res;
  const int threads = cfg.threads > 0 ? cfg.threads : std::max(1u, std::thread::hardware_concurrency());
  res.threads = threads;
  res.partitions = choose_partitions(cfg, left, right, threads);

  // ---- column roles -------------------------------------------------------------
  const size_t nplan = plan.cols.size();
  auto same = [&](const std::string& a, const std::string& b) {
    return a == b || (cfg.case_insensitive && lower(a) == lower(b));
  };
  std::vector<nkdiff::Role> roles(nplan, nkdiff::Role::Compare);
  for (size_t c = 0; c < nplan; ++c)
    for (const auto& p : cfg.exclude)
      if (glob_match(cfg.case_insensitive ? lower(p) : p, cfg.case_insensitive ? lower(plan.cols[c].name) : plan.cols[c].name))
        roles[c] = nkdiff::Role::Carry;
  for (const auto& k : cfg.key) {
    bool found = false;
    for (size_t c = 0; c < nplan; ++c)
      if (same(plan.cols[c].name, k)) {
        if (roles[c] == nkdiff::Role::Carry) throw std::invalid_argument("key column '" + k + "' is also excluded");
        roles[c] = nkdiff::Role::Key;
        found = true;
      }
    if (!found) throw std::invalid_argument("key column '" + k + "' is not a compared column on both sides");
  }
  if (cfg.key.empty())
    for (auto& r : roles)
      if (r == nkdiff::Role::Compare) r = nkdiff::Role::Key;  // identity = every column not excluded
  if (std::none_of(roles.begin(), roles.end(), [](nkdiff::Role r) { return r == nkdiff::Role::Key; }))
    throw std::invalid_argument("every column is excluded: nothing left to identify rows by");

  nkdiff::Schema schema = plan.nk_schema;
  GroupSpec group = parse_group(cfg, plan, &res.group_label);
  if (group.derived()) {
    schema.types.push_back(nkdiff::Type::String);
    schema.names.push_back("__group");
    roles.push_back(nkdiff::Role::Carry);
    res.group_column = static_cast<int>(nplan);
  } else {
    res.group_column = group.plan_col;
  }
  res.layout = std::make_shared<nkdiff::KeyedLayout>(schema, roles);

  nkdiff::KeyedDiffOptions opts;
  opts.spill_dir = spill_dir;
  opts.compression = cfg.spill_compression == "lz4" ? nkdiff::SpillCompression::LZ4 : nkdiff::SpillCompression::None;
  opts.partitions = res.partitions;
  opts.threads = threads;
  opts.group_column = res.group_column;
  if (cfg.on_duplicate == "fail") opts.on_duplicate = nkdiff::OnDuplicate::Fail;
  else if (cfg.on_duplicate == "separate") opts.on_duplicate = nkdiff::OnDuplicate::Separate;
  else if (cfg.on_duplicate == "multiset") opts.on_duplicate = nkdiff::OnDuplicate::Multiset;
  else throw std::invalid_argument("on_duplicate must be fail, separate or multiset");
  nkdiff::KeyedDiff diff(*res.layout, opts);

  // ---- one pass: read, convert, feed ---------------------------------------------
  double t0 = now();
  struct Task { int side; WorkUnit unit; };
  std::vector<Task> tasks;
  const Dataset* ds[2] = {&left, &right};
  for (int s = 0; s < 2; ++s)
    for (const auto& u : ds[s]->units(threads)) tasks.push_back({s, u});
  std::stable_sort(tasks.begin(), tasks.end(), [](const Task& a, const Task& b) { return a.unit.est_bytes > b.unit.est_bytes; });
  std::vector<std::string> cols[2] = {plan.source_columns(0), plan.source_columns(1)};
  std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> ctypes[2] = {plan.csv_types(0), plan.csv_types(1)};
  struct Local {
    std::optional<nkdiff::KeyedDiff::Feeder> feeder;
    ConvertedBatch cb;
    nkdiff::Batch view;
    std::vector<uint8_t> gvalid;
    std::vector<int64_t> goffs;
    std::string gdata;
  };
  std::vector<Local> locals(static_cast<size_t>(threads));
  for (auto& l : locals) l.feeder.emplace(diff.feeder());
  parallel_for(tasks.size(), threads, [&](int tid, size_t ti) {
    Local& L = locals[static_cast<size_t>(tid)];
    const Task& t = tasks[ti];
    ds[t.side]->read(t.unit, cols[t.side], ctypes[t.side], plan.csv_strings_null[t.side],
                     [&](const std::shared_ptr<arrow::RecordBatch>& batch) {
                       convert_batch(plan, cfg, t.side, *batch, L.cb);
                       if (!group.derived()) {
                         L.feeder->add(t.side, L.cb.view);
                         return;
                       }
                       L.view = L.cb.view;
                       L.view.columns.emplace_back();
                       derive_group(group, L.cb.view.columns[static_cast<size_t>(group.plan_col)], L.view.num_rows,
                                    L.gvalid, L.goffs, L.gdata, L.view.columns.back());
                       L.feeder->add(t.side, L.view);
                     });
  });
  for (auto& L : locals) L.feeder->close();
  locals.clear();
  res.seconds_scan = now() - t0;

  // ---- match and write -------------------------------------------------------------
  DeltaParquetSink::Shared shared;
  shared.plan = &plan;
  shared.cfg = &cfg;
  shared.layout = res.layout.get();
  shared.data_dir = data_dir;
  shared.dup_dir = dup_dir;
  shared.tombstones = !cfg.delete_values;
  check_output(cfg);
  shared.schema = plan.out_schema;
  shared.dup_schema = duplicates_schema(plan);
  if (cfg.compat == "hive3") {  // same footer and timestamps as diff's ParquetPartitionSink
    auto md = arrow::key_value_metadata({"writer.time.zone"}, {"UTC"});
    shared.schema = shared.schema->WithMetadata(md);
    shared.dup_schema = shared.dup_schema->WithMetadata(md);
    parquet::ArrowWriterProperties::Builder ab;
    ab.enable_deprecated_int96_timestamps();
    ab.store_schema();  // also writes the footer key-value metadata
    shared.arrow_props = ab.build();
  }
  if (data_dir || dup_dir) {
    res.stats = diff.finish([&](int p) { return std::make_unique<DeltaParquetSink>(shared, p); });
  } else {
    nkdiff::KeyedCountingSink counting;
    res.stats = diff.finish(counting);
  }
  res.seconds_finish = res.stats.seconds_finish;
  res.out_files = shared.files;
  res.out_bytes = shared.bytes;
  res.out_rows = shared.rows;
  res.dup_files = shared.dup_files;
  res.dup_rows = shared.dup_rows;
  res.dictionary_off = shared.dictionary_off;
  return res;
}

std::shared_ptr<arrow::Schema> duplicates_schema(const Plan& plan) {
  arrow::FieldVector fd;
  for (size_t i = 0; i < plan.cols.size(); ++i) fd.push_back(plan.out_schema->field(static_cast<int>(i)));
  fd.push_back(arrow::field("fc_side", arrow::utf8(), false));
  return arrow::schema(fd);
}

nkdiff::ReportInput report_input(const Config& cfg, const DeltaResult& r, const Dataset& left, const Dataset& right,
                                 double seconds) {
  nkdiff::ReportInput in;
  in.table = cfg.table;
  in.left_label = cfg.left.uri;
  in.right_label = cfg.right.uri;
  in.layout = r.layout.get();
  in.group_column = r.group_column;
  in.group_label = r.group_label;
  in.left_bytes = static_cast<uint64_t>(left.total_bytes());
  in.right_bytes = static_cast<uint64_t>(right.total_bytes());
  in.checkpoint_days_year1 = cfg.checkpoint_days_year1;
  in.checkpoint_days_later = cfg.checkpoint_days_later;
  in.max_read_full = cfg.max_read_full;
  in.retention_years = cfg.retention_years;
  in.excluded = cfg.exclude;
  in.dropped = cfg.ignore;
  in.seconds = seconds;
  in.duplicates_counted = r.duplicates_counted;
  return in;
}

nlohmann::json DeltaResult::to_json() const {
  const auto& s = stats;
  return {{"rows", {{"left", s.rows_in[0]}, {"right", s.rows_in[1]}}},
          {"inserts", s.inserts},
          {"updates", s.updates},
          {"deletes", s.deletes},
          {"unchanged", s.unchanged},
          {"duplicate_keys", duplicates_counted ? nlohmann::json{{"left", s.dup_keys[0]}, {"right", s.dup_keys[1]}}
                                                : nlohmann::json()},
          {"duplicate_rows", duplicates_counted ? nlohmann::json{{"left", s.dup_rows[0]}, {"right", s.dup_rows[1]}}
                                                : nlohmann::json()},
          {"null_key_rows", {{"left", s.null_key_rows[0]}, {"right", s.null_key_rows[1]}}},
          {"mode", layout && layout->identity_mode() ? "identity" : "key"},
          {"key_columns", layout ? layout->sub[0].names : std::vector<std::string>{}},
          {"carried_columns", layout ? layout->sub[2].names : std::vector<std::string>{}},
          {"hash_collisions", s.hash_collisions},
          {"spill_bytes", s.spill_bytes},
          {"output", {{"files", out_files}, {"bytes", out_bytes}, {"rows", out_rows}, {"dictionary_off", dictionary_off},
                      {"duplicate_files", dup_files}, {"duplicate_rows", dup_rows}}},
          {"partitions", partitions},
          {"threads", threads},
          {"seconds", {{"read_hash_spill", seconds_scan}, {"match_write", seconds_finish}}}};
}

}  // namespace fastcmp
