#include "engine.h"

#include <arrow/compute/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <thread>

#include "nkdiff/spill_diff.h"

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
// Hot-path variants: no std::string is built unless there is an error.
template <typename T>
T ok(arrow::Result<T> r, const char* what) {
  if (!r.ok()) throw std::runtime_error(std::string(what) + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}
void ok(const arrow::Status& s, const char* what) {
  if (!s.ok()) throw std::runtime_error(std::string(what) + ": " + s.ToString());
}

// Runs fn(thread_index, item) over [0, n) on `threads` threads; rethrows the first error.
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

// Column buffers decoded from the row encoding (physical types; strings as large_binary).
struct OutColumn {
  nkdiff::Type nk;
  arrow::TypedBufferBuilder<bool> valid;
  arrow::TypedBufferBuilder<int64_t> i64;
  arrow::TypedBufferBuilder<int32_t> i32;
  arrow::TypedBufferBuilder<double> f64;
  arrow::TypedBufferBuilder<bool> b;
  arrow::TypedBufferBuilder<int64_t> offs;
  arrow::BufferBuilder data;
  int64_t nulls = 0;
};

std::shared_ptr<arrow::Array> finish(OutColumn& c, int64_t n) {
  std::shared_ptr<arrow::Buffer> vb;
  ok(c.valid.Finish(&vb), "finish validity");
  std::shared_ptr<arrow::Buffer> validity = c.nulls ? vb : nullptr;
  std::shared_ptr<arrow::Buffer> values, offsets, data;
  switch (c.nk) {
    case nkdiff::Type::Int64:
      ok(c.i64.Finish(&values), "finish");
      return arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), n, {validity, values}, c.nulls));
    case nkdiff::Type::Int32:
      ok(c.i32.Finish(&values), "finish");
      return arrow::MakeArray(arrow::ArrayData::Make(arrow::int32(), n, {validity, values}, c.nulls));
    case nkdiff::Type::Float64:
      ok(c.f64.Finish(&values), "finish");
      return arrow::MakeArray(arrow::ArrayData::Make(arrow::float64(), n, {validity, values}, c.nulls));
    case nkdiff::Type::Bool:
      ok(c.b.Finish(&values), "finish");
      return arrow::MakeArray(arrow::ArrayData::Make(arrow::boolean(), n, {validity, values}, c.nulls));
    case nkdiff::Type::String:
      ok(c.offs.Finish(&offsets), "finish");
      ok(c.data.Finish(&data), "finish");
      return arrow::MakeArray(arrow::ArrayData::Make(arrow::large_binary(), n, {validity, offsets, data}, c.nulls));
  }
  return nullptr;
}

// "_side" column: the strings "left"/"right" built straight into buffers.
std::shared_ptr<arrow::Array> side_array(arrow::TypedBufferBuilder<bool>& bits, int64_t n) {
  arrow::TypedBufferBuilder<int32_t> offs;
  arrow::BufferBuilder data;
  ok(offs.Reserve(n + 1), "reserve");
  ok(data.Reserve(n * 5), "reserve");
  offs.UnsafeAppend(0);
  for (int64_t i = 0; i < n; ++i) {
    if (bits.data()[i / 8] >> (i % 8) & 1) data.UnsafeAppend("left", 4);
    else data.UnsafeAppend("right", 5);
    offs.UnsafeAppend(static_cast<int32_t>(data.length()));
  }
  std::shared_ptr<arrow::Buffer> ob, db;
  ok(offs.Finish(&ob), "finish");
  ok(data.Finish(&db), "finish");
  return arrow::MakeArray(arrow::ArrayData::Make(arrow::utf8(), n, {nullptr, ob, db}, 0));
}

std::shared_ptr<arrow::Array> phys_to_canon(const ColumnPlan& c, const std::shared_ptr<arrow::Array>& a) {
  std::shared_ptr<arrow::Array> x = a;
  if (c.nk == nkdiff::Type::String) {
    // large_binary -> large_utf8 (same layout) when the column is text-like.
    if (c.canon->id() != arrow::Type::BINARY) x = ok(x->View(arrow::large_utf8()), "view large_utf8");
  }
  return to_canonical(c, x);
}

parquet::Compression::type codec_of(const std::string& s) {
  if (s == "zstd") return parquet::Compression::ZSTD;
  if (s == "snappy") return parquet::Compression::SNAPPY;
  if (s == "gzip") return parquet::Compression::GZIP;
  if (s == "lz4") return parquet::Compression::LZ4;
  if (s == "none" || s == "uncompressed") return parquet::Compression::UNCOMPRESSED;
  throw std::invalid_argument("unknown compression: " + s);
}

// Decodes one partition's differing rows into Arrow buffers and writes them as
// part-NNNNN.parquet. SpillDiff gives each partition its own sink.
class ParquetPartitionSink : public nkdiff::DiffSink {
 public:
  struct Shared {
    const Plan* plan;
    const Config* cfg;
    Location data_dir;  // where part-NNNNN.parquet files go (local, S3 or HDFS)
    std::mutex mu;
    uint64_t files = 0, bytes = 0;
    // Writer settings, decided once by the first file to be written (see decide()).
    std::once_flag decided;
    std::shared_ptr<parquet::WriterProperties> props;
    std::vector<std::string> dictionary_off;

    // Samples up to kSample rows of `batch` (rows arrive in hash order, so the head of
    // any partition is an unbiased sample) and builds the writer properties.
    void decide(const arrow::RecordBatch& batch) {
      constexpr int64_t kSample = 65536;
      std::set<std::string> off(cfg->dictionary_off.begin(), cfg->dictionary_off.end());
      const std::set<std::string> on(cfg->dictionary_on.begin(), cfg->dictionary_on.end());
      if (cfg->dictionary_auto) {
        const int64_t n = std::min<int64_t>(batch.num_rows(), kSample);
        for (const auto& c : plan->cols) {
          if (on.count(c.name) || off.count(c.name) || c.nk == nkdiff::Type::Bool) continue;
          auto col = batch.GetColumnByName(c.name)->Slice(0, n);
          const int64_t values = col->length() - col->null_count();
          if (values < 1000) continue;  // too few to judge; keep the default
          auto d = ok(arrow::compute::CallFunction("count_distinct", {col}), "count_distinct");
          const int64_t distinct = std::static_pointer_cast<arrow::Int64Scalar>(d.scalar())->value;
          if (distinct * 2 > values) off.insert(c.name);
        }
      }
      parquet::WriterProperties::Builder b;
      b.compression(codec_of(cfg->compression))->max_row_group_length(1 << 20);
      for (const auto& name : off) b.disable_dictionary(name);
      props = b.build();
      dictionary_off.assign(off.begin(), off.end());
    }
  };
  ParquetPartitionSink(Shared& sh, int partition) : sh_(sh), partition_(partition) {}

  void begin(const nkdiff::Schema&) override {
    const auto& cols = sh_.plan->cols;
    oc_.resize(cols.size());
    for (size_t c = 0; c < cols.size(); ++c) {
      oc_[c].nk = cols[c].nk;
      if (oc_[c].nk == nkdiff::Type::String) ok(oc_[c].offs.Append(0), "append");
    }
  }

  void reserve(size_t rows) override {
    const int64_t n = n_ + static_cast<int64_t>(rows);
    ok(count_.Reserve(n - count_.length()), "reserve");
    ok(side_.Reserve(n - side_.length()), "reserve");
    for (OutColumn& o : oc_) {
      ok(o.valid.Reserve(n - o.valid.length()), "reserve");
      switch (o.nk) {
        case nkdiff::Type::Int64: ok(o.i64.Reserve(n - o.i64.length()), "reserve"); break;
        case nkdiff::Type::Float64: ok(o.f64.Reserve(n - o.f64.length()), "reserve"); break;
        case nkdiff::Type::Int32: ok(o.i32.Reserve(n - o.i32.length()), "reserve"); break;
        case nkdiff::Type::Bool: ok(o.b.Reserve(n - o.b.length()), "reserve"); break;
        case nkdiff::Type::String: ok(o.offs.Reserve(n + 1 - o.offs.length()), "reserve"); break;
      }
    }
    reserved_ = n;
  }

  void on_row(nkdiff::Side side, uint64_t count, const char* q, size_t) override {
    if (n_ >= reserved_) reserve(static_cast<size_t>(std::max<int64_t>(1024, n_)));
    side_.UnsafeAppend(side == nkdiff::Side::LeftExtra);
    count_.UnsafeAppend(static_cast<int64_t>(count));
    for (OutColumn& o : oc_) {
      const bool valid = *q++ != 0;
      o.valid.UnsafeAppend(valid);
      if (!valid) ++o.nulls;
      switch (o.nk) {
        case nkdiff::Type::Int64: {
          int64_t v = 0;
          if (valid) { std::memcpy(&v, q, 8); q += 8; }
          o.i64.UnsafeAppend(v);
          break;
        }
        case nkdiff::Type::Float64: {
          double v = 0;
          if (valid) { std::memcpy(&v, q, 8); q += 8; }
          o.f64.UnsafeAppend(v);
          break;
        }
        case nkdiff::Type::Int32: {
          int32_t v = 0;
          if (valid) { std::memcpy(&v, q, 4); q += 4; }
          o.i32.UnsafeAppend(v);
          break;
        }
        case nkdiff::Type::Bool: {
          bool v = false;
          if (valid) v = *q++ != 0;
          o.b.UnsafeAppend(v);
          break;
        }
        case nkdiff::Type::String: {
          if (valid) {
            uint32_t len;
            std::memcpy(&len, q, 4);
            q += 4;
            ok(o.data.Append(q, len), "append");
            q += len;
          }
          o.offs.UnsafeAppend(o.data.length());
          break;
        }
      }
    }
    ++n_;
  }

  void finish() override {
    if (n_ == 0) return;
    const Plan& plan = *sh_.plan;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    arrays.push_back(side_array(side_, n_));
    std::shared_ptr<arrow::Buffer> cbuf;
    ok(count_.Finish(&cbuf), "finish");
    arrays.push_back(arrow::MakeArray(arrow::ArrayData::Make(arrow::int64(), n_, {nullptr, cbuf}, 0)));
    for (size_t c = 0; c < oc_.size(); ++c) arrays.push_back(phys_to_canon(plan.cols[c], fastcmp::finish(oc_[c], n_)));
    oc_.clear();
    auto batch = arrow::RecordBatch::Make(plan.out_schema, n_, arrays);
    std::call_once(sh_.decided, [&] { sh_.decide(*batch); });
    char name[64];
    std::snprintf(name, sizeof name, "/part-%05d.parquet", partition_);
    const std::string path = sh_.data_dir.path + name;
    const std::string shown = sh_.data_dir.uri(path);
    auto file = ok(sh_.data_dir.fs->OpenOutputStream(path), "create " + shown);
    auto table = ok(arrow::Table::FromRecordBatches({batch}), "table");
    ok(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), file, 1 << 20, sh_.props), "write " + shown);
    const uint64_t bytes = static_cast<uint64_t>(ok(file->Tell(), "tell " + shown));
    ok(file->Close(), "close " + shown);  // on S3 this completes the upload
    std::lock_guard<std::mutex> g(sh_.mu);
    ++sh_.files;
    sh_.bytes += bytes;
  }

 private:
  Shared& sh_;
  int partition_;
  int64_t n_ = 0, reserved_ = 0;
  std::vector<OutColumn> oc_;
  arrow::TypedBufferBuilder<bool> side_;  // true = left
  arrow::TypedBufferBuilder<int64_t> count_;
};

}  // namespace

int64_t estimate_spill_bytes(const Dataset& left, const Dataset& right) {
  auto est = [](const Dataset& d) {
    double factor = d.format() == Format::Csv ? 1.2 : 5.0;  // columnar files expand when decoded
    return static_cast<int64_t>(static_cast<double>(d.total_bytes()) * factor);
  };
  return est(left) + est(right);
}

int choose_partitions(const Config& cfg, const Dataset& left, const Dataset& right, int threads) {
  if (cfg.partitions > 0) {
    if (cfg.partitions & (cfg.partitions - 1)) throw std::invalid_argument("partitions must be a power of two");
    return cfg.partitions;
  }
  return nkdiff::suggest_partitions(static_cast<uint64_t>(estimate_spill_bytes(left, right)),
                                    static_cast<uint64_t>(cfg.memory_limit), threads);
}

RunResult run_diff(const Config& cfg, const Plan& plan, const Dataset& left, const Dataset& right,
                   const std::string& spill_dir, const Location& data_dir) {
  RunResult res;
  const int threads = cfg.threads > 0 ? cfg.threads : std::max(1u, std::thread::hardware_concurrency());
  res.threads = threads;
  res.partitions = choose_partitions(cfg, left, right, threads);

  nkdiff::SpillDiffOptions opts;
  opts.spill_dir = spill_dir;
  opts.compression = cfg.spill_compression == "lz4" ? nkdiff::SpillCompression::LZ4 : nkdiff::SpillCompression::None;
  opts.partitions = res.partitions;
  opts.threads = threads;  // fixed default hash seed: hashes are stable across runs and machines
  nkdiff::SpillDiff diff(plan.nk_schema, opts);

  // ---- one pass: read, convert, feed ------------------------------------------------
  double t0 = now();
  struct Task { int side; WorkUnit unit; };
  std::vector<Task> tasks;
  const Dataset* ds[2] = {&left, &right};
  for (int s = 0; s < 2; ++s)
    for (const auto& u : ds[s]->units(threads)) tasks.push_back({s, u});
  // Largest first, so the last units to finish are small.
  std::stable_sort(tasks.begin(), tasks.end(), [](const Task& a, const Task& b) { return a.unit.est_bytes > b.unit.est_bytes; });

  std::vector<std::string> cols[2] = {plan.source_columns(0), plan.source_columns(1)};
  std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> ctypes[2] = {plan.csv_types(0), plan.csv_types(1)};
  struct Local {
    std::optional<nkdiff::SpillDiff::Feeder> feeder;
    ConvertedBatch cb;
  };
  std::vector<Local> locals(static_cast<size_t>(threads));
  for (auto& l : locals) l.feeder.emplace(diff.feeder());

  parallel_for(tasks.size(), threads, [&](int tid, size_t ti) {
    Local& L = locals[static_cast<size_t>(tid)];
    const Task& t = tasks[ti];
    const nkdiff::Side side = t.side == 0 ? nkdiff::Side::LeftExtra : nkdiff::Side::RightExtra;
    ds[t.side]->read(t.unit, cols[t.side], ctypes[t.side], plan.csv_strings_null[t.side],
                     [&](const std::shared_ptr<arrow::RecordBatch>& batch) {
                       convert_batch(plan, cfg, t.side, *batch, L.cb);
                       L.feeder->add(side, L.cb.view);
                     });
  });
  for (auto& L : locals) L.feeder->close();
  locals.clear();
  res.seconds_scan = now() - t0;

  // ---- cancel each partition and write its diff ----------------------------------
  ParquetPartitionSink::Shared shared;
  shared.plan = &plan;
  shared.cfg = &cfg;
  codec_of(cfg.compression);  // reject an unknown codec before any work
  for (const auto* list : {&cfg.dictionary_off, &cfg.dictionary_on})
    for (const auto& name : *list) {
      bool found = false;
      for (const auto& c : plan.cols) found |= c.name == name;
      if (!found) throw std::invalid_argument("dictionary setting names '" + name + "', which is not an output column");
    }
  shared.data_dir = data_dir;
  nkdiff::SpillDiffStats st =
      diff.finish([&](int p) { return std::make_unique<ParquetPartitionSink>(shared, p); });
  res.rows[0] = st.rows_in[0];
  res.rows[1] = st.rows_in[1];
  for (int s = 0; s < 2; ++s) {
    res.diff_rows[s] = st.diff_rows[s];
    res.diff_distinct[s] = st.diff_distinct[s];
  }
  res.hash_collisions = st.hash_collisions;
  res.spill_bytes = st.spill_bytes;
  res.spill_raw_bytes = st.spill_raw_bytes;
  res.out_files = shared.files;
  res.out_bytes = shared.bytes;
  res.dictionary_off = shared.dictionary_off;
  res.seconds_cancel_write = st.seconds_finish;
  return res;
}

nlohmann::json RunResult::to_json() const {
  return {{"rows", {{"left", rows[0]}, {"right", rows[1]}}},
          {"diff_rows", {{"left_extra", diff_rows[0]}, {"right_extra", diff_rows[1]}}},
          {"diff_distinct_rows", {{"left_extra", diff_distinct[0]}, {"right_extra", diff_distinct[1]}}},
          {"hash_collisions", hash_collisions},
          {"spill_bytes", spill_bytes},
          {"spill_raw_bytes", spill_raw_bytes},
          {"output", {{"files", out_files}, {"bytes", out_bytes}, {"dictionary_off", dictionary_off}}},
          {"partitions", partitions},
          {"threads", threads},
          {"seconds", {{"read_hash_spill", seconds_scan}, {"cancel_write", seconds_cancel_write}}}};
}

}  // namespace fastcmp
