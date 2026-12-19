#include "source.h"

#include <arrow/adapters/orc/adapter.h>
#include <arrow/csv/api.h>
#include <arrow/filesystem/api.h>
#include <arrow/io/api.h>
#include <arrow/util/compression.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>
#include <parquet/file_reader.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <chrono>
#include <filesystem>
#include <stdexcept>
#include <thread>

namespace fs = std::filesystem;

namespace fastcmp {

const char* format_name(Format f) {
  switch (f) {
    case Format::Parquet: return "parquet";
    case Format::Orc: return "orc";
    case Format::Csv: return "csv";
  }
  return "?";
}

namespace {

template <typename T>
T ok(arrow::Result<T> r, const std::string& what) {
  if (!r.ok()) throw std::runtime_error(what + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}
void ok(const arrow::Status& s, const std::string& what) {
  if (!s.ok()) throw std::runtime_error(what + ": " + s.ToString());
}

std::string lower(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

// Extension without compression suffix: "a.csv.gz" -> ".csv".
std::string data_ext(const fs::path& p, std::string* compression) {
  std::string ext = lower(p.extension().string());
  if (ext == ".gz" || ext == ".zst") {
    if (compression) *compression = ext;
    return lower(p.stem().extension().string());
  }
  return ext;
}

// A path component starting with '.' or '_' (Spark/Hive markers, temp files).
bool hidden(const std::string& rel) {
  size_t i = 0;
  while (i <= rel.size()) {
    size_t j = rel.find('/', i);
    if (j == std::string::npos) j = rel.size();
    if (j > i && (rel[i] == '.' || rel[i] == '_')) return true;
    i = j + 1;
  }
  return false;
}

Format format_from(const std::string& name) {
  std::string n = lower(name);
  if (n == "parquet") return Format::Parquet;
  if (n == "orc") return Format::Orc;
  if (n == "csv" || n == "dsv" || n == "tsv" || n == "txt") return Format::Csv;
  throw std::invalid_argument("unknown format: " + name);
}

// Wraps a .gz / .zst stream in a decompressor.
std::shared_ptr<arrow::io::InputStream> decompress(std::shared_ptr<arrow::io::InputStream> raw, const std::string& path) {
  std::string comp;
  data_ext(path, &comp);
  if (comp.empty()) return raw;
  auto type = comp == ".gz" ? arrow::Compression::GZIP : arrow::Compression::ZSTD;
  auto codec = ok(arrow::util::Codec::Create(type), "codec for " + path);
  return ok(arrow::io::CompressedInputStream::Make(codec.release(), raw), "decompress " + path);
}

arrow::csv::ParseOptions parse_options(const CsvOptions& o) {
  auto p = arrow::csv::ParseOptions::Defaults();
  p.delimiter = o.delimiter;
  p.quoting = o.quoting;
  p.quote_char = o.quote;
  if (o.escape) {
    p.escaping = true;
    p.escape_char = *o.escape;
  }
  p.newlines_in_values = o.newlines_in_values;
  return p;
}

arrow::csv::ReadOptions read_options(const CsvOptions& o) {
  auto r = arrow::csv::ReadOptions::Defaults();
  r.use_threads = false;  // parallelism comes from work units
  r.block_size = 4 << 20;
  r.autogenerate_column_names = !o.header;
  return r;
}

}  // namespace

std::unique_ptr<Dataset> Dataset::Open(const SideConfig& side, const StorageConfig& storage,
                                       const std::string& label) {
  auto ds = std::make_unique<Dataset>();
  ds->side_ = side;
  ds->label_ = label;
  if (side.uri.empty()) throw std::invalid_argument(label + ": uri is required");
  ds->loc_ = resolve(side.uri, storage);
  const auto& fsys = ds->loc_.fs;
  const std::string& root = ds->loc_.path;

  auto top = ok(fsys->GetFileInfo(root), label + ": " + side.uri);
  std::vector<arrow::fs::FileInfo> found;
  if (top.type() == arrow::fs::FileType::File) {
    found.push_back(top);
  } else if (top.type() == arrow::fs::FileType::Directory) {
    arrow::fs::FileSelector sel;
    sel.base_dir = root;
    sel.recursive = true;
    for (auto& f : ok(fsys->GetFileInfo(sel), label + ": list " + side.uri)) {
      if (f.type() != arrow::fs::FileType::File) continue;
      std::string rel = f.path().size() > root.size() ? f.path().substr(root.size() + 1) : f.base_name();
      if (hidden(rel)) continue;
      found.push_back(std::move(f));
    }
  } else {
    throw std::invalid_argument(label + ": path does not exist: " + side.uri);
  }
  std::sort(found.begin(), found.end(),
            [](const arrow::fs::FileInfo& x, const arrow::fs::FileInfo& y) { return x.path() < y.path(); });

  // Format: configured, else from the extensions found.
  if (!side.format.empty()) {
    ds->format_ = format_from(side.format);
  } else {
    std::string seen;
    for (auto& f : found) {
      std::string e = data_ext(f.path(), nullptr);
      if (e == ".parquet" || e == ".orc" || e == ".csv" || e == ".tsv" || e == ".dsv") {
        if (!seen.empty() && seen != e) throw std::invalid_argument(label + ": mixed file types, set format");
        seen = e;
      }
    }
    if (seen.empty()) throw std::invalid_argument(label + ": no .parquet/.orc/.csv files found, set format");
    ds->format_ = format_from(seen.substr(1));
  }
  for (auto& f : found) {
    std::string e = data_ext(f.path(), nullptr);
    bool keep = false;
    switch (ds->format_) {
      case Format::Parquet: keep = e == ".parquet" || e == ".parq" || e.empty(); break;
      case Format::Orc: keep = e == ".orc" || e.empty(); break;
      case Format::Csv: keep = e == ".csv" || e == ".tsv" || e == ".dsv" || e == ".txt" || e.empty(); break;
    }
    if (!keep) continue;
    FileInfo fi;
    fi.path = f.path();
    fi.size = f.size();
    fi.mtime = std::chrono::duration_cast<std::chrono::seconds>(f.mtime().time_since_epoch()).count();
    ds->files_.push_back(fi);
  }
  if (ds->files_.empty()) throw std::invalid_argument(label + ": no " + format_name(ds->format_) + " files found");
  ds->footers_.resize(ds->files_.size());

  // Schema of the first file; every file is checked when it is read.
  const std::string first = ds->loc_.uri(ds->files_[0].path);
  switch (ds->format_) {
    case Format::Parquet: {
      auto rd = ok(parquet::arrow::OpenFile(ds->open_file(0), arrow::default_memory_pool()), "parquet " + first);
      ok(rd->GetSchema(&ds->schema_), "parquet schema " + first);
      break;
    }
    case Format::Orc: {
      auto rd = ok(arrow::adapters::orc::ORCFileReader::Open(ds->open_file(0), arrow::default_memory_pool()),
                   "orc " + first);
      ds->schema_ = ok(rd->ReadSchema(), "orc schema " + first);
      break;
    }
    case Format::Csv: {
      // Names only: every column is read as text here; types come from the plan.
      auto ro = read_options(side.csv);
      auto co = arrow::csv::ConvertOptions::Defaults();
      auto rd = ok(arrow::csv::StreamingReader::Make(arrow::io::default_io_context(), ds->open_stream(0), ro,
                                                     parse_options(side.csv), co),
                   "csv " + first);
      arrow::FieldVector fields;
      for (const auto& f : rd->schema()->fields()) fields.push_back(arrow::field(f->name(), arrow::utf8()));
      ds->schema_ = arrow::schema(fields);
      break;
    }
  }
  return ds;
}

std::shared_ptr<arrow::io::RandomAccessFile> Dataset::open_file(size_t i) const {
  const auto& f = files_[i];
  // Passing the listed size and type saves a metadata request per open on S3.
  arrow::fs::FileInfo info(f.path, arrow::fs::FileType::File);
  info.set_size(f.size);
  return ok(loc_.fs->OpenInputFile(info), "open " + loc_.uri(f.path));
}

std::shared_ptr<arrow::io::InputStream> Dataset::open_stream(size_t i) const {
  const auto& f = files_[i];
  arrow::fs::FileInfo info(f.path, arrow::fs::FileType::File);
  info.set_size(f.size);
  return decompress(ok(loc_.fs->OpenInputStream(info), "open " + loc_.uri(f.path)), f.path);
}

int64_t Dataset::total_bytes() const {
  int64_t n = 0;
  for (const auto& f : files_) n += f.size;
  return n;
}

std::vector<WorkUnit> Dataset::units(int threads) const {
  // Footers are read in parallel: on S3 or HDFS each one is a round trip.
  std::vector<std::vector<WorkUnit>> per_file(files_.size());
  std::atomic<size_t> next{0};
  std::exception_ptr err;
  std::mutex err_mu;
  auto work = [&] {
    for (size_t i; (i = next++) < files_.size();) {
      try {
        const auto& f = files_[i];
        switch (format_) {
          case Format::Parquet: {
            auto pr = parquet::ParquetFileReader::Open(open_file(i));
            footers_[i] = pr->metadata();
            int n = footers_[i]->num_row_groups();
            for (int g = 0; g < n; ++g) per_file[i].push_back({i, g, footers_[i]->RowGroup(g)->total_byte_size()});
            break;
          }
          case Format::Orc: {
            auto rd = ok(arrow::adapters::orc::ORCFileReader::Open(open_file(i), arrow::default_memory_pool()),
                         "orc " + loc_.uri(f.path));
            int64_t n = rd->NumberOfStripes();
            for (int64_t s = 0; s < n; ++s) per_file[i].push_back({i, s, f.size / std::max<int64_t>(n, 1)});
            break;
          }
          case Format::Csv:
            per_file[i].push_back({i, -1, f.size});
            break;
        }
      } catch (...) {
        std::lock_guard<std::mutex> g(err_mu);
        if (!err) err = std::current_exception();
        next = files_.size();
      }
    }
  };
  const int n = std::max(1, std::min<int>(threads, static_cast<int>(files_.size())));
  std::vector<std::thread> pool;
  for (int t = 1; t < n; ++t) pool.emplace_back(work);
  work();
  for (auto& t : pool) t.join();
  if (err) std::rethrow_exception(err);
  std::vector<WorkUnit> out;
  for (auto& v : per_file) out.insert(out.end(), v.begin(), v.end());
  // Largest first, so the last units to finish are small.
  std::stable_sort(out.begin(), out.end(), [](const WorkUnit& a, const WorkUnit& b) { return a.est_bytes > b.est_bytes; });
  return out;
}

void Dataset::read(const WorkUnit& unit, const std::vector<std::string>& columns,
                   const std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>& csv_types,
                   bool csv_strings_null,
                   const std::function<void(const std::shared_ptr<arrow::RecordBatch>&)>& fn) const {
  const std::string path = loc_.uri(files_[unit.file].path);
  switch (format_) {
    case Format::Parquet: {
      auto in = open_file(unit.file);
      parquet::ArrowReaderProperties props;
      props.set_batch_size(64 * 1024);
      props.set_pre_buffer(true);
      parquet::arrow::FileReaderBuilder b;
      ok(b.Open(in, parquet::default_reader_properties(), footers_[unit.file]), "parquet " + path);
      b.properties(props);
      std::unique_ptr<parquet::arrow::FileReader> rd;
      ok(b.Build(&rd), "parquet reader " + path);
      std::shared_ptr<arrow::Schema> s;
      ok(rd->GetSchema(&s), "parquet schema " + path);
      std::vector<int> leaves;
      for (const auto& name : columns) {
        int fi = s->GetFieldIndex(name);
        if (fi < 0) throw std::runtime_error(path + ": column '" + name + "' not found (files must share one schema)");
        const auto& sf = rd->manifest().schema_fields[static_cast<size_t>(fi)];
        if (!sf.is_leaf()) throw std::runtime_error(path + ": column '" + name + "' is nested");
        leaves.push_back(sf.column_index);
      }
      auto br = ok(rd->GetRecordBatchReader({static_cast<int>(unit.index)}, leaves), "read " + path);
      std::shared_ptr<arrow::RecordBatch> batch;
      while (true) {
        ok(br->ReadNext(&batch), "read " + path);
        if (!batch) break;
        fn(batch);
      }
      break;
    }
    case Format::Orc: {
      auto rd = ok(arrow::adapters::orc::ORCFileReader::Open(open_file(unit.file), arrow::default_memory_pool()),
                   "orc " + path);
      auto batch = ok(rd->ReadStripe(unit.index, columns), "read stripe " + path);
      // ReadStripe keeps file order; put columns in the requested order.
      std::vector<std::shared_ptr<arrow::Array>> arrays;
      arrow::FieldVector fields;
      for (const auto& name : columns) {
        int i = batch->schema()->GetFieldIndex(name);
        if (i < 0) throw std::runtime_error(path + ": column '" + name + "' not found");
        arrays.push_back(batch->column(i));
        fields.push_back(batch->schema()->field(i));
      }
      auto ordered = arrow::RecordBatch::Make(arrow::schema(fields), batch->num_rows(), arrays);
      const int64_t step = 64 * 1024;
      for (int64_t off = 0; off < ordered->num_rows(); off += step) fn(ordered->Slice(off, step));
      break;
    }
    case Format::Csv: {
      auto ro = read_options(side_.csv);
      auto co = arrow::csv::ConvertOptions::Defaults();
      co.include_columns = columns;
      co.null_values = side_.csv.null_values;
      co.strings_can_be_null = csv_strings_null;
      co.quoted_strings_can_be_null = false;  // a quoted value is never NULL
      for (const auto& kv : csv_types) co.column_types[kv.first] = kv.second;
      auto rd = ok(arrow::csv::StreamingReader::Make(arrow::io::default_io_context(), open_stream(unit.file), ro,
                                                     parse_options(side_.csv), co),
                   "csv " + path);
      std::shared_ptr<arrow::RecordBatch> batch;
      while (true) {
        ok(rd->ReadNext(&batch), "read " + path);
        if (!batch) break;
        fn(batch);
      }
      break;
    }
  }
}

}  // namespace fastcmp
