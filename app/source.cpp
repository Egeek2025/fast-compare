#include "source.h"

#include <arrow/adapters/orc/adapter.h>
#include <arrow/csv/api.h>
#include <arrow/io/api.h>
#include <arrow/util/compression.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>
#include <parquet/file_reader.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <stdexcept>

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

bool hidden(const fs::path& rel) {
  for (const auto& part : rel) {
    std::string s = part.string();
    if (!s.empty() && (s[0] == '.' || s[0] == '_')) return true;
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

std::shared_ptr<arrow::io::InputStream> open_stream(const std::string& path) {
  auto raw = ok(arrow::io::ReadableFile::Open(path), "open " + path);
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

std::unique_ptr<Dataset> Dataset::Open(const SideConfig& side, const std::string& label) {
  auto ds = std::make_unique<Dataset>();
  ds->side_ = side;
  ds->label_ = label;
  if (side.uri.empty()) throw std::invalid_argument(label + ": uri is required");
  fs::path root(side.uri);
  if (side.uri.find("://") != std::string::npos && side.uri.rfind("file://", 0) != 0)
    throw std::invalid_argument(label + ": only local paths are supported in this version: " + side.uri);
  if (side.uri.rfind("file://", 0) == 0) root = side.uri.substr(7);
  if (!fs::exists(root)) throw std::invalid_argument(label + ": path does not exist: " + root.string());

  std::vector<fs::path> paths;
  if (fs::is_regular_file(root)) {
    paths.push_back(root);
  } else {
    for (auto it = fs::recursive_directory_iterator(root); it != fs::recursive_directory_iterator(); ++it) {
      if (!it->is_regular_file()) continue;
      if (hidden(fs::relative(it->path(), root))) continue;
      paths.push_back(it->path());
    }
  }
  std::sort(paths.begin(), paths.end());

  // Format: configured, else from the extensions found.
  if (!side.format.empty()) {
    ds->format_ = format_from(side.format);
  } else {
    std::string seen;
    for (auto& p : paths) {
      std::string e = data_ext(p, nullptr);
      if (e == ".parquet" || e == ".orc" || e == ".csv" || e == ".tsv" || e == ".dsv") {
        if (!seen.empty() && seen != e) throw std::invalid_argument(label + ": mixed file types, set format");
        seen = e;
      }
    }
    if (seen.empty()) throw std::invalid_argument(label + ": no .parquet/.orc/.csv files found, set format");
    ds->format_ = format_from(seen.substr(1));
  }
  for (auto& p : paths) {
    std::string e = data_ext(p, nullptr);
    bool keep = false;
    switch (ds->format_) {
      case Format::Parquet: keep = e == ".parquet" || e == ".parq" || e.empty(); break;
      case Format::Orc: keep = e == ".orc" || e.empty(); break;
      case Format::Csv: keep = e == ".csv" || e == ".tsv" || e == ".dsv" || e == ".txt" || e.empty(); break;
    }
    if (!keep) continue;
    FileInfo fi;
    fi.path = p.string();
    fi.size = static_cast<int64_t>(fs::file_size(p));
    auto t = fs::last_write_time(p);
    fi.mtime = std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::clock_cast<std::chrono::system_clock>(t).time_since_epoch())
                   .count();
    ds->files_.push_back(fi);
  }
  if (ds->files_.empty()) throw std::invalid_argument(label + ": no " + format_name(ds->format_) + " files found");

  // Schema of the first file; every file is checked when it is read.
  const std::string& first = ds->files_[0].path;
  switch (ds->format_) {
    case Format::Parquet: {
      auto in = ok(arrow::io::ReadableFile::Open(first), "open " + first);
      auto rd = ok(parquet::arrow::OpenFile(in, arrow::default_memory_pool()), "parquet " + first);
      ok(rd->GetSchema(&ds->schema_), "parquet schema " + first);
      break;
    }
    case Format::Orc: {
      auto in = ok(arrow::io::ReadableFile::Open(first), "open " + first);
      auto rd = ok(arrow::adapters::orc::ORCFileReader::Open(in, arrow::default_memory_pool()), "orc " + first);
      ds->schema_ = ok(rd->ReadSchema(), "orc schema " + first);
      break;
    }
    case Format::Csv: {
      // Names only: every column is read as text here; types come from the plan.
      auto ro = read_options(side.csv);
      auto co = arrow::csv::ConvertOptions::Defaults();
      auto rd = ok(arrow::csv::StreamingReader::Make(arrow::io::default_io_context(), open_stream(first), ro,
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

int64_t Dataset::total_bytes() const {
  int64_t n = 0;
  for (const auto& f : files_) n += f.size;
  return n;
}

std::vector<WorkUnit> Dataset::units() const {
  std::vector<WorkUnit> out;
  for (size_t i = 0; i < files_.size(); ++i) {
    const auto& f = files_[i];
    switch (format_) {
      case Format::Parquet: {
        auto in = ok(arrow::io::ReadableFile::Open(f.path), "open " + f.path);
        auto pr = parquet::ParquetFileReader::Open(in);
        int n = pr->metadata()->num_row_groups();
        for (int g = 0; g < n; ++g)
          out.push_back({i, g, pr->metadata()->RowGroup(g)->total_byte_size()});
        break;
      }
      case Format::Orc: {
        auto in = ok(arrow::io::ReadableFile::Open(f.path), "open " + f.path);
        auto rd = ok(arrow::adapters::orc::ORCFileReader::Open(in, arrow::default_memory_pool()), "orc " + f.path);
        int64_t n = rd->NumberOfStripes();
        for (int64_t s = 0; s < n; ++s) out.push_back({i, s, f.size / std::max<int64_t>(n, 1)});
        break;
      }
      case Format::Csv:
        out.push_back({i, -1, f.size});
        break;
    }
  }
  // Largest first, so the last units to finish are small.
  std::stable_sort(out.begin(), out.end(), [](const WorkUnit& a, const WorkUnit& b) { return a.est_bytes > b.est_bytes; });
  return out;
}

void Dataset::read(const WorkUnit& unit, const std::vector<std::string>& columns,
                   const std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>& csv_types,
                   bool csv_strings_null,
                   const std::function<void(const std::shared_ptr<arrow::RecordBatch>&)>& fn) const {
  const std::string& path = files_[unit.file].path;
  switch (format_) {
    case Format::Parquet: {
      auto in = ok(arrow::io::ReadableFile::Open(path), "open " + path);
      parquet::ArrowReaderProperties props;
      props.set_batch_size(64 * 1024);
      props.set_pre_buffer(true);
      parquet::arrow::FileReaderBuilder b;
      ok(b.Open(in), "parquet " + path);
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
      auto in = ok(arrow::io::ReadableFile::Open(path), "open " + path);
      auto rd = ok(arrow::adapters::orc::ORCFileReader::Open(in, arrow::default_memory_pool()), "orc " + path);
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
      auto rd = ok(arrow::csv::StreamingReader::Make(arrow::io::default_io_context(), open_stream(path), ro,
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
