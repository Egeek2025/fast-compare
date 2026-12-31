#include "outcol.h"

#include <arrow/adapters/orc/adapter.h>
#include <arrow/compute/api.h>
#include <parquet/arrow/writer.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <set>
#include <stdexcept>

namespace fastcmp {

namespace {
template <typename T>
T ok(arrow::Result<T> r, const char* what) {
  if (!r.ok()) throw std::runtime_error(std::string(what) + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}
void ok(const arrow::Status& s, const char* what) {
  if (!s.ok()) throw std::runtime_error(std::string(what) + ": " + s.ToString());
}
}  // namespace

OutColumn::OutColumn(nkdiff::Type t) : nk(t) {
  if (nk == nkdiff::Type::String) ok(offs.Append(0), "append");
}

void OutColumn::append_null() {
  ok(valid.Append(false), "append");
  ++nulls;
  switch (nk) {
    case nkdiff::Type::Int64: ok(i64.Append(0), "append"); break;
    case nkdiff::Type::Float64: ok(f64.Append(0), "append"); break;
    case nkdiff::Type::Int32: ok(i32.Append(0), "append"); break;
    case nkdiff::Type::Bool: ok(b.Append(false), "append"); break;
    case nkdiff::Type::String: ok(offs.Append(data.length()), "append"); break;
  }
}

void OutColumn::append_encoded(const char*& q) {
  const bool v = *q++ != 0;
  if (!v) {
    append_null();
    return;
  }
  ok(valid.Append(true), "append");
  switch (nk) {
    case nkdiff::Type::Int64: { int64_t x; std::memcpy(&x, q, 8); q += 8; ok(i64.Append(x), "append"); break; }
    case nkdiff::Type::Float64: { double x; std::memcpy(&x, q, 8); q += 8; ok(f64.Append(x), "append"); break; }
    case nkdiff::Type::Int32: { int32_t x; std::memcpy(&x, q, 4); q += 4; ok(i32.Append(x), "append"); break; }
    case nkdiff::Type::Bool: ok(b.Append(*q++ != 0), "append"); break;
    case nkdiff::Type::String: {
      uint32_t len;
      std::memcpy(&len, q, 4);
      q += 4;
      ok(data.Append(q, len), "append");
      q += len;
      ok(offs.Append(data.length()), "append");
      break;
    }
  }
}

std::shared_ptr<arrow::Array> finish_column(OutColumn& c, int64_t n) {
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
  if (s == "gzip" || s == "zlib") return parquet::Compression::GZIP;
  if (s == "lz4") return parquet::Compression::LZ4;
  if (s == "none" || s == "uncompressed") return parquet::Compression::UNCOMPRESSED;
  throw std::invalid_argument("unknown compression: " + s);
}


std::shared_ptr<parquet::WriterProperties> writer_props(const Config& cfg, const Plan& plan,
                                                        const arrow::RecordBatch& batch,
                                                        std::vector<std::string>* dict_off) {
  constexpr int64_t kSample = 65536;
  std::set<std::string> off(cfg.dictionary_off.begin(), cfg.dictionary_off.end());
  const std::set<std::string> on(cfg.dictionary_on.begin(), cfg.dictionary_on.end());
  if (cfg.dictionary_auto) {
    const int64_t n = std::min<int64_t>(batch.num_rows(), kSample);
    for (const auto& c : plan.cols) {
      if (on.count(c.name) || off.count(c.name) || c.nk == nkdiff::Type::Bool) continue;
      auto full = batch.GetColumnByName(c.name);
      if (!full) continue;
      auto col = full->Slice(0, n);
      const int64_t values = col->length() - col->null_count();
      if (values < 1000) continue;  // too few to judge; keep the default
      auto d = ok(arrow::compute::CallFunction("count_distinct", {col}), "count_distinct");
      const int64_t distinct = std::static_pointer_cast<arrow::Int64Scalar>(d.scalar())->value;
      if (distinct * 2 > values) off.insert(c.name);
    }
  }
  parquet::WriterProperties::Builder b;
  b.compression(codec_of(cfg.compression))->max_row_group_length(1 << 20);
  for (const auto& name : off) b.disable_dictionary(name);
  if (dict_off) dict_off->assign(off.begin(), off.end());
  return b.build();
}

void check_output(const Config& cfg) {
  if (cfg.out_format != "parquet" && cfg.out_format != "orc")
    throw std::invalid_argument("output format must be parquet or orc: " + cfg.out_format);
  codec_of(cfg.compression);
}

const char* output_ext(const Config& cfg) { return cfg.out_format == "orc" ? ".orc" : ".parquet"; }

std::shared_ptr<arrow::DataType> file_type(const Config& cfg, const std::shared_ptr<arrow::DataType>& ty) {
  const bool orc_out = cfg.out_format == "orc";
  const bool hive3 = cfg.compat == "hive3";
  switch (ty->id()) {
    // ORC has no time of day or duration, and Hive has neither: text and int64.
    case arrow::Type::TIME32: case arrow::Type::TIME64: return orc_out || hive3 ? arrow::utf8() : ty;  // "08:30:00.250"
    case arrow::Type::DURATION: return orc_out || hive3 ? arrow::int64() : ty;
    // ORC and Hive have no unsigned integers (Hive reads a Parquet uint32 above 2^31 as NULL).
    case arrow::Type::UINT8: return orc_out || hive3 ? arrow::int16() : ty;
    case arrow::Type::UINT16: return orc_out || hive3 ? arrow::int32() : ty;
    case arrow::Type::UINT32: return orc_out || hive3 ? arrow::int64() : ty;
    case arrow::Type::UINT64: return orc_out || hive3 ? arrow::decimal128(20, 0) : ty;
    case arrow::Type::TIMESTAMP: {
      const auto& ts = static_cast<const arrow::TimestampType&>(*ty);
      // Hive 3's ORC reader has no timestamp with local time zone: same int64 values, UTC wall clock.
      if (orc_out && hive3 && !ts.timezone().empty()) return arrow::timestamp(ts.unit());
      return ty;
    }
    default: return ty;
  }
}

namespace {
std::string hive_type(const arrow::DataType& t, std::string* note) {
  switch (t.id()) {
    case arrow::Type::BOOL: return "BOOLEAN";
    case arrow::Type::INT8: return "TINYINT";
    case arrow::Type::INT16: case arrow::Type::UINT8: return "SMALLINT";
    case arrow::Type::INT32: case arrow::Type::UINT16: return "INT";
    case arrow::Type::INT64: case arrow::Type::UINT32: return "BIGINT";
    case arrow::Type::UINT64: return "DECIMAL(20,0)";
    case arrow::Type::FLOAT: return "FLOAT";
    case arrow::Type::DOUBLE: return "DOUBLE";
    case arrow::Type::DECIMAL128: case arrow::Type::DECIMAL256: {
      const auto& d = static_cast<const arrow::DecimalType&>(t);
      return "DECIMAL(" + std::to_string(d.precision()) + "," + std::to_string(d.scale()) + ")";
    }
    case arrow::Type::STRING: case arrow::Type::LARGE_STRING: case arrow::Type::NA: return "STRING";
    case arrow::Type::BINARY: case arrow::Type::LARGE_BINARY: case arrow::Type::FIXED_SIZE_BINARY: return "BINARY";
    case arrow::Type::DATE32: case arrow::Type::DATE64: return "DATE";
    case arrow::Type::TIMESTAMP: return "TIMESTAMP";
    case arrow::Type::TIME32: case arrow::Type::TIME64:
      *note = "Hive has no TIME type; with --compat hive3 this column is written as text";
      return "STRING";
    case arrow::Type::DURATION:
      *note = "Hive has no duration type; with --compat hive3 this column is written as int64";
      return "BIGINT";
    default:
      *note = "no Hive type for " + t.ToString();
      return "STRING";
  }
}
}  // namespace

std::string hive_table_name(const Config& cfg, const std::string& out_uri) {
  std::string base = cfg.table;
  if (base.empty()) {
    std::string u = out_uri;
    while (!u.empty() && u.back() == '/') u.pop_back();
    base = u.substr(u.find_last_of('/') + 1);
    // .../orders_diff/dt=20261231: the table is orders_diff, the last part is its partition.
    while (base.find('=') != std::string::npos && u.find_last_of('/') != std::string::npos && u.find_last_of('/') > 0) {
      u = u.substr(0, u.find_last_of('/'));
      base = u.substr(u.find_last_of('/') + 1);
    }
  }
  std::string name;
  for (char ch : base) {
    const unsigned char c = static_cast<unsigned char>(ch);
    name += std::isalnum(c) ? static_cast<char>(std::tolower(c)) : (ch == '.' && cfg.table.size() ? '.' : '_');
  }
  if (name.empty() || std::isdigit(static_cast<unsigned char>(name[0]))) name = "t_" + name;
  return name;
}

namespace {
std::string quote_name(const std::string& name) {
  std::string q = "`";
  for (char c : name) q += c == '`' ? std::string("``") : std::string(1, c);
  return q + "`";
}
std::string quote_string(const std::string& v) {
  std::string q = "'";
  for (char c : v) q += c == '\'' ? std::string("\\'") : c == '\\' ? std::string("\\\\") : std::string(1, c);
  return q + "'";
}
}  // namespace

void check_partition(const Config& cfg, const Plan& plan) {
  for (const auto& [k, v] : cfg.hive_partition) {
    for (char c : k)
      if (!std::isalnum(static_cast<unsigned char>(c)) && c != '_')
        throw std::invalid_argument("partition column '" + k + "': use letters, digits and _");
    if (v.empty()) throw std::invalid_argument("partition column '" + k + "' has no value");
    std::string lk;
    for (char c : k) lk += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    for (const auto& f : plan.out_schema->fields()) {
      std::string lf;
      for (char c : f->name()) lf += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      if (lf == lk)
        throw std::invalid_argument("partition column '" + k + "' is also a column of the result; pick another name");
    }
  }
}

std::string hive_create_table(const Config& cfg, const std::string& table, const arrow::FieldVector& fields,
                              const std::string& location, const std::string& version) {
  std::string out = "-- Hive table " + table + " over this fastcmp " + version + " output.\n"
                    "-- Columns and types are those written to the files (schema.json: written_as).\n";
  bool has_ts = false;
  for (const auto& f : fields) has_ts |= f->type()->id() == arrow::Type::TIMESTAMP;
  if (cfg.compat != "hive3") {
    if (cfg.compression == "zstd" || cfg.compression == "lz4")
      out += "-- Hive 3 usually cannot read " + cfg.compression + " files: rerun with --compat hive3 for Hive 3.\n";
    else if (has_ts)
      out += "-- Hive 3 cannot read these timestamp columns: rerun with --compat hive3 for Hive 3.\n";
  }
  if (location.rfind("s3://", 0) == 0) out += "-- On S3, Hive usually needs the s3a scheme in LOCATION.\n";
  out += "CREATE EXTERNAL TABLE IF NOT EXISTS " + table + " (\n";
  for (size_t i = 0; i < fields.size(); ++i) {
    std::string note;
    std::string ty = hive_type(*file_type(cfg, fields[i]->type()), &note);
    out += "  " + quote_name(fields[i]->name()) + " " + ty + (i + 1 < fields.size() ? "," : "");
    if (!note.empty()) out += "  -- " + note;
    out += "\n";
  }
  out += ")\n";
  const std::string stored = std::string("STORED AS ") + (cfg.out_format == "orc" ? "ORC" : "PARQUET");
  if (cfg.hive_partition.empty()) {
    out += stored + "\nLOCATION " + quote_string(location) + ";\n";
    out += "-- An existing table is pointed at the directory of this run.\n";
    out += "ALTER TABLE " + table + " SET LOCATION " + quote_string(location) + ";\n";
    return out;
  }
  std::string cols, spec, shown;
  for (const auto& [k, v] : cfg.hive_partition) {
    cols += (cols.empty() ? "" : ", ") + quote_name(k) + " STRING";
    spec += (spec.empty() ? "" : ", ") + quote_name(k) + "=" + quote_string(v);
    shown += (shown.empty() ? "" : " ") + k + "=" + v;
  }
  out += "PARTITIONED BY (" + cols + ")\n" + stored + ";\n";
  // Comments hold no ; or quote: beeline splits statements before it drops comments.
  std::string safe;
  for (char c : shown) safe += (c == ';' || c == '\'' || c == '"' || c == '`') ? '_' : c;
  out += "-- This run is the partition " + safe + ", replacing that partition of an earlier run (its files stay).\n";
  out += "ALTER TABLE " + table + " DROP IF EXISTS PARTITION (" + spec + ");\n";
  out += "ALTER TABLE " + table + " ADD PARTITION (" + spec + ") LOCATION " + quote_string(location) + ";\n";
  return out;
}

void write_output_file(const Config& cfg, const std::shared_ptr<arrow::io::OutputStream>& out,
                       const std::shared_ptr<arrow::Table>& table,
                       const std::shared_ptr<parquet::WriterProperties>& props,
                       const std::shared_ptr<parquet::ArrowWriterProperties>& arrow_props) {
  std::shared_ptr<arrow::Table> t = table;
  for (int i = 0; i < t->num_columns(); ++i) {
    const auto& f = t->schema()->field(i);
    const auto& ty = f->type();
    auto to = file_type(cfg, ty);
    if (to->Equals(*ty)) continue;
    std::vector<std::shared_ptr<arrow::Array>> chunks;
    for (const auto& c : t->column(i)->chunks()) {
      if (ty->id() == arrow::Type::TIMESTAMP || ty->id() == arrow::Type::DURATION)
        chunks.push_back(ok(c->View(to), "view"));
      else
        chunks.push_back(ok(arrow::compute::Cast(*c, to, arrow::compute::CastOptions::Safe()), "cast for output"));
    }
    t = ok(t->SetColumn(i, f->WithType(to), std::make_shared<arrow::ChunkedArray>(chunks, to)), "set column");
  }
  if (cfg.out_format != "orc") {
    // A column that is NULL in every row of a row group gets an empty dictionary, and Hive's
    // vectorized Parquet reader (the default for Hive 3 queries) fails on it with
    // ArrayIndexOutOfBoundsException. Such a column has no values to encode: write it plain.
    constexpr int64_t kRowGroup = 1 << 20;
    std::vector<std::string> all_null;
    for (int i = 0; i < t->num_columns(); ++i) {
      const auto& col = t->column(i);
      if (col->null_count() == 0) continue;
      for (int64_t off = 0; off < t->num_rows(); off += kRowGroup) {
        auto part = col->Slice(off, kRowGroup);
        if (part->null_count() == part->length()) { all_null.push_back(t->field(i)->name()); break; }
      }
    }
    auto use = props;
    if (!all_null.empty()) {
      // Builder(const WriterProperties&) copies only the defaults in older Arrow (20, used for
      // the el7/el8/el9 packages), not the per-column choices: carry those over by hand.
      parquet::WriterProperties::Builder b(*props);
      for (const auto& f : t->schema()->fields()) {
        const auto path = parquet::schema::ColumnPath::FromDotString(f->name());
        if (props->dictionary_enabled(path)) b.enable_dictionary(f->name()); else b.disable_dictionary(f->name());
        b.compression(f->name(), props->compression(path));
      }
      for (const auto& name : all_null) b.disable_dictionary(name);
      use = b.build();
    }
    ok(parquet::arrow::WriteTable(*t, arrow::default_memory_pool(), out, kRowGroup, use, arrow_props), "write parquet");
    return;
  }
  namespace orc = arrow::adapters::orc;
  orc::WriteOptions o;
  switch (codec_of(cfg.compression)) {
    case parquet::Compression::ZSTD: o.compression = arrow::Compression::ZSTD; break;
    case parquet::Compression::SNAPPY: o.compression = arrow::Compression::SNAPPY; break;
    case parquet::Compression::GZIP: o.compression = arrow::Compression::GZIP; break;  // ORC's ZLIB
    case parquet::Compression::LZ4: o.compression = arrow::Compression::LZ4_FRAME; break;
    default: o.compression = arrow::Compression::UNCOMPRESSED; break;
  }
  auto w = ok(orc::ORCFileWriter::Open(out.get(), o), "open orc writer");
  ok(w->Write(*t), "write orc");
  ok(w->Close(), "close orc writer");
}

}  // namespace fastcmp
