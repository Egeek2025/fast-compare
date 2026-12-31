#include "outcol.h"

#include <arrow/adapters/orc/adapter.h>
#include <arrow/compute/api.h>
#include <parquet/arrow/writer.h>

#include <algorithm>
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

void write_output_file(const Config& cfg, const std::shared_ptr<arrow::io::OutputStream>& out,
                       const std::shared_ptr<arrow::Table>& table,
                       const std::shared_ptr<parquet::WriterProperties>& props,
                       const std::shared_ptr<parquet::ArrowWriterProperties>& arrow_props) {
  const bool orc_out = cfg.out_format == "orc";
  const bool hive3 = cfg.compat == "hive3";
  std::shared_ptr<arrow::Table> t = table;
  for (int i = 0; i < t->num_columns(); ++i) {
    const auto& f = t->schema()->field(i);
    const auto& ty = f->type();
    // ORC has no such type, or Hive 3 cannot read it (it has no unsigned integers and reads a
    // Parquet uint32 above 2^31 as NULL): the nearest type that both have.
    std::shared_ptr<arrow::DataType> to;
    const bool fix_unsigned = orc_out || hive3;
    switch (ty->id()) {
      case arrow::Type::TIME32: case arrow::Type::TIME64: if (orc_out) to = arrow::utf8(); break;  // "08:30:00.250"
      case arrow::Type::DURATION: if (orc_out) to = arrow::int64(); break;
      default: break;
    }
    if (fix_unsigned) switch (ty->id()) {
      case arrow::Type::UINT8: to = arrow::int16(); break;
      case arrow::Type::UINT16: to = arrow::int32(); break;
      case arrow::Type::UINT32: to = arrow::int64(); break;
      case arrow::Type::UINT64: to = arrow::decimal128(20, 0); break;
      default: break;
    }
    if (orc_out && hive3 && ty->id() == arrow::Type::TIMESTAMP &&
        !static_cast<const arrow::TimestampType&>(*ty).timezone().empty())
      // Hive 3's ORC reader has no timestamp with local time zone: same int64 values, UTC wall clock.
      to = arrow::timestamp(static_cast<const arrow::TimestampType&>(*ty).unit());
    if (!to) continue;
    std::vector<std::shared_ptr<arrow::Array>> chunks;
    for (const auto& c : t->column(i)->chunks()) {
      if (ty->id() == arrow::Type::TIMESTAMP || ty->id() == arrow::Type::DURATION)
        chunks.push_back(ok(c->View(to), "view"));
      else
        chunks.push_back(ok(arrow::compute::Cast(*c, to, arrow::compute::CastOptions::Safe()), "cast for output"));
    }
    t = ok(t->SetColumn(i, f->WithType(to), std::make_shared<arrow::ChunkedArray>(chunks, to)), "set column");
  }
  if (!orc_out) {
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
      parquet::WriterProperties::Builder b(*props);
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
