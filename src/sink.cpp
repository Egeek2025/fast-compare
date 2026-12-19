#include "nkdiff/sink.h"

#include <cstdio>

namespace nkdiff {

const char* side_name(Side s) { return s == Side::LeftExtra ? "left" : "right"; }

void MemorySink::on_row(Side side, uint64_t count, const char* encoded, size_t len) {
  rows_.push_back(DiffRow{side, count, decode_row(schema_, encoded, len)});
}

namespace {
void csv_string(std::ostream& out, const std::string& s) {
  out << '"';
  for (char c : s) {
    if (c == '"') out << '"';
    out << c;
  }
  out << '"';
}
}  // namespace

void CsvSink::begin(const Schema& schema) {
  schema_ = schema;
  out_ << "_side,_count";
  for (size_t i = 0; i < schema.num_columns(); ++i) {
    out_ << ',';
    if (i < schema.names.size() && !schema.names[i].empty()) out_ << schema.names[i];
    else out_ << "c" << i;
  }
  out_ << '\n';
}

void CsvSink::on_row(Side side, uint64_t count, const char* encoded, size_t len) {
  Row row = decode_row(schema_, encoded, len);
  out_ << side_name(side) << ',' << count;
  for (size_t i = 0; i < row.size(); ++i) {
    out_ << ',';
    const Value& v = row[i];
    if (v.is_null) { out_ << "\\N"; continue; }
    switch (schema_.types[i]) {
      case Type::Int64:
      case Type::Int32: out_ << v.i; break;
      case Type::Bool: out_ << (v.i ? "true" : "false"); break;
      case Type::Float64: {
        char buf[64];
        std::snprintf(buf, sizeof buf, "%.17g", v.d);
        out_ << buf;
        break;
      }
      case Type::String: csv_string(out_, v.s); break;
    }
  }
  out_ << '\n';
}

Schema ColumnarSink::output_schema(const Schema& table) {
  Schema s;
  s.types.push_back(Type::Int32);
  s.names.push_back("_side");  // 0 = left extra, 1 = right extra
  s.types.push_back(Type::Int64);
  s.names.push_back("_count");
  for (size_t i = 0; i < table.num_columns(); ++i) {
    s.types.push_back(table.types[i]);
    s.names.push_back(i < table.names.size() ? table.names[i] : "c" + std::to_string(i));
  }
  return s;
}

void ColumnarSink::begin(const Schema& schema) {
  table_schema_ = schema;
  out_schema_ = output_schema(schema);
  chunk_ = std::make_unique<OwnedBatch>(out_schema_);
}

void ColumnarSink::on_row(Side side, uint64_t count, const char* encoded, size_t len) {
  Row row = decode_row(table_schema_, encoded, len);
  row.insert(row.begin(), Value::int64(static_cast<int64_t>(count)));
  row.insert(row.begin(), Value::int64(side == Side::LeftExtra ? 0 : 1));
  chunk_->append_row(row);
  if (chunk_->num_rows >= chunk_rows_) flush();
}

void ColumnarSink::flush() {
  if (chunk_ && chunk_->num_rows > 0) {
    cb_(out_schema_, *chunk_);
    chunk_ = std::make_unique<OwnedBatch>(out_schema_);
  }
}

void ColumnarSink::finish() { flush(); }

}  // namespace nkdiff
