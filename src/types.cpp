#include "nkdiff/types.h"

#include <stdexcept>

namespace nkdiff {

const char* type_name(Type t) {
  switch (t) {
    case Type::Int64: return "INT64";
    case Type::Int32: return "INT32";
    case Type::Float64: return "FLOAT64";
    case Type::String: return "STRING";
    case Type::Bool: return "BOOL";
  }
  return "?";
}

void OwnedColumn::reserve(size_t rows, size_t avg_string_bytes) {
  validity.reserve(rows);
  switch (type) {
    case Type::Int64: i64.reserve(rows); break;
    case Type::Int32: i32.reserve(rows); break;
    case Type::Float64: f64.reserve(rows); break;
    case Type::Bool: b8.reserve(rows); break;
    case Type::String:
      offsets.reserve(rows + 1);
      data.reserve(rows * avg_string_bytes);
      break;
  }
}

void OwnedColumn::append(const Value& v) {
  validity.push_back(v.is_null ? 0 : 1);
  if (v.is_null) has_nulls = true;
  switch (type) {
    case Type::Int64: i64.push_back(v.is_null ? 0 : v.i); break;
    case Type::Int32: i32.push_back(v.is_null ? 0 : static_cast<int32_t>(v.i)); break;
    case Type::Float64: f64.push_back(v.is_null ? 0.0 : v.d); break;
    case Type::Bool: b8.push_back(v.is_null ? 0 : (v.i ? 1 : 0)); break;
    case Type::String:
      if (!v.is_null) data.append(v.s);
      offsets.push_back(static_cast<int64_t>(data.size()));
      break;
  }
}

Column OwnedColumn::view() const {
  Column c;
  c.type = type;
  c.validity = has_nulls ? validity.data() : nullptr;
  switch (type) {
    case Type::Int64: c.values = i64.data(); break;
    case Type::Int32: c.values = i32.data(); break;
    case Type::Float64: c.values = f64.data(); break;
    case Type::Bool: c.values = b8.data(); break;
    case Type::String:
      c.offsets = offsets.data();
      c.data = data.data();
      break;
  }
  return c;
}

OwnedBatch::OwnedBatch(const Schema& schema) {
  columns.resize(schema.num_columns());
  for (size_t i = 0; i < columns.size(); ++i) columns[i].type = schema.types[i];
}

void OwnedBatch::append_row(const Row& row) {
  if (row.size() != columns.size()) throw std::invalid_argument("row width differs from schema");
  for (size_t i = 0; i < columns.size(); ++i) columns[i].append(row[i]);
  ++num_rows;
}

Batch OwnedBatch::view() const {
  Batch b;
  b.num_rows = num_rows;
  b.columns.reserve(columns.size());
  for (const auto& c : columns) b.columns.push_back(c.view());
  return b;
}

Row OwnedBatch::row(size_t i) const {
  Row r;
  r.reserve(columns.size());
  for (const auto& c : columns) {
    if (!c.validity[i]) {
      r.push_back(Value::null());
      continue;
    }
    switch (c.type) {
      case Type::Int64: r.push_back(Value::int64(c.i64[i])); break;
      case Type::Int32: r.push_back(Value::int64(c.i32[i])); break;
      case Type::Float64: r.push_back(Value::float64(c.f64[i])); break;
      case Type::Bool: r.push_back(Value::boolean(c.b8[i] != 0)); break;
      case Type::String:
        r.push_back(Value::str(c.data.substr(static_cast<size_t>(c.offsets[i]),
                                             static_cast<size_t>(c.offsets[i + 1] - c.offsets[i]))));
        break;
    }
  }
  return r;
}

}  // namespace nkdiff
