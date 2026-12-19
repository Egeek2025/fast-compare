// nkdiff: multiset diff of two tables without a primary key.
// Core data types: a non-owning columnar batch view (engine-agnostic, zero-copy
// from Arrow / ClickHouse / DuckDB style buffers) plus a small owning builder
// used by tests, benchmarks and the columnar output sink.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace nkdiff {

enum class Type : uint8_t {
  Int64 = 1,    // also DATE/TIMESTAMP/DECIMAL(<=18) stored as int64 by the engine
  Int32 = 2,
  Float64 = 3,
  String = 4,   // arbitrary bytes, length-delimited (VARCHAR / BINARY)
  Bool = 5,     // one byte per value, 0 or 1
};

const char* type_name(Type t);

struct Schema {
  std::vector<Type> types;
  std::vector<std::string> names;  // optional, used by output sinks
  size_t num_columns() const { return types.size(); }
};

// Non-owning view of one column of a batch.
//   validity : one byte per row, nonzero = value present, 0 = NULL.
//              nullptr means "no NULLs in this batch" (ClickHouse null_map style;
//              an Arrow bitmap can be expanded once per batch).
//   values   : int64_t* / int32_t* / double* / uint8_t* for fixed-width types.
//   offsets  : String only, num_rows + 1 entries, value i is data[offsets[i], offsets[i+1]).
struct Column {
  Type type = Type::Int64;
  const uint8_t* validity = nullptr;
  const void* values = nullptr;
  const int64_t* offsets = nullptr;
  const char* data = nullptr;
};

struct Batch {
  size_t num_rows = 0;
  std::vector<Column> columns;
};

// A decoded cell, used by sinks and tests. Not used on the hot path.
struct Value {
  bool is_null = true;
  int64_t i = 0;      // Int64, Int32, Bool
  double d = 0.0;     // Float64
  std::string s;      // String

  static Value null() { return Value{}; }
  static Value int64(int64_t v) { Value x; x.is_null = false; x.i = v; return x; }
  static Value float64(double v) { Value x; x.is_null = false; x.d = v; return x; }
  static Value str(std::string v) { Value x; x.is_null = false; x.s = std::move(v); return x; }
  static Value boolean(bool v) { Value x; x.is_null = false; x.i = v ? 1 : 0; return x; }
};

using Row = std::vector<Value>;

// Owning column storage with append helpers.
struct OwnedColumn {
  Type type = Type::Int64;
  bool has_nulls = false;
  std::vector<uint8_t> validity;
  std::vector<int64_t> i64;
  std::vector<int32_t> i32;
  std::vector<double> f64;
  std::vector<uint8_t> b8;
  std::vector<int64_t> offsets{0};
  std::string data;

  void append(const Value& v);
  size_t size() const { return validity.size(); }
  Column view() const;
  void reserve(size_t rows, size_t avg_string_bytes = 16);
};

struct OwnedBatch {
  std::vector<OwnedColumn> columns;
  size_t num_rows = 0;

  explicit OwnedBatch(const Schema& schema);
  OwnedBatch() = default;
  void append_row(const Row& row);
  Batch view() const;
  Row row(size_t i) const;
};

}  // namespace nkdiff
