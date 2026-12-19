#include "nkdiff/encode.h"

#include <cstring>
#include <stdexcept>

#include "nkdiff/hash.h"

namespace nkdiff {

namespace {
template <typename T>
void put(std::string& out, T v) {
  char buf[sizeof(T)];
  std::memcpy(buf, &v, sizeof(T));
  out.append(buf, sizeof(T));
}
template <typename T>
T get(const char*& p, const char* end) {
  if (p + sizeof(T) > end) throw std::runtime_error("truncated row encoding");
  T v;
  std::memcpy(&v, p, sizeof(T));
  p += sizeof(T);
  return v;
}
}  // namespace

void encode_row(const Schema& schema, const Batch& batch, size_t r, bool normalize_float, std::string& out) {
  for (size_t c = 0; c < schema.num_columns(); ++c) {
    const Column& col = batch.columns[c];
    if (col.validity && !col.validity[r]) {
      out.push_back(0);
      continue;
    }
    out.push_back(1);
    switch (schema.types[c]) {
      case Type::Int64: put(out, static_cast<const int64_t*>(col.values)[r]); break;
      case Type::Int32: put(out, static_cast<const int32_t*>(col.values)[r]); break;
      case Type::Bool: out.push_back(static_cast<const uint8_t*>(col.values)[r] ? 1 : 0); break;
      case Type::Float64:
        put(out, canonical_double_bits(static_cast<const double*>(col.values)[r], normalize_float));
        break;
      case Type::String: {
        int64_t a = col.offsets[r], b = col.offsets[r + 1];
        put(out, static_cast<uint32_t>(b - a));
        out.append(col.data + a, static_cast<size_t>(b - a));
        break;
      }
    }
  }
}

Row decode_row(const Schema& schema, const char* p, size_t len) {
  const char* end = p + len;
  Row row;
  row.reserve(schema.num_columns());
  for (size_t c = 0; c < schema.num_columns(); ++c) {
    uint8_t tag = get<uint8_t>(p, end);
    if (tag == 0) {
      row.push_back(Value::null());
      continue;
    }
    switch (schema.types[c]) {
      case Type::Int64: row.push_back(Value::int64(get<int64_t>(p, end))); break;
      case Type::Int32: row.push_back(Value::int64(get<int32_t>(p, end))); break;
      case Type::Bool: row.push_back(Value::boolean(get<uint8_t>(p, end) != 0)); break;
      case Type::Float64: {
        uint64_t bits = get<uint64_t>(p, end);
        double d;
        std::memcpy(&d, &bits, 8);
        row.push_back(Value::float64(d));
        break;
      }
      case Type::String: {
        uint32_t n = get<uint32_t>(p, end);
        if (p + n > end) throw std::runtime_error("truncated string in row encoding");
        row.push_back(Value::str(std::string(p, n)));
        p += n;
        break;
      }
    }
  }
  if (p != end) throw std::runtime_error("trailing bytes in row encoding");
  return row;
}

Row decode_row(const Schema& schema, const std::string& s) { return decode_row(schema, s.data(), s.size()); }

double sample_encoded_row_bytes(const Schema& schema, const Batch& batch, size_t max_rows) {
  size_t n = batch.num_rows < max_rows ? batch.num_rows : max_rows;
  if (n == 0) return 0.0;
  std::string buf;
  for (size_t r = 0; r < n; ++r) encode_row(schema, batch, r, true, buf);
  return static_cast<double>(buf.size()) / static_cast<double>(n);
}

}  // namespace nkdiff
