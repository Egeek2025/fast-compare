// Canonical, decodable row encoding used for exact comparison in stage 3 and for
// handing rows to output sinks. Two rows encode to identical bytes iff they are
// equal under the same rules the hash uses (NULL distinct from every value,
// optional -0.0 / NaN normalization).
//
// Layout per column: 1 tag byte (0 = NULL, 1 = value), then for a value:
//   Int64 / Float64 : 8 bytes little-endian (Float64 = canonical bit pattern)
//   Int32           : 4 bytes
//   Bool            : 1 byte
//   String          : 4-byte length + bytes
#pragma once

#include <string>

#include "nkdiff/types.h"

namespace nkdiff {

void encode_row(const Schema& schema, const Batch& batch, size_t row, bool normalize_float, std::string& out);
Row decode_row(const Schema& schema, const char* p, size_t len);
Row decode_row(const Schema& schema, const std::string& s);

// Average encoded size over a sample of rows (for memory planning).
double sample_encoded_row_bytes(const Schema& schema, const Batch& batch, size_t max_rows = 1024);

}  // namespace nkdiff
