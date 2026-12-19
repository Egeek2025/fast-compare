// Shared by the writers of `fastcmp diff` (engine.cpp) and `fastcmp delta` (delta.cpp):
// Arrow column builders filled from nkdiff's row encoding, conversion back to the
// canonical column types, and Parquet writer settings.
#pragma once

#include <arrow/api.h>
#include <parquet/properties.h>

#include <memory>
#include <string>
#include <vector>

#include "align.h"
#include "config.h"

namespace fastcmp {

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

  explicit OutColumn(nkdiff::Type t = nkdiff::Type::Int64);
  // Appends the encoded value at q (tag byte first) and advances q past it.
  void append_encoded(const char*& q);
  void append_null();
};

std::shared_ptr<arrow::Array> finish_column(OutColumn& c, int64_t n);

// Physical array (as decoded) -> the column's canonical type.
std::shared_ptr<arrow::Array> phys_to_canon(const ColumnPlan& c, const std::shared_ptr<arrow::Array>& a);

parquet::Compression::type codec_of(const std::string& s);

// Writer settings: compression and dictionary encoding. With cfg.dictionary_auto, samples
// up to 64k rows of `batch` and turns dictionary encoding off for plan columns where more
// than half the sampled values are distinct. `dict_off` receives the columns turned off.
std::shared_ptr<parquet::WriterProperties> writer_props(const Config& cfg, const Plan& plan,
                                                        const arrow::RecordBatch& batch,
                                                        std::vector<std::string>* dict_off);

}  // namespace fastcmp
