// Shared by the writers of `fastcmp diff` (engine.cpp) and `fastcmp delta` (delta.cpp):
// Arrow column builders filled from nkdiff's row encoding, conversion back to the
// canonical column types, and Parquet writer settings.
#pragma once

#include <arrow/api.h>
#include <arrow/io/interfaces.h>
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

// Output file format (cfg.out_format: parquet | orc). check_output rejects an unknown
// format or codec before any work; output_ext is ".parquet" or ".orc".
void check_output(const Config& cfg);
const char* output_ext(const Config& cfg);

// The type a column of type `ty` is written as in the output files (see write_output_file).
std::shared_ptr<arrow::DataType> file_type(const Config& cfg, const std::shared_ptr<arrow::DataType>& ty);

// Hive DDL for an output directory: CREATE EXTERNAL TABLE over `location` with `fields` (as
// Arrow types before file_type), STORED AS the output format. hive_table_name is cfg.table, or the
// last part of the output path, made a valid Hive name.
std::string hive_table_name(const Config& cfg, const std::string& out_uri);
// With cfg.hive_partition the table is PARTITIONED BY those columns and `location` is added as
// that partition (an earlier one is dropped first); otherwise the table is over `location`.
// check_partition rejects partition columns that are not plain names or clash with the result.
void check_partition(const Config& cfg, const Plan& plan);
std::string hive_create_table(const Config& cfg, const std::string& table, const arrow::FieldVector& fields,
                              const std::string& location, const std::string& version);

// Writes one output file. Parquet uses props / arrow_props (from writer_props and the compat
// mode). ORC uses cfg.compression; types ORC lacks are written as the nearest it has (time of
// day as text, durations as int64, unsigned integers as the next wider signed type, uint64 as
// decimal(20,0)), and with compat hive3 timestamps that carry a time zone are written as plain
// timestamps (UTC wall clock), since Hive 3's ORC reader has no timestamp with local time zone.
void write_output_file(const Config& cfg, const std::shared_ptr<arrow::io::OutputStream>& out,
                       const std::shared_ptr<arrow::Table>& table,
                       const std::shared_ptr<parquet::WriterProperties>& props,
                       const std::shared_ptr<parquet::ArrowWriterProperties>& arrow_props);

// Writer settings: compression and dictionary encoding. With cfg.dictionary_auto, samples
// up to 64k rows of `batch` and turns dictionary encoding off for plan columns where more
// than half the sampled values are distinct. `dict_off` receives the columns turned off.
std::shared_ptr<parquet::WriterProperties> writer_props(const Config& cfg, const Plan& plan,
                                                        const arrow::RecordBatch& batch,
                                                        std::vector<std::string>* dict_off);

}  // namespace fastcmp
