// Schema alignment: which columns are compared, the canonical type of each, and
// conversion of an input batch into the core library's columnar view.
#pragma once

#include <arrow/api.h>
#include <nlohmann/json.hpp>

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "config.h"
#include "nkdiff/types.h"
#include "source.h"

namespace fastcmp {

struct ColumnPlan {
  std::string name;                          // name in the output
  std::string src[2];                        // source column name, left / right
  std::shared_ptr<arrow::DataType> type[2];  // source type, left / right
  std::shared_ptr<arrow::DataType> canon;    // both sides are cast to this
  // Type written to the output: the source type when both sides have the same one (a CSV
  // side counts as the other side's type), else canon.
  std::shared_ptr<arrow::DataType> out;
  std::shared_ptr<arrow::DataType> phys;     // physical type hashed: int64/int32/float64/bool/utf8
  nkdiff::Type nk = nkdiff::Type::String;
  std::string rule;                          // how the type was chosen, for the plan output
};

struct Plan {
  std::vector<ColumnPlan> cols;
  std::vector<std::string> skipped;  // "side.column: reason"
  bool csv_strings = false;          // both sides CSV compared as text
  bool csv_strings_null[2] = {false, false};
  // For a CSV side read with strings_can_be_null: false: the non-empty null values
  // ("\N") that still mean NULL in string columns.
  std::vector<std::string> csv_string_null_tokens[2];
  nkdiff::Schema nk_schema;
  // The result table: the compared columns (out types), then marker_fields().
  std::shared_ptr<arrow::Schema> out_schema;

  nlohmann::json to_json() const;
  // Source columns to read on one side, in plan order.
  std::vector<std::string> source_columns(int side) const;
  // For a CSV side: column name -> type to parse into.
  std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> csv_types(int side) const;
};

Plan build_plan(const Config& cfg, const Dataset& left, const Dataset& right);

// The columns fastcmp adds after the source columns of every result row:
//   fc_op      I (only in the right / new side), D (only in the left / old side), U (key mode:
//              same key, other values; the row holds the right side's values)
//   fc_side    left | right: the side whose values the row holds (D: left, I and U: right)
//   fc_count   copies of this row (above 1 only without a key, for rows that repeat)
//   fc_changed U rows: the changed columns, comma separated; NULL otherwise
arrow::FieldVector marker_fields();

// Holds the converted arrays of one batch alive while the core library reads them.
struct ConvertedBatch {
  nkdiff::Batch view;
  std::vector<std::shared_ptr<arrow::Array>> arrays;
  std::vector<std::vector<uint8_t>> valid_bytes, bool_bytes;
  std::vector<std::vector<int64_t>> offsets;
};

// Casts and normalizes `batch` (columns in plan order) for `side` and fills `out`.
void convert_batch(const Plan& plan, const Config& cfg, int side, const arrow::RecordBatch& batch,
                   ConvertedBatch& out);

// Turns physical arrays (as decoded from the row encoding) back into canonical types.
std::shared_ptr<arrow::Array> to_canonical(const ColumnPlan& col, const std::shared_ptr<arrow::Array>& phys);

// Canonical array -> the column's output type (col.out).
std::shared_ptr<arrow::Array> to_output(const ColumnPlan& col, const std::shared_ptr<arrow::Array>& canon);

}  // namespace fastcmp
