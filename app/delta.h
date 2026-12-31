// `fastcmp delta` and `fastcmp analyze`: keyed diff of two snapshots through
// nkdiff::KeyedDiff. Reads both sides once; writes the change rows (I / U / D) as
// Parquet and/or only collects the statistics for the analysis report.
#pragma once

#include <nlohmann/json.hpp>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "align.h"
#include "config.h"
#include "nkdiff/keyed_diff.h"
#include "nkdiff/report.h"
#include "source.h"
#include "storage.h"

namespace fastcmp {

struct DeltaResult {
  nkdiff::KeyedDiffStats stats;
  std::shared_ptr<nkdiff::KeyedLayout> layout;
  int group_column = -1;
  std::string group_label;
  uint64_t out_files = 0, out_bytes = 0, out_rows = 0;
  uint64_t dup_files = 0, dup_rows = 0;
  bool duplicates_counted = true;  // false: the multiset engine ran, dup_keys / dup_rows unknown
  std::vector<std::string> dictionary_off;
  int partitions = 0, threads = 0;
  double seconds_scan = 0, seconds_finish = 0;
  nlohmann::json to_json() const;
};

// data_dir: where delta/part-NNNNN.parquet go (nullptr: statistics only).
// dup_dir: duplicate-key rows under on_duplicate: separate (nullptr: not written).
DeltaResult run_delta(const Config& cfg, const Plan& plan, const Dataset& left, const Dataset& right,
                      const std::string& spill_dir, const Location* data_dir, const Location* dup_dir);

// Rows of duplicated keys (on_duplicate: separate): the plan's columns, then fc_side.
std::shared_ptr<arrow::Schema> duplicates_schema(const Plan& plan);

// Report input for a finished run.
nkdiff::ReportInput report_input(const Config& cfg, const DeltaResult& r, const Dataset& left, const Dataset& right,
                                 double seconds);

}  // namespace fastcmp
