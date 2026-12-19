// Runs one comparison: reads both sides once, converts each batch to the core
// library's column view and feeds nkdiff::SpillDiff, which partitions, spills and
// cancels; each partition's differing rows are written here as Parquet.
#pragma once

#include <nlohmann/json.hpp>

#include <cstdint>
#include <string>
#include <vector>

#include "align.h"
#include "config.h"
#include "source.h"
#include "storage.h"

namespace fastcmp {

struct RunResult {
  uint64_t rows[2] = {0, 0};
  uint64_t diff_rows[2] = {0, 0};      // sum of extra copies per side
  uint64_t diff_distinct[2] = {0, 0};  // distinct differing rows per side
  uint64_t hash_collisions = 0;
  uint64_t spill_bytes = 0;      // on disk
  uint64_t spill_raw_bytes = 0;  // before compression
  uint64_t out_files = 0;
  uint64_t out_bytes = 0;
  std::vector<std::string> dictionary_off;  // output columns written without dictionary encoding
  int partitions = 0;
  int threads = 0;
  double seconds_scan = 0, seconds_cancel_write = 0;
  nlohmann::json to_json() const;
};

// Runs the diff. Spill files go to the local `spill_dir`; diff files to `data_dir`
// (part-NNNNN.parquet), which may be on S3 or HDFS.
RunResult run_diff(const Config& cfg, const Plan& plan, const Dataset& left, const Dataset& right,
                   const std::string& spill_dir, const Location& data_dir);

// Partition count the engine will use for these inputs.
int choose_partitions(const Config& cfg, const Dataset& left, const Dataset& right, int threads);

// Rough upper bound of the spill size in bytes.
int64_t estimate_spill_bytes(const Dataset& left, const Dataset& right);

}  // namespace fastcmp
