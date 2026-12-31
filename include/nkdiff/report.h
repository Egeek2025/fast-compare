// Analysis report of one keyed diff (keyed_diff.h): how much of a table changes
// between two snapshots, which columns change, whether the key is unique, and what
// storing the table as checkpoints plus daily changes would cost.
//
// Output: JSON (for programs and for summarizing many tables) and a Markdown text
// for people (in Chinese). No dependencies beyond the standard library.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "nkdiff/keyed_diff.h"

namespace nkdiff {

struct ReportInput {
  std::string table;               // name shown in the report
  std::string left_label, right_label;  // e.g. the two partition dates or paths
  const KeyedLayout* layout = nullptr;
  int group_column = -1;           // input column index or -1
  std::string group_label;         // e.g. "create_time (month)"
  // Stored size of one full snapshot (bytes on disk, compressed), per side; 0 = unknown.
  uint64_t left_bytes = 0, right_bytes = 0;
  // Storage model: days a checkpoint is reused in year 1 and in later years, and
  // the most full-snapshot equivalents one day's read may touch for the suggestion.
  int checkpoint_days_year1 = 7;
  int checkpoint_days_later = 30;
  double max_read_full = 4.0;
  int retention_years = 10;
  // Columns compared after leaving out these (shown in the report).
  std::vector<std::string> excluded;
  std::vector<std::string> dropped;
  double seconds = 0;
  // false: duplicate counts in the stats are unknown (not counted by the engine that ran).
  bool duplicates_counted = true;
};

// Derived numbers, also put in the JSON.
struct ReportFigures {
  uint64_t base_rows = 0;     // rows of the right (new) snapshot
  double change_rate = 0;     // rows written to a daily change partition / base_rows
  double insert_rate = 0, update_rate = 0, delete_rate = 0;
  double avg_changed_columns = 0;  // per updated row
  double full_bytes = 0;      // F
  double delta_bytes = 0;     // estimated bytes of one day's change partition
  double current_10y_full = 0, plan_10y_full = 0, saving = 0;  // in units of F, saving as a fraction
  int suggested_checkpoint_days = 1;
};

ReportFigures report_figures(const ReportInput& in, const KeyedDiffStats& st);
std::string report_json(const ReportInput& in, const KeyedDiffStats& st);
std::string report_markdown(const ReportInput& in, const KeyedDiffStats& st);

}  // namespace nkdiff
