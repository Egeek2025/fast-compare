// Input datasets: a local directory (or one file) of Parquet, ORC or CSV/DSV files,
// split into parallel work units (Parquet row group, ORC stripe, CSV file).
#pragma once

#include <arrow/api.h>

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "config.h"

namespace fastcmp {

enum class Format { Parquet, Orc, Csv };
const char* format_name(Format f);

struct FileInfo {
  std::string path;
  int64_t size = 0;
  int64_t mtime = 0;  // seconds since epoch
};

struct WorkUnit {
  size_t file = 0;
  int64_t index = -1;  // row group / stripe; -1 = whole file
  int64_t est_bytes = 0;
};

class Dataset {
 public:
  // Lists files under side.uri and reads the schema of the first file.
  static std::unique_ptr<Dataset> Open(const SideConfig& side, const std::string& label);

  Format format() const { return format_; }
  const std::string& label() const { return label_; }
  const std::vector<FileInfo>& files() const { return files_; }
  const std::shared_ptr<arrow::Schema>& schema() const { return schema_; }
  int64_t total_bytes() const;

  // Work units for the parallel scan (reads file footers).
  std::vector<WorkUnit> units() const;

  // Reads one unit, only the named source columns. For CSV, `csv_types` gives the
  // type to parse each column into, and `csv_strings_null` whether NULL markers
  // apply to string columns. Calls fn(batch) for each batch.
  void read(const WorkUnit& unit, const std::vector<std::string>& columns,
            const std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>& csv_types,
            bool csv_strings_null,
            const std::function<void(const std::shared_ptr<arrow::RecordBatch>&)>& fn) const;

 private:
  SideConfig side_;
  std::string label_;
  Format format_ = Format::Parquet;
  std::vector<FileInfo> files_;
  std::shared_ptr<arrow::Schema> schema_;
};

}  // namespace fastcmp
