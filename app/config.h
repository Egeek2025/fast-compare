// fastcmp configuration: YAML file plus command-line overrides.
#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "storage.h"

namespace fastcmp {

struct CsvOptions {
  char delimiter = ',';
  bool header = true;
  char quote = '"';
  bool quoting = true;
  std::optional<char> escape;
  bool newlines_in_values = false;
  std::vector<std::string> null_values{"", "\\N"};
  // NULL markers also apply to string columns. Unset = automatic: off when both
  // sides are CSV (strings compared as written), on when the other side is typed.
  std::optional<bool> strings_can_be_null;
};

struct SideConfig {
  std::string uri;
  std::string format;  // parquet | orc | csv; empty = from file extensions
  CsvOptions csv;
};

struct Config {
  SideConfig left, right;
  StorageConfig storage;  // S3 / HDFS settings shared by inputs and output

  // column matching
  std::string match_by = "name";  // name | position
  bool case_insensitive = false;
  std::map<std::string, std::string> rename_left, rename_right;  // source name -> name
  std::vector<std::string> ignore;   // names after rename
  std::vector<std::string> compare;  // empty = every column not ignored

  // normalization
  bool trim_strings = false;
  bool empty_as_null = false;
  bool csv_as_strings = true;  // both sides CSV: compare text as written
  std::string naive_timestamp_tz = "UTC";

  // engine
  int threads = 0;                             // 0 = all cores
  int64_t memory_limit = int64_t{4} << 30;     // bytes
  std::string spill_dir;                       // empty = <out>.spill-<run id>
  std::string spill_compression = "none";      // none | lz4
  int partitions = 0;                          // 0 = automatic, else power of two
  bool check_disk = true;

  // output
  std::string out;
  std::string compression = "zstd";
  // Parquet dictionary encoding of output columns. With dictionary_auto, the first
  // file written samples its rows and turns dictionary encoding off for columns where
  // more than half the sampled values are distinct; all files then use that choice.
  // dictionary_off / dictionary_on name output columns and override the sample.
  bool dictionary_auto = true;
  std::vector<std::string> dictionary_off, dictionary_on;
  bool overwrite = false;
};

// Loads a YAML file into cfg (fields present in the file only).
void load_yaml(const std::string& path, Config& cfg);

// "8GB", "512MB", "1024" -> bytes.
int64_t parse_size(const std::string& s);

std::vector<std::string> split_list(const std::string& s);

// One character from a setting: "x", "\\t"/"tab", "\\x01", "\\001" or "^A".
char parse_char(const std::string& s, const std::string& what);

}  // namespace fastcmp
