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
  std::string out_format = "parquet";          // parquet | orc
  std::string compression;                     // empty: zstd, or snappy with compat hive3
  // Output compatibility. "hive3": files that Hive 3.x (parquet-mr 1.10) reads: snappy
  // by default (Hadoop builds often lack native zstd), timestamps as INT96 and the
  // footer key writer.time.zone=UTC so Hive shows the stored wall-clock time.
  std::string compat = "none";
  // Parquet dictionary encoding of output columns. With dictionary_auto, the first
  // file written samples its rows and turns dictionary encoding off for columns where
  // more than half the sampled values are distinct; all files then use that choice.
  // dictionary_off / dictionary_on name output columns and override the sample.
  bool dictionary_auto = true;
  std::vector<std::string> dictionary_off, dictionary_on;
  bool overwrite = false;

  // delta / analyze (keyed diff)
  std::string table;                 // name shown in reports
  std::vector<std::string> key;      // primary key columns; empty = identity is every compared column
  std::vector<std::string> exclude;  // names or patterns: not compared, still written (e.g. etl_time, plat_*)
  std::string on_duplicate = "fail"; // fail | separate | multiset (key mode)
  bool delete_values = true;         // key mode: D rows keep the old values (false: key columns only)
  std::string group_by;              // column[:day|:month|:year]: counts per group in the report
  int checkpoint_days_year1 = 7, checkpoint_days_later = 30, retention_years = 10;
  double max_read_full = 4.0;

  // Hive: create_table.sql (always written) and, with beeline_url, running it.
  // hive_partition: partition columns and values (dt=20261231): the tables are created
  // PARTITIONED BY these columns and this run's directories are added as that partition.
  std::vector<std::pair<std::string, std::string>> hive_partition;
  std::string beeline_url;                 // jdbc:hive2://host:10000/db; empty: do not run beeline
  std::string beeline_bin = "beeline";
  std::string beeline_user;                // beeline -n
  std::string beeline_password_file;       // beeline -w (the password never goes on a command line)
};

// "dt=20261231,hour=08" -> {{"dt", "20261231"}, {"hour", "08"}}.
std::vector<std::pair<std::string, std::string>> parse_partition(const std::string& s);

// One table of a multi-table analyze job: its settings and the snapshot pairs to compare.
struct TableJob {
  Config cfg;  // left/right unset; filled from pairs
  std::vector<std::pair<std::string, std::string>> pairs;  // left uri, right uri
};

// `tables:` of a job file, each on top of `base` (which already holds the file's other settings).
std::vector<TableJob> load_tables(const std::string& path, const Config& base);

// Loads a YAML file into cfg (fields present in the file only).
void load_yaml(const std::string& path, Config& cfg);

// "8GB", "512MB", "1024" -> bytes.
int64_t parse_size(const std::string& s);

std::vector<std::string> split_list(const std::string& s);

// Shell-style pattern: * any run of characters, ? one character; anything else literal.
bool glob_match(const std::string& pattern, const std::string& name);

// One character from a setting: "x", "\\t"/"tab", "\\x01", "\\001" or "^A".
char parse_char(const std::string& s, const std::string& what);

}  // namespace fastcmp
