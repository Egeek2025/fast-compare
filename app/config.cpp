#include "config.h"

#include <yaml-cpp/yaml.h>

#include <cctype>
#include <stdexcept>

namespace fastcmp {

int64_t parse_size(const std::string& s) {
  size_t i = 0;
  while (i < s.size() && (std::isdigit(static_cast<unsigned char>(s[i])) || s[i] == '.')) ++i;
  if (i == 0) throw std::invalid_argument("bad size: " + s);
  double v = std::stod(s.substr(0, i));
  std::string unit = s.substr(i);
  for (auto& c : unit) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  if (unit.empty() || unit == "B") return static_cast<int64_t>(v);
  if (unit == "K" || unit == "KB") return static_cast<int64_t>(v * (1 << 10));
  if (unit == "M" || unit == "MB") return static_cast<int64_t>(v * (1 << 20));
  if (unit == "G" || unit == "GB") return static_cast<int64_t>(v * (1 << 30));
  if (unit == "T" || unit == "TB") return static_cast<int64_t>(v * (int64_t{1} << 40));
  throw std::invalid_argument("bad size unit: " + s);
}

std::vector<std::string> split_list(const std::string& s) {
  std::vector<std::string> out;
  std::string cur;
  for (char c : s) {
    if (c == ',') {
      if (!cur.empty()) out.push_back(cur);
      cur.clear();
    } else if (!std::isspace(static_cast<unsigned char>(c))) {
      cur.push_back(c);
    }
  }
  if (!cur.empty()) out.push_back(cur);
  return out;
}

bool glob_match(const std::string& p, const std::string& s) {
  size_t i = 0, j = 0, star = std::string::npos, mark = 0;
  while (j < s.size()) {
    if (i < p.size() && (p[i] == '?' || p[i] == s[j])) { ++i; ++j; }
    else if (i < p.size() && p[i] == '*') { star = i++; mark = j; }
    else if (star != std::string::npos) { i = star + 1; j = ++mark; }
    else return false;
  }
  while (i < p.size() && p[i] == '*') ++i;
  return i == p.size();
}

char parse_char(const std::string& s, const std::string& what) {
  if (s == "\\t" || s == "tab") return '\t';
  // Escapes for control characters, e.g. Hive's default field delimiter \x01 (\001, ^A).
  if (s.size() >= 3 && s[0] == '\\' && (s[1] == 'x' || s[1] == 'X')) {
    size_t used = 0;
    int v = std::stoi(s.substr(2), &used, 16);
    if (used == s.size() - 2 && v >= 0 && v < 256) return static_cast<char>(v);
  }
  if (s.size() >= 2 && s[0] == '\\' && s[1] >= '0' && s[1] <= '7') {
    size_t used = 0;
    int v = std::stoi(s.substr(1), &used, 8);
    if (used == s.size() - 1 && v >= 0 && v < 256) return static_cast<char>(v);
  }
  if (s == "^A") return '\x01';
  if (s.size() != 1) throw std::invalid_argument(what + " must be one character (or \\t, \\x01, \\001)");
  return s[0];
}

namespace {

char one_char(const YAML::Node& n, const char* what) { return parse_char(n.as<std::string>(), what); }

void load_side(const YAML::Node& n, SideConfig& side) {
  if (!n) return;
  if (n["uri"]) side.uri = n["uri"].as<std::string>();
  if (n["format"]) side.format = n["format"].as<std::string>();
  if (const auto c = n["csv"]) {
    if (c["delimiter"]) side.csv.delimiter = one_char(c["delimiter"], "csv.delimiter");
    if (c["header"]) side.csv.header = c["header"].as<bool>();
    if (c["quote"]) {
      std::string q = c["quote"].as<std::string>();
      if (q.empty()) side.csv.quoting = false;
      else side.csv.quote = q[0];
    }
    if (c["escape"]) side.csv.escape = one_char(c["escape"], "csv.escape");
    if (c["newlines_in_values"]) side.csv.newlines_in_values = c["newlines_in_values"].as<bool>();
    if (c["null_values"]) side.csv.null_values = c["null_values"].as<std::vector<std::string>>();
    if (c["strings_can_be_null"]) side.csv.strings_can_be_null = c["strings_can_be_null"].as<bool>();
  }
}

}  // namespace

namespace {
void load_delta(const YAML::Node& n, Config& cfg) {
  if (!n) return;
  if (n["table"]) cfg.table = n["table"].as<std::string>();
  if (n["name"]) cfg.table = n["name"].as<std::string>();
  if (n["key"]) cfg.key = n["key"].as<std::vector<std::string>>();
  if (n["exclude"]) cfg.exclude = n["exclude"].as<std::vector<std::string>>();
  if (n["ignore"]) cfg.ignore = n["ignore"].as<std::vector<std::string>>();
  if (n["on_duplicate"]) cfg.on_duplicate = n["on_duplicate"].as<std::string>();
  if (n["delete_values"]) cfg.delete_values = n["delete_values"].as<bool>();
  if (n["group_by"]) cfg.group_by = n["group_by"].as<std::string>();
  if (n["checkpoint_days_year1"]) cfg.checkpoint_days_year1 = n["checkpoint_days_year1"].as<int>();
  if (n["checkpoint_days_later"]) cfg.checkpoint_days_later = n["checkpoint_days_later"].as<int>();
  if (n["retention_years"]) cfg.retention_years = n["retention_years"].as<int>();
  if (n["max_read_full"]) cfg.max_read_full = n["max_read_full"].as<double>();
  if (n["format"]) cfg.left.format = cfg.right.format = n["format"].as<std::string>();
}
}  // namespace

std::vector<TableJob> load_tables(const std::string& path, const Config& base) {
  YAML::Node root = YAML::LoadFile(path);
  std::vector<TableJob> jobs;
  if (!root["tables"]) return jobs;
  for (const auto& t : root["tables"]) {
    TableJob j;
    j.cfg = base;
    load_delta(t, j.cfg);
    if (const auto p = t["pairs"])
      for (const auto& x : p) {
        if (!x["left"] || !x["right"]) throw std::invalid_argument("tables[].pairs entries need left and right");
        j.pairs.emplace_back(x["left"].as<std::string>(), x["right"].as<std::string>());
      }
    if (j.pairs.empty()) throw std::invalid_argument("table " + j.cfg.table + " has no pairs");
    jobs.push_back(std::move(j));
  }
  return jobs;
}

void load_yaml(const std::string& path, Config& cfg) {
  YAML::Node root = YAML::LoadFile(path);
  load_delta(root["diff"], cfg);
  load_delta(root["delta"], cfg);
  load_delta(root["analyze"], cfg);
  if (const auto h = root["hive"]) {
    if (h["table"]) cfg.table = h["table"].as<std::string>();
    if (const auto p = h["partition"]) {
      if (p.IsMap()) {
        cfg.hive_partition.clear();
        for (const auto& kv : p) cfg.hive_partition.emplace_back(kv.first.as<std::string>(), kv.second.as<std::string>());
      } else {
        cfg.hive_partition = parse_partition(p.as<std::string>());
      }
    }
    if (h["beeline"]) cfg.beeline_url = h["beeline"].as<std::string>();
    if (h["beeline_bin"]) cfg.beeline_bin = h["beeline_bin"].as<std::string>();
    if (h["user"]) cfg.beeline_user = h["user"].as<std::string>();
    if (h["password_file"]) cfg.beeline_password_file = h["password_file"].as<std::string>();
  }
  if (const auto c = root["columns"]) {
    if (c["key"]) cfg.key = c["key"].as<std::vector<std::string>>();
    if (c["exclude"]) cfg.exclude = c["exclude"].as<std::vector<std::string>>();
  }
  load_side(root["left"], cfg.left);
  load_side(root["right"], cfg.right);
  if (const auto c = root["columns"]) {
    if (c["match_by"]) cfg.match_by = c["match_by"].as<std::string>();
    if (c["case_insensitive"]) cfg.case_insensitive = c["case_insensitive"].as<bool>();
    if (c["rename"]) {
      for (const auto& kv : c["rename"]) {
        std::string key = kv.first.as<std::string>(), val = kv.second.as<std::string>();
        if (key.rfind("left.", 0) == 0) cfg.rename_left[key.substr(5)] = val;
        else if (key.rfind("right.", 0) == 0) cfg.rename_right[key.substr(6)] = val;
        else throw std::invalid_argument("columns.rename keys must start with left. or right.: " + key);
      }
    }
    if (c["ignore"]) cfg.ignore = c["ignore"].as<std::vector<std::string>>();
    if (c["compare"]) cfg.compare = c["compare"].as<std::vector<std::string>>();
  }
  if (const auto c = root["compare"]) {
    if (c["mode"] && c["mode"].as<std::string>() != "multiset")
      throw std::invalid_argument("only compare.mode: multiset is available in this version");
    if (c["columns"]) cfg.compare = c["columns"].as<std::vector<std::string>>();
    if (const auto n = c["normalize"]) {
      if (n["trim_strings"]) cfg.trim_strings = n["trim_strings"].as<bool>();
      if (n["empty_as_null"]) cfg.empty_as_null = n["empty_as_null"].as<bool>();
      if (n["csv_as_strings"]) cfg.csv_as_strings = n["csv_as_strings"].as<bool>();
      if (n["timestamp_tz"]) cfg.naive_timestamp_tz = n["timestamp_tz"].as<std::string>();
    }
  }
  if (const auto e = root["engine"]) {
    if (e["threads"]) cfg.threads = e["threads"].as<int>();
    if (e["memory_limit"]) cfg.memory_limit = parse_size(e["memory_limit"].as<std::string>());
    if (e["spill_dir"]) cfg.spill_dir = e["spill_dir"].as<std::string>();
    if (e["spill_compression"]) cfg.spill_compression = e["spill_compression"].as<std::string>();
    if (e["partitions"]) cfg.partitions = e["partitions"].as<int>();
    if (e["check_disk"]) cfg.check_disk = e["check_disk"].as<bool>();
  }
  if (const auto st = root["storage"]) {
    if (const auto s3 = st["s3"]) {
      if (s3["endpoint"]) cfg.storage.s3_endpoint = s3["endpoint"].as<std::string>();
      if (s3["region"]) cfg.storage.s3_region = s3["region"].as<std::string>();
      for (const char* k : {"access_key", "secret_key", "session_token"})
        if (s3[k])
          throw std::invalid_argument(std::string("storage.s3.") + k +
                                      ": keys are not read from job files; use AWS_ACCESS_KEY_ID / "
                                      "AWS_SECRET_ACCESS_KEY, ~/.aws/credentials or an instance role");
    }
    if (const auto h = st["hdfs"]) {
      if (h["user"]) cfg.storage.hdfs_user = h["user"].as<std::string>();
      if (h["kerberos_ticket_cache"]) cfg.storage.hdfs_kerb_ticket = h["kerberos_ticket_cache"].as<std::string>();
      if (h["conf"])
        for (const auto& kv : h["conf"]) cfg.storage.hdfs_conf[kv.first.as<std::string>()] = kv.second.as<std::string>();
    }
  }
  if (const auto o = root["output"]) {
    if (o["uri"]) cfg.out = o["uri"].as<std::string>();
    if (o["path"]) cfg.out = o["path"].as<std::string>();
    if (o["format"]) cfg.out_format = o["format"].as<std::string>();
    if (o["table"]) cfg.table = o["table"].as<std::string>();  // Hive table name in create_table.sql
    if (o["compression"]) cfg.compression = o["compression"].as<std::string>();
    if (o["compat"]) cfg.compat = o["compat"].as<std::string>();
    if (o["overwrite"]) cfg.overwrite = o["overwrite"].as<bool>();
    if (const auto d = o["dictionary"]) {
      if (d["auto"]) cfg.dictionary_auto = d["auto"].as<bool>();
      if (d["off"]) cfg.dictionary_off = d["off"].as<std::vector<std::string>>();
      if (d["on"]) cfg.dictionary_on = d["on"].as<std::vector<std::string>>();
    }
  }
}

std::vector<std::pair<std::string, std::string>> parse_partition(const std::string& s) {
  std::vector<std::pair<std::string, std::string>> out;
  for (const auto& part : split_list(s)) {
    const auto eq = part.find('=');
    if (eq == std::string::npos || eq == 0)
      throw std::invalid_argument("partition must be column=value[,column=value]: " + s);
    out.emplace_back(part.substr(0, eq), part.substr(eq + 1));
  }
  return out;
}

}  // namespace fastcmp
