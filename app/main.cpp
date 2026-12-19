// fastcmp: compare two directories of Parquet / ORC / CSV files as multisets of
// rows (no primary key) and write the rows each side has in excess as Parquet.
//
// Exit codes: 0 = no difference, 1 = differences found, 2 = error.
#include <CLI/CLI.hpp>
#include <arrow/compute/initialize.h>
#include <nlohmann/json.hpp>
#include <sys/statvfs.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>

#include "align.h"
#include "config.h"
#include "engine.h"
#include "source.h"

namespace fs = std::filesystem;
using fastcmp::Config;

static const char* kVersion = "0.1.0";

namespace {

std::string run_id() {
  auto t = std::chrono::system_clock::now().time_since_epoch();
  std::mt19937_64 rng(static_cast<uint64_t>(t.count()) ^ static_cast<uint64_t>(getpid()));
  char buf[32];
  std::snprintf(buf, sizeof buf, "%llx", static_cast<unsigned long long>(rng() & 0xffffffffffULL));
  return buf;
}

std::string iso_now() {
  auto t = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  char buf[32];
  std::strftime(buf, sizeof buf, "%Y-%m-%dT%H:%M:%SZ", std::gmtime(&t));
  return buf;
}

int64_t free_bytes(const fs::path& p) {
  struct statvfs s{};
  fs::path q = p;
  while (!q.empty() && !fs::exists(q)) q = q.parent_path();
  if (q.empty()) q = ".";
  if (statvfs(q.c_str(), &s) != 0) return -1;
  return static_cast<int64_t>(s.f_bavail) * static_cast<int64_t>(s.f_frsize);
}

nlohmann::json files_json(const fastcmp::Dataset& d) {
  nlohmann::json j = nlohmann::json::array();
  for (const auto& f : d.files()) j.push_back({{"path", f.path}, {"bytes", f.size}, {"mtime", f.mtime}});
  return j;
}

void write_json(const fs::path& p, const nlohmann::json& j) {
  std::ofstream o(p);
  o << j.dump(2) << "\n";
  if (!o) throw std::runtime_error("cannot write " + p.string());
}

struct Cli {
  std::string config;
  std::string left, left_format, right, right_format, out;
  std::string compare, ignore, rename, memory, spill, compression, spill_compression, dict_off, dict_on;
  bool no_auto_dict = false;
  std::string left_delim, right_delim;
  int threads = -1, partitions = -1;
  bool overwrite = false, case_insensitive = false, by_position = false, trim = false, empty_null = false;
  bool no_csv_text = false, no_disk_check = false;
};

void add_common(CLI::App* c, Cli& o) {
  c->add_option("-c,--config", o.config, "YAML job file");
  c->add_option("--left", o.left, "left directory or file");
  c->add_option("--left-format", o.left_format, "parquet | orc | csv (default: from file names)");
  c->add_option("--left-delimiter", o.left_delim, "CSV/DSV delimiter of the left side");
  c->add_option("--right", o.right, "right directory or file");
  c->add_option("--right-format", o.right_format, "parquet | orc | csv");
  c->add_option("--right-delimiter", o.right_delim, "CSV/DSV delimiter of the right side");
  c->add_option("--compare", o.compare, "columns to compare, comma separated (default: all)");
  c->add_option("--ignore", o.ignore, "columns to leave out, comma separated");
  c->add_option("--rename", o.rename, "side.source=name, comma separated, e.g. right.ORDER_ID=order_id");
  c->add_flag("--case-insensitive", o.case_insensitive, "match column names ignoring case");
  c->add_flag("--by-position", o.by_position, "match columns by position instead of name");
  c->add_flag("--trim-strings", o.trim, "trim spaces around strings before comparing");
  c->add_flag("--empty-as-null", o.empty_null, "treat empty strings as NULL");
  c->add_flag("--csv-typed", o.no_csv_text, "when both sides are CSV, still parse types (default: compare text)");
}

void apply(const Cli& o, Config& cfg) {
  if (!o.config.empty()) fastcmp::load_yaml(o.config, cfg);
  if (!o.left.empty()) cfg.left.uri = o.left;
  if (!o.left_format.empty()) cfg.left.format = o.left_format;
  if (!o.right.empty()) cfg.right.uri = o.right;
  if (!o.right_format.empty()) cfg.right.format = o.right_format;
  auto delim = [](const std::string& s) { return fastcmp::parse_char(s, "delimiter"); };
  if (!o.left_delim.empty()) cfg.left.csv.delimiter = delim(o.left_delim);
  if (!o.right_delim.empty()) cfg.right.csv.delimiter = delim(o.right_delim);
  if (!o.compare.empty()) cfg.compare = fastcmp::split_list(o.compare);
  if (!o.ignore.empty()) {
    auto v = fastcmp::split_list(o.ignore);
    cfg.ignore.insert(cfg.ignore.end(), v.begin(), v.end());
  }
  for (const auto& r : fastcmp::split_list(o.rename)) {
    auto eq = r.find('=');
    if (eq == std::string::npos) throw std::invalid_argument("--rename needs side.source=name: " + r);
    std::string k = r.substr(0, eq), v = r.substr(eq + 1);
    if (k.rfind("left.", 0) == 0) cfg.rename_left[k.substr(5)] = v;
    else if (k.rfind("right.", 0) == 0) cfg.rename_right[k.substr(6)] = v;
    else throw std::invalid_argument("--rename keys start with left. or right.: " + r);
  }
  if (o.case_insensitive) cfg.case_insensitive = true;
  if (o.by_position) cfg.match_by = "position";
  if (o.trim) cfg.trim_strings = true;
  if (o.empty_null) cfg.empty_as_null = true;
  if (o.no_csv_text) cfg.csv_as_strings = false;
  if (!o.out.empty()) cfg.out = o.out;
  if (o.threads >= 0) cfg.threads = o.threads;
  if (o.partitions >= 0) cfg.partitions = o.partitions;
  if (!o.memory.empty()) cfg.memory_limit = fastcmp::parse_size(o.memory);
  if (!o.spill.empty()) cfg.spill_dir = o.spill;
  if (!o.compression.empty()) cfg.compression = o.compression;
  if (!o.spill_compression.empty()) cfg.spill_compression = o.spill_compression;
  if (!o.dict_off.empty()) cfg.dictionary_off = fastcmp::split_list(o.dict_off);
  if (!o.dict_on.empty()) cfg.dictionary_on = fastcmp::split_list(o.dict_on);
  if (o.no_auto_dict) cfg.dictionary_auto = false;
  if (cfg.spill_compression != "none" && cfg.spill_compression != "lz4")
    throw std::invalid_argument("spill compression must be none or lz4");
  if (o.overwrite) cfg.overwrite = true;
  if (o.no_disk_check) cfg.check_disk = false;
  if (!cfg.csv_as_strings && cfg.left.format == "csv" && cfg.right.format == "csv")
    throw std::invalid_argument("typed comparison of two CSV sides needs a schema, not supported yet");
}

int cmd_schema(const Config& cfg) {
  auto left = fastcmp::Dataset::Open(cfg.left, "left");
  auto right = fastcmp::Dataset::Open(cfg.right, "right");
  auto plan = fastcmp::build_plan(cfg, *left, *right);
  nlohmann::json j = plan.to_json();
  j["left"] = {{"format", fastcmp::format_name(left->format())}, {"files", left->files().size()}};
  j["right"] = {{"format", fastcmp::format_name(right->format())}, {"files", right->files().size()}};
  std::cout << j.dump(2) << std::endl;
  return 0;
}

int cmd_diff(const Config& cfg) {
  if (cfg.out.empty()) throw std::invalid_argument("--out is required");
  const auto started = iso_now();
  const auto t0 = std::chrono::steady_clock::now();
  auto left = fastcmp::Dataset::Open(cfg.left, "left");
  auto right = fastcmp::Dataset::Open(cfg.right, "right");
  auto plan = fastcmp::build_plan(cfg, *left, *right);

  fs::path out = fs::absolute(cfg.out).lexically_normal();
  if (fs::exists(out) && !fs::is_empty(out) && !cfg.overwrite)
    throw std::invalid_argument("output " + out.string() + " exists and is not empty (use --overwrite)");
  const std::string id = run_id();
  fs::path tmp = out.parent_path() / (out.filename().string() + ".tmp-" + id);
  fs::path spill = cfg.spill_dir.empty() ? tmp / "_spill" : fs::path(cfg.spill_dir) / ("fastcmp-" + id);
  fs::create_directories(tmp / "diff");
  fs::create_directories(spill);

  try {
    // LZ4 spill files are about half the size (measured ratio 2.0 on mixed columns).
    const int64_t need = fastcmp::estimate_spill_bytes(*left, *right) / (cfg.spill_compression == "lz4" ? 2 : 1);
    const int64_t avail = free_bytes(spill);
    if (cfg.check_disk && avail >= 0) {
      if (avail < need / 2)
        throw std::runtime_error("not enough disk for spill files in " + spill.string() + ": about " +
                                 std::to_string(need >> 20) + " MB may be needed, " + std::to_string(avail >> 20) +
                                 " MB free (set engine.spill_dir, or --no-disk-check)");
      if (avail < need)
        std::cerr << "warning: spill may need up to " << (need >> 20) << " MB, " << (avail >> 20) << " MB free\n";
    }

    auto res = fastcmp::run_diff(cfg, plan, *left, *right, spill.string(), (tmp / "diff").string());
    fs::remove_all(spill);
    const bool differ = res.diff_rows[0] + res.diff_rows[1] > 0;
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

    nlohmann::json summary = res.to_json();
    summary["version"] = kVersion;
    summary["run_id"] = id;
    summary["started_at"] = started;
    summary["finished_at"] = iso_now();
    summary["seconds_total"] = secs;
    summary["identical"] = !differ;
    summary["exit_code"] = differ ? 1 : 0;
    summary["left"] = {{"uri", cfg.left.uri}, {"format", fastcmp::format_name(left->format())}, {"files", files_json(*left)}};
    summary["right"] = {{"uri", cfg.right.uri}, {"format", fastcmp::format_name(right->format())}, {"files", files_json(*right)}};
    summary["options"] = {{"compare", cfg.compare}, {"ignore", cfg.ignore}, {"case_insensitive", cfg.case_insensitive},
                          {"match_by", cfg.match_by}, {"trim_strings", cfg.trim_strings},
                          {"empty_as_null", cfg.empty_as_null}, {"compression", cfg.compression}, {"spill_compression", cfg.spill_compression}, {"dictionary_auto", cfg.dictionary_auto},
                          {"memory_limit", cfg.memory_limit}};
    summary["columns_skipped"] = plan.skipped;
    write_json(tmp / "summary.json", summary);
    write_json(tmp / "schema.json", plan.to_json());
    std::ofstream(tmp / "_SUCCESS").close();

    fs::path old;
    if (fs::exists(out)) {
      old = out.parent_path() / (out.filename().string() + ".old-" + id);
      fs::rename(out, old);
    }
    fs::rename(tmp, out);
    if (!old.empty()) fs::remove_all(old);

    std::cout << (differ ? "different" : "identical") << ": left " << res.rows[0] << " rows, right " << res.rows[1]
              << " rows; left has " << res.diff_rows[0] << " extra rows (" << res.diff_distinct[0]
              << " distinct), right has " << res.diff_rows[1] << " extra rows (" << res.diff_distinct[1]
              << " distinct)\n"
              << "output: " << out.string() << "  (" << secs << " s)\n";
    return differ ? 1 : 0;
  } catch (...) {
    std::error_code ec;
    fs::remove_all(tmp, ec);
    if (!cfg.spill_dir.empty()) fs::remove_all(spill, ec);
    throw;
  }
}

}  // namespace

int main(int argc, char** argv) {
  CLI::App app{"fastcmp: multiset diff of two Parquet / ORC / CSV directories without a primary key"};
  app.require_subcommand(1);
  Cli o;
  auto* diff = app.add_subcommand("diff", "compare two datasets and write the differing rows as Parquet");
  add_common(diff, o);
  diff->add_option("-o,--out", o.out, "output directory");
  diff->add_option("-t,--threads", o.threads, "worker threads (default: all cores)");
  diff->add_option("--memory", o.memory, "memory budget, e.g. 8GB (sets the partition count)");
  diff->add_option("--partitions", o.partitions, "spill partitions, a power of two (default: automatic)");
  diff->add_option("--spill-dir", o.spill, "directory for temporary spill files (default: next to the output)");
  diff->add_option("--compression", o.compression, "zstd | snappy | gzip | lz4 | none (default zstd)");
  diff->add_option("--dictionary-off", o.dict_off, "output columns written without dictionary encoding, comma separated");
  diff->add_option("--dictionary-on", o.dict_on, "output columns that always keep dictionary encoding, comma separated");
  diff->add_flag("--no-auto-dictionary", o.no_auto_dict,
                 "do not sample the output to turn dictionary encoding off for high-cardinality columns");
  diff->add_option("--spill-compression", o.spill_compression,
                   "none | lz4 (default none): lz4 halves spill files, costs ~2 core-seconds per GB spilled");
  diff->add_flag("--overwrite", o.overwrite, "replace an existing output directory");
  diff->add_flag("--no-disk-check", o.no_disk_check, "skip the free-space check for spill files");
  auto* schema = app.add_subcommand("schema", "show how the two sides' columns are matched and compared");
  add_common(schema, o);
  app.add_subcommand("version", "print the version");

  try {
    app.parse(argc, argv);
  } catch (const CLI::ParseError& e) {
    int rc = app.exit(e);
    return rc == 0 ? 0 : 2;
  }
  try {
    if (app.got_subcommand("version")) {
      std::cout << "fastcmp " << kVersion << std::endl;
      return 0;
    }
    auto st = arrow::compute::Initialize();
    if (!st.ok()) throw std::runtime_error("arrow compute: " + st.ToString());
    Config cfg;
    apply(o, cfg);
    if (app.got_subcommand("schema")) return cmd_schema(cfg);
    return cmd_diff(cfg);
  } catch (const std::exception& e) {
    std::cerr << "fastcmp: error: " << e.what() << std::endl;
    return 2;
  }
}
