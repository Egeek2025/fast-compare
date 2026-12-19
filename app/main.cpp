// fastcmp: compare two directories of Parquet / ORC / CSV files as multisets of
// rows (no primary key) and write the rows each side has in excess as Parquet.
// Inputs and output can be local paths, s3:// or hdfs:// locations.
//
// Exit codes: 0 = no difference, 1 = differences found, 2 = error.
#include <CLI/CLI.hpp>
#include <arrow/compute/initialize.h>
#include <arrow/filesystem/api.h>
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
#include "storage.h"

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
  for (const auto& f : d.files())
    j.push_back({{"path", d.location().uri(f.path)}, {"bytes", f.size}, {"mtime", f.mtime}});
  return j;
}

template <typename T>
T ok(arrow::Result<T> r, const std::string& what) {
  if (!r.ok()) throw std::runtime_error(what + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}
void ok(const arrow::Status& s, const std::string& what) {
  if (!s.ok()) throw std::runtime_error(what + ": " + s.ToString());
}

void write_text(const fastcmp::Location& loc, const std::string& path, const std::string& text) {
  auto o = ok(loc.fs->OpenOutputStream(path), "create " + loc.uri(path));
  ok(o->Write(text.data(), static_cast<int64_t>(text.size())), "write " + loc.uri(path));
  ok(o->Close(), "close " + loc.uri(path));
}

void write_json(const fastcmp::Location& loc, const std::string& path, const nlohmann::json& j) {
  write_text(loc, path, j.dump(2) + "\n");
}

// Type of `path`, and whether a directory has anything in it.
arrow::fs::FileType kind(const fastcmp::Location& loc, const std::string& path, bool* non_empty) {
  auto info = ok(loc.fs->GetFileInfo(path), "check " + loc.uri(path));
  *non_empty = false;
  if (info.type() == arrow::fs::FileType::Directory) {
    arrow::fs::FileSelector sel;
    sel.base_dir = path;
    *non_empty = !ok(loc.fs->GetFileInfo(sel), "list " + loc.uri(path)).empty();
  }
  return info.type();
}

struct Cli {
  std::string config;
  std::string left, left_format, right, right_format, out;
  std::string compare, ignore, rename, memory, spill, compression, spill_compression, dict_off, dict_on;
  bool no_auto_dict = false;
  std::string left_delim, right_delim;
  std::string s3_endpoint, s3_region, hdfs_user;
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
  c->add_option("--s3-endpoint", o.s3_endpoint, "S3-compatible endpoint, e.g. http://minio:9000 (default: AWS, or AWS_ENDPOINT_URL)");
  c->add_option("--s3-region", o.s3_region, "S3 region (default: AWS_REGION or the bucket's region)");
  c->add_option("--hdfs-user", o.hdfs_user, "HDFS user name when Kerberos is off");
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
  if (!o.s3_endpoint.empty()) cfg.storage.s3_endpoint = o.s3_endpoint;
  if (!o.s3_region.empty()) cfg.storage.s3_region = o.s3_region;
  if (!o.hdfs_user.empty()) cfg.storage.hdfs_user = o.hdfs_user;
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
  auto left = fastcmp::Dataset::Open(cfg.left, cfg.storage, "left");
  auto right = fastcmp::Dataset::Open(cfg.right, cfg.storage, "right");
  auto plan = fastcmp::build_plan(cfg, *left, *right);
  nlohmann::json j = plan.to_json();
  j["left"] = {{"format", fastcmp::format_name(left->format())}, {"files", left->files().size()}};
  j["right"] = {{"format", fastcmp::format_name(right->format())}, {"files", right->files().size()}};
  std::cout << j.dump(2) << std::endl;
  return 0;
}

// How the output is committed. Local disk and HDFS: everything is written to a
// sibling directory <out>.tmp-<id> that is renamed into place at the end, so the
// output directory either holds a complete result or is untouched. S3 has no
// rename: files are written straight under <out>/ and _SUCCESS goes last; with
// --overwrite the old _SUCCESS and then the old files are deleted first. Either
// way a failed run leaves nothing of its own behind.
int cmd_diff(const Config& cfg) {
  if (cfg.out.empty()) throw std::invalid_argument("--out is required");
  const auto started = iso_now();
  const auto t0 = std::chrono::steady_clock::now();
  auto left = fastcmp::Dataset::Open(cfg.left, cfg.storage, "left");
  auto right = fastcmp::Dataset::Open(cfg.right, cfg.storage, "right");
  auto plan = fastcmp::build_plan(cfg, *left, *right);

  const fastcmp::Location out = fastcmp::resolve(cfg.out, cfg.storage);
  bool out_non_empty = false;
  const auto out_kind = kind(out, out.path, &out_non_empty);
  if (out_kind == arrow::fs::FileType::File) throw std::invalid_argument("output " + out.uri() + " is a file");
  const bool out_exists = out_kind == arrow::fs::FileType::Directory;
  if (out_non_empty && !cfg.overwrite)
    throw std::invalid_argument("output " + out.uri() + " exists and is not empty (use --overwrite)");
  const std::string id = run_id();
  const bool staged = out.atomic_rename();
  const std::string stage = staged ? out.path + ".tmp-" + id : out.path;

  // Spill files are always local: next to a local output, else in the system temp directory.
  fs::path spill;
  if (!cfg.spill_dir.empty()) spill = fs::path(cfg.spill_dir) / ("fastcmp-" + id);
  else if (out.local()) spill = fs::path(stage) / "_spill";
  else spill = fs::temp_directory_path() / ("fastcmp-" + id);

  bool wrote = false;  // something of ours exists at `stage`
  try {
    if (!staged && out_non_empty) {
      bool marker = false;
      if (kind(out, out.path + "/_SUCCESS", &marker) == arrow::fs::FileType::File)
        ok(out.fs->DeleteFile(out.path + "/_SUCCESS"), "delete old " + out.uri() + "/_SUCCESS");
      ok(out.fs->DeleteDirContents(out.path), "delete old " + out.uri());
    }
    wrote = true;
    ok(out.fs->CreateDir(stage + "/diff"), "create " + out.uri(stage));
    fs::create_directories(spill);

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

    auto res = fastcmp::run_diff(cfg, plan, *left, *right, spill.string(), out.at(stage + "/diff"));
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
    summary["output"]["uri"] = out.uri();
    summary["options"] = {{"compare", cfg.compare}, {"ignore", cfg.ignore}, {"case_insensitive", cfg.case_insensitive},
                          {"match_by", cfg.match_by}, {"trim_strings", cfg.trim_strings},
                          {"empty_as_null", cfg.empty_as_null}, {"compression", cfg.compression}, {"spill_compression", cfg.spill_compression}, {"dictionary_auto", cfg.dictionary_auto},
                          {"memory_limit", cfg.memory_limit}};
    summary["columns_skipped"] = plan.skipped;
    write_json(out, stage + "/summary.json", summary);
    write_json(out, stage + "/schema.json", plan.to_json());
    write_text(out, stage + "/_SUCCESS", "");

    if (staged) {
      std::string old;
      if (out_exists) {
        old = out.path + ".old-" + id;
        ok(out.fs->Move(out.path, old), "move old " + out.uri() + " aside");
      }
      ok(out.fs->Move(stage, out.path), "rename " + out.uri(stage) + " to " + out.uri());
      if (!old.empty()) ok(out.fs->DeleteDir(old), "delete " + out.uri(old));
    }

    std::cout << (differ ? "different" : "identical") << ": left " << res.rows[0] << " rows, right " << res.rows[1]
              << " rows; left has " << res.diff_rows[0] << " extra rows (" << res.diff_distinct[0]
              << " distinct), right has " << res.diff_rows[1] << " extra rows (" << res.diff_distinct[1]
              << " distinct)\n"
              << "output: " << out.uri() << "  (" << secs << " s)\n";
    return differ ? 1 : 0;
  } catch (...) {
    std::error_code ec;
    fs::remove_all(spill, ec);
    if (wrote) (void)out.fs->DeleteDir(stage);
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
    const int rc = app.got_subcommand("schema") ? cmd_schema(cfg) : cmd_diff(cfg);
    fastcmp::finalize_storage();
    return rc;
  } catch (const std::exception& e) {
    std::cerr << "fastcmp: error: " << e.what() << std::endl;
    fastcmp::finalize_storage();
    return 2;
  }
}
