// fastcmp: compare two directories of Parquet / ORC / CSV files as multisets of
// rows (no primary key) and write the rows each side has in excess as Parquet.
// Inputs and output can be local paths, s3:// or hdfs:// locations.
//
// Exit codes: 0 = no difference, 1 = differences found, 2 = error.
#include <CLI/CLI.hpp>
#include <arrow/util/config.h>
#if ARROW_VERSION_MAJOR >= 21
#include <arrow/compute/initialize.h>  // Arrow 21+: compute kernels live in libarrow_compute
#endif
#include <arrow/filesystem/api.h>
#include <nlohmann/json.hpp>
#include <parquet/properties.h>
#include <spawn.h>
#include <sys/statvfs.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstring>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <functional>
#include <random>
#include <sstream>

#include "align.h"
#include "config.h"
#include "delta.h"
#include "engine.h"
#include "outcol.h"
#include "nkdiff/report.h"
#include "source.h"
#include "storage.h"

namespace fs = std::filesystem;
extern char** environ;
using fastcmp::Config;

#ifndef FASTCMP_VERSION
#define FASTCMP_VERSION "0.3.1"
#endif
static const char* kVersion = FASTCMP_VERSION;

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
  std::string compare, ignore, rename, memory, spill, compression, spill_compression, dict_off, dict_on, compat, out_format;
  bool no_auto_dict = false;
  std::string left_delim, right_delim;
  std::string s3_endpoint, s3_region, hdfs_user;
  int threads = -1, partitions = -1;
  bool overwrite = false, case_insensitive = false, by_position = false, trim = false, empty_null = false;
  bool no_csv_text = false, no_disk_check = false;
  // delta / analyze
  std::string key, exclude, on_duplicate, group_by, table;
  bool delete_values = false, key_only_deletes = false;
  // hive
  std::string hive_partition, beeline, beeline_bin, beeline_user, beeline_password_file;
  int ckpt1 = -1, ckpt2 = -1, years = -1;
  double max_read = -1;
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
  if (!o.compat.empty()) cfg.compat = o.compat;
  if (!o.out_format.empty()) cfg.out_format = o.out_format;
  if (cfg.compat != "none" && cfg.compat != "hive3") throw std::invalid_argument("compat must be none or hive3");
  if (cfg.compression.empty()) cfg.compression = cfg.compat == "hive3" ? "snappy" : "zstd";
  if (cfg.compat == "hive3" && cfg.compression != "snappy" && cfg.compression != "gzip" && cfg.compression != "zlib" &&
      cfg.compression != "none")
    std::cerr << "warning: Hive 3 often cannot read " << cfg.compression
              << " (Hadoop usually has no native zstd, Hive 3 ORC has no zstd); snappy, gzip or none are safe\n";
  if (!o.spill_compression.empty()) cfg.spill_compression = o.spill_compression;
  if (!o.dict_off.empty()) cfg.dictionary_off = fastcmp::split_list(o.dict_off);
  if (!o.dict_on.empty()) cfg.dictionary_on = fastcmp::split_list(o.dict_on);
  if (o.no_auto_dict) cfg.dictionary_auto = false;
  if (cfg.spill_compression != "none" && cfg.spill_compression != "lz4")
    throw std::invalid_argument("spill compression must be none or lz4");
  if (o.overwrite) cfg.overwrite = true;
  if (o.no_disk_check) cfg.check_disk = false;
  if (!o.key.empty()) cfg.key = fastcmp::split_list(o.key);
  if (!o.exclude.empty()) {
    auto v = fastcmp::split_list(o.exclude);
    cfg.exclude.insert(cfg.exclude.end(), v.begin(), v.end());
  }
  if (!o.on_duplicate.empty()) cfg.on_duplicate = o.on_duplicate;
  if (!o.group_by.empty()) cfg.group_by = o.group_by;
  if (!o.table.empty()) cfg.table = o.table;
  if (o.delete_values) cfg.delete_values = true;
  if (o.key_only_deletes) cfg.delete_values = false;
  if (!o.hive_partition.empty()) cfg.hive_partition = fastcmp::parse_partition(o.hive_partition);
  if (!o.beeline.empty()) cfg.beeline_url = o.beeline;
  if (!o.beeline_bin.empty()) cfg.beeline_bin = o.beeline_bin;
  if (!o.beeline_user.empty()) cfg.beeline_user = o.beeline_user;
  if (!o.beeline_password_file.empty()) cfg.beeline_password_file = o.beeline_password_file;
  if (o.ckpt1 > 0) cfg.checkpoint_days_year1 = o.ckpt1;
  if (o.ckpt2 > 0) cfg.checkpoint_days_later = o.ckpt2;
  if (o.years > 0) cfg.retention_years = o.years;
  if (o.max_read > 0) cfg.max_read_full = o.max_read;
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
// body(out, stage, spill, id) writes everything under `stage`.
using OutputBody = std::function<void(const fastcmp::Location&, const std::string&, const fs::path&, const std::string&)>;
void with_output(const Config& cfg, const OutputBody& body) {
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
  fs::path spill;
  if (!cfg.spill_dir.empty()) spill = fs::path(cfg.spill_dir) / ("fastcmp-" + id);
  else if (out.local()) spill = fs::path(stage) / "_spill";
  else spill = fs::temp_directory_path() / ("fastcmp-" + id);
  bool wrote = false;
  try {
    if (!staged && out_non_empty) {
      bool marker = false;
      if (kind(out, out.path + "/_SUCCESS", &marker) == arrow::fs::FileType::File)
        ok(out.fs->DeleteFile(out.path + "/_SUCCESS"), "delete old " + out.uri() + "/_SUCCESS");
      ok(out.fs->DeleteDirContents(out.path), "delete old " + out.uri());
    }
    wrote = true;
    ok(out.fs->CreateDir(stage), "create " + out.uri(stage));
    fs::create_directories(spill);
    body(out, stage, spill, id);
    fs::remove_all(spill);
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
  } catch (...) {
    std::error_code ec;
    fs::remove_all(spill, ec);
    if (wrote) (void)out.fs->DeleteDir(stage);
    throw;
  }
}

nlohmann::json options_json(const Config& cfg) {
  return {{"key", cfg.key}, {"exclude", cfg.exclude}, {"ignore", cfg.ignore}, {"on_duplicate", cfg.on_duplicate},
          {"delete_values", cfg.delete_values}, {"group_by", cfg.group_by}, {"case_insensitive", cfg.case_insensitive},
          {"trim_strings", cfg.trim_strings}, {"empty_as_null", cfg.empty_as_null}, {"format", cfg.out_format}, {"compression", cfg.compression},
          {"compat", cfg.compat}, {"spill_compression", cfg.spill_compression}, {"memory_limit", cfg.memory_limit}};
}

void print_counts(const fastcmp::DeltaResult& r) {
  const auto& s = r.stats;
  std::cout << "left " << s.rows_in[0] << " rows, right " << s.rows_in[1] << " rows: " << s.inserts << " inserted, "
            << s.updates << " updated, " << s.deletes << " deleted, " << s.unchanged << " unchanged";
  if (s.dup_keys[0] + s.dup_keys[1])
    std::cout << "; duplicated " << (r.layout->identity_mode() ? "rows" : "keys") << ": left " << s.dup_keys[0]
              << ", right " << s.dup_keys[1];
  std::cout << "\n";
}

// The run's statistics as one row (stats/part-00000.*), the table <name>_stats.
std::shared_ptr<arrow::Table> stats_table(const Config& cfg, const fastcmp::DeltaResult& r, const std::string& id,
                                          const std::string& started, const std::string& finished,
                                          const std::string& out_uri, double secs, int exit_code) {
  const auto& st = r.stats;
  const bool keyed = r.layout && !r.layout->identity_mode();
  std::string changed;
  if (keyed) {
    const auto& names = r.layout->sub[1].names;
    for (size_t i = 0; i < names.size() && i < st.col_changed.size(); ++i)
      if (st.col_changed[i]) changed += (changed.empty() ? "" : ",") + names[i] + "=" + std::to_string(st.col_changed[i]);
  }
  std::string keys;
  if (keyed)
    for (const auto& k : r.layout->sub[0].names) keys += (keys.empty() ? "" : ",") + k;
  arrow::FieldVector f;
  std::vector<std::shared_ptr<arrow::Array>> a;
  auto str = [&](const char* name, const std::string* v) {
    arrow::StringBuilder b;
    ok(v ? b.Append(*v) : b.AppendNull(), "append");
    f.push_back(arrow::field(name, arrow::utf8()));
    a.push_back(ok(b.Finish(), "finish"));
  };
  auto i64 = [&](const char* name, const uint64_t* v) {
    arrow::Int64Builder b;
    ok(v ? b.Append(static_cast<int64_t>(*v)) : b.AppendNull(), "append");
    f.push_back(arrow::field(name, arrow::int64()));
    a.push_back(ok(b.Finish(), "finish"));
  };
  const std::string version = kVersion, mode = keyed ? "key" : "row";
  str("run_id", &id);
  str("started_at", &started);
  str("finished_at", &finished);
  str("fastcmp_version", &version);
  str("left_uri", &cfg.left.uri);
  str("right_uri", &cfg.right.uri);
  str("output_uri", &out_uri);
  str("match_by", &mode);
  str("key_columns", keyed ? &keys : nullptr);
  i64("left_rows", &st.rows_in[0]);
  i64("right_rows", &st.rows_in[1]);
  i64("inserts", &st.inserts);
  i64("updates", &st.updates);
  i64("deletes", &st.deletes);
  i64("unchanged", &st.unchanged);
  i64("insert_distinct", &st.insert_distinct);
  i64("delete_distinct", &st.delete_distinct);
  i64("duplicate_rows_left", r.duplicates_counted ? &st.dup_rows[0] : nullptr);
  i64("duplicate_rows_right", r.duplicates_counted ? &st.dup_rows[1] : nullptr);
  str("changed_columns", keyed ? &changed : nullptr);
  {
    arrow::DoubleBuilder b;
    ok(b.Append(secs), "append");
    f.push_back(arrow::field("seconds", arrow::float64()));
    a.push_back(ok(b.Finish(), "finish"));
    arrow::Int32Builder e;
    ok(e.Append(exit_code), "append");
    f.push_back(arrow::field("exit_code", arrow::int32()));
    a.push_back(ok(e.Finish(), "finish"));
  }
  return arrow::Table::Make(arrow::schema(f), a, 1);
}

void write_table_file(const Config& cfg, const fastcmp::Location& loc, const std::string& path,
                      const std::shared_ptr<arrow::Table>& t) {
  auto file = ok(loc.fs->OpenOutputStream(path), "create " + loc.uri(path));
  auto props = parquet::WriterProperties::Builder().compression(fastcmp::codec_of(cfg.compression))->build();
  auto aprops = parquet::ArrowWriterProperties::Builder().store_schema()->build();
  fastcmp::write_output_file(cfg, file, t, props, aprops);
  ok(file->Close(), "close " + loc.uri(path));
}

// Statistics of a run without a key (SpillDiff) in the form of a keyed run's.
fastcmp::DeltaResult as_delta_result(const fastcmp::RunResult& rr, const fastcmp::Plan& plan) {
  fastcmp::DeltaResult r;
  auto& st = r.stats;
  for (int s = 0; s < 2; ++s) st.rows_in[s] = rr.rows[s];
  st.deletes = rr.diff_rows[0];
  st.inserts = rr.diff_rows[1];
  st.delete_distinct = rr.diff_distinct[0];
  st.insert_distinct = rr.diff_distinct[1];
  st.unchanged = rr.rows[0] - rr.diff_rows[0];
  st.hash_collisions = rr.hash_collisions;
  st.spill_bytes = rr.spill_bytes;
  st.spill_raw_bytes = rr.spill_raw_bytes;
  st.partitions = rr.partitions;
  r.layout = std::make_shared<nkdiff::KeyedLayout>(
      plan.nk_schema, std::vector<nkdiff::Role>(plan.nk_schema.types.size(), nkdiff::Role::Key));
  r.duplicates_counted = false;  // the multiset engine cancels copies without counting repeats
  r.out_files = rr.out_files;
  r.out_bytes = rr.out_bytes;
  r.out_rows = rr.diff_distinct[0] + rr.diff_distinct[1];
  r.dictionary_off = rr.dictionary_off;
  r.partitions = rr.partitions;
  r.threads = rr.threads;
  r.seconds_scan = rr.seconds_scan;
  r.seconds_finish = rr.seconds_cancel_write;
  return r;
}

// Runs beeline -u <url> -f <file> with the statements of create_table.sql.
void run_beeline(const Config& cfg, const std::string& sql, const std::string& id) {
  const fs::path file = fs::temp_directory_path() / ("fastcmp-" + id + "-create_table.sql");
  {
    std::ofstream f(file);
    f << sql;
    if (!f) throw std::runtime_error("cannot write " + file.string());
  }
  std::vector<std::string> args{cfg.beeline_bin, "-u", cfg.beeline_url};
  if (!cfg.beeline_user.empty()) { args.push_back("-n"); args.push_back(cfg.beeline_user); }
  if (!cfg.beeline_password_file.empty()) { args.push_back("-w"); args.push_back(cfg.beeline_password_file); }
  args.push_back("-f");
  args.push_back(file.string());
  std::vector<char*> argv;
  for (auto& x : args) argv.push_back(x.data());
  argv.push_back(nullptr);
  std::cout << "creating Hive tables: " << cfg.beeline_bin << " -u " << cfg.beeline_url << " -f create_table.sql" << std::endl;
  pid_t pid = 0;
  const int err = posix_spawnp(&pid, argv[0], nullptr, nullptr, argv.data(), environ);
  int status = 0;
  if (err == 0) waitpid(pid, &status, 0);
  std::error_code ec;
  fs::remove(file, ec);
  if (err != 0) throw std::runtime_error("cannot run " + cfg.beeline_bin + ": " + std::strerror(err));
  if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
    throw std::runtime_error(cfg.beeline_bin + " failed (exit " + std::to_string(WIFEXITED(status) ? WEXITSTATUS(status) : -1) + ")");
}

// fastcmp diff (also called delta): compares two datasets and writes the result table.
// With a key (--key) rows are matched by key: I, U (with the changed columns), D. Without
// one the whole row is the identity: the multiset difference as I and D with a count.
int cmd_compare(const Config& cfg) {
  if (cfg.out.empty()) throw std::invalid_argument("--out is required");
  const auto started = iso_now();
  const auto t0 = std::chrono::steady_clock::now();
  auto left = fastcmp::Dataset::Open(cfg.left, cfg.storage, "left");
  auto right = fastcmp::Dataset::Open(cfg.right, cfg.storage, "right");
  auto plan = fastcmp::build_plan(cfg, *left, *right);
  fastcmp::check_output(cfg);
  fastcmp::check_partition(cfg, plan);
  // Without a key, excluded columns or groups, the multiset engine (SpillDiff) does it faster.
  const bool multiset = cfg.key.empty() && cfg.exclude.empty() && cfg.group_by.empty();
  fastcmp::DeltaResult res;
  std::string out_uri, sql, run;
  bool differ = false;
  double secs = 0;
  with_output(cfg, [&](const fastcmp::Location& out, const std::string& stage, const fs::path& spill, const std::string& id) {
    out_uri = out.uri();
    run = id;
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
    ok(out.fs->CreateDir(stage + "/data"), "create " + out.uri(stage + "/data"));
    const bool sep = !multiset && !cfg.key.empty() && cfg.on_duplicate == "separate";
    if (sep) ok(out.fs->CreateDir(stage + "/duplicates"), "create " + out.uri(stage + "/duplicates"));
    if (multiset) {
      res = as_delta_result(fastcmp::run_diff(cfg, plan, *left, *right, spill.string(), out.at(stage + "/data")), plan);
    } else {
      const auto data = out.at(stage + "/data");
      const auto dups = out.at(stage + "/duplicates");
      res = fastcmp::run_delta(cfg, plan, *left, *right, spill.string(), &data, sep ? &dups : nullptr);
    }
    const auto& st = res.stats;
    differ = st.inserts + st.updates + st.deletes + st.dup_separated_rows > 0;
    secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    const auto finished = iso_now();
    nlohmann::json summary = res.to_json();
    summary["version"] = kVersion;
    summary["run_id"] = id;
    summary["started_at"] = started;
    summary["finished_at"] = finished;
    summary["seconds_total"] = secs;
    summary["identical"] = !differ;
    summary["exit_code"] = differ ? 1 : 0;
    summary["engine"] = multiset ? "multiset" : "keyed";
    summary["left"] = {{"uri", cfg.left.uri}, {"format", fastcmp::format_name(left->format())}, {"files", files_json(*left)}};
    summary["right"] = {{"uri", cfg.right.uri}, {"format", fastcmp::format_name(right->format())}, {"files", files_json(*right)}};
    summary["output"]["uri"] = out.uri();
    summary["options"] = options_json(cfg);
    summary["columns_skipped"] = plan.skipped;
    write_json(out, stage + "/summary.json", summary);
    write_json(out, stage + "/schema.json", plan.to_json());
    auto in = fastcmp::report_input(cfg, res, *left, *right, secs);
    write_text(out, stage + "/report.json", nkdiff::report_json(in, st));
    write_text(out, stage + "/report.md", nkdiff::report_markdown(in, st));
    ok(out.fs->CreateDir(stage + "/stats"), "create " + out.uri(stage + "/stats"));
    write_table_file(cfg, out, stage + "/stats/part-00000" + fastcmp::output_ext(cfg),
                     stats_table(cfg, res, id, started, finished, out.uri(), secs, differ ? 1 : 0));
    const std::string name = fastcmp::hive_table_name(cfg, out.uri());
    sql = fastcmp::hive_create_table(cfg, name, plan.out_schema->fields(), out.uri() + "/data", kVersion);
    if (sep)
      sql += "\n" + fastcmp::hive_create_table(cfg, name + "_duplicates", fastcmp::duplicates_schema(plan)->fields(),
                                               out.uri() + "/duplicates", kVersion);
    sql += "\n" + fastcmp::hive_create_table(
                      cfg, name + "_stats",
                      stats_table(cfg, res, id, started, finished, out.uri(), secs, 0)->schema()->fields(),
                      out.uri() + "/stats", kVersion);
    write_text(out, stage + "/create_table.sql", sql);
  });
  const auto& st = res.stats;
  std::cout << (differ ? "different" : "identical") << ": left " << st.rows_in[0] << " rows, right " << st.rows_in[1]
            << " rows: " << st.inserts << " I, " << st.updates << " U, " << st.deletes << " D, " << st.unchanged
            << " unchanged";
  if (res.duplicates_counted && st.dup_keys[0] + st.dup_keys[1])
    std::cout << "; duplicated " << (res.layout->identity_mode() ? "rows" : "keys") << ": left " << st.dup_keys[0]
              << ", right " << st.dup_keys[1];
  std::cout << "\noutput: " << out_uri << "  (" << secs << " s)\n";
  if (!cfg.beeline_url.empty()) {
    try {
      run_beeline(cfg, sql, run);
    } catch (const std::exception& e) {
      throw std::runtime_error(std::string(e.what()) + "; the output is complete, run " + out_uri +
                               "/create_table.sql by hand");
    }
  }
  return differ ? 1 : 0;
}

// One table of analyze: every pair, the stats merged over the pairs.
struct TableResult {
  std::string name;
  Config cfg;
  std::vector<nlohmann::json> pairs;
  nkdiff::KeyedDiffStats merged;
  std::shared_ptr<nkdiff::KeyedLayout> layout;
  int group_column = -1;
  std::string group_label;
  uint64_t bytes[2] = {0, 0};
  double seconds = 0;
};

nkdiff::ReportInput table_input(const TableResult& t) {
  nkdiff::ReportInput in;
  in.table = t.name;
  in.left_label = t.pairs.size() == 1 ? t.pairs[0]["left"].get<std::string>() : std::to_string(t.pairs.size()) + " 对快照（合计）";
  in.right_label = t.pairs.size() == 1 ? t.pairs[0]["right"].get<std::string>() : "";
  in.layout = t.layout.get();
  in.group_column = t.group_column;
  in.group_label = t.group_label;
  const uint64_t n = std::max<size_t>(t.pairs.size(), 1);
  in.left_bytes = t.bytes[0] / n;
  in.right_bytes = t.bytes[1] / n;
  in.checkpoint_days_year1 = t.cfg.checkpoint_days_year1;
  in.checkpoint_days_later = t.cfg.checkpoint_days_later;
  in.max_read_full = t.cfg.max_read_full;
  in.retention_years = t.cfg.retention_years;
  in.excluded = t.cfg.exclude;
  in.dropped = t.cfg.ignore;
  in.seconds = t.seconds;
  return in;
}

TableResult analyze_table(const Config& base, const std::string& name,
                          const std::vector<std::pair<std::string, std::string>>& pairs, const fs::path& spill) {
  TableResult t;
  t.name = name;
  t.cfg = base;
  for (const auto& [l, r] : pairs) {
    Config cfg = base;
    cfg.left.uri = l;
    cfg.right.uri = r;
    const auto t0 = std::chrono::steady_clock::now();
    auto left = fastcmp::Dataset::Open(cfg.left, cfg.storage, "left");
    auto right = fastcmp::Dataset::Open(cfg.right, cfg.storage, "right");
    auto plan = fastcmp::build_plan(cfg, *left, *right);
    const fs::path sp = spill / std::to_string(t.pairs.size());
    fs::create_directories(sp);
    auto res = fastcmp::run_delta(cfg, plan, *left, *right, sp.string(), nullptr, nullptr);
    fs::remove_all(sp);
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    std::cerr << (name.empty() ? std::string("") : name + ": ") << r << ": ";
    print_counts(res);
    nlohmann::json pj = nlohmann::json::parse(nkdiff::report_json(fastcmp::report_input(cfg, res, *left, *right, secs), res.stats));
    pj["left"] = l;
    pj["right"] = r;
    t.pairs.push_back(pj);
    t.merged.merge(res.stats);
    t.layout = res.layout;
    t.group_column = res.group_column;
    t.group_label = res.group_label;
    t.bytes[0] += static_cast<uint64_t>(left->total_bytes());
    t.bytes[1] += static_cast<uint64_t>(right->total_bytes());
    t.seconds += secs;
  }
  return t;
}

// fastcmp analyze: the report only. One pair from --left/--right, or every table and
// pair of a job file's `tables:` list; with several tables a ranked summary as well.
int cmd_analyze(const Config& cfg, const std::string& config_path) {
  std::vector<fastcmp::TableJob> jobs;
  if (!config_path.empty()) jobs = fastcmp::load_tables(config_path, cfg);
  if (jobs.empty()) {
    if (cfg.left.uri.empty() || cfg.right.uri.empty()) throw std::invalid_argument("give --left and --right, or a job file with tables:");
    fastcmp::TableJob j;
    j.cfg = cfg;
    j.pairs.emplace_back(cfg.left.uri, cfg.right.uri);
    jobs.push_back(j);
  }
  auto run_all = [&](const fs::path& spill) {
    std::vector<TableResult> out;
    for (const auto& j : jobs) out.push_back(analyze_table(j.cfg, j.cfg.table, j.pairs, spill));
    return out;
  };
  if (cfg.out.empty()) {  // print the report
    const fs::path spill = fs::path(cfg.spill_dir.empty() ? fs::temp_directory_path() : fs::path(cfg.spill_dir)) / ("fastcmp-" + run_id());
    fs::create_directories(spill);
    std::vector<TableResult> res;
    try {
      res = run_all(spill);
    } catch (...) {
      std::error_code ec;
      fs::remove_all(spill, ec);
      throw;
    }
    fs::remove_all(spill);
    for (const auto& t : res) std::cout << nkdiff::report_markdown(table_input(t), t.merged) << "\n";
    return 0;
  }
  with_output(cfg, [&](const fastcmp::Location& out, const std::string& stage, const fs::path& spill, const std::string&) {
    auto res = run_all(spill);
    nlohmann::json all = nlohmann::json::array();
    for (size_t i = 0; i < res.size(); ++i) {
      const auto& t = res[i];
      std::string dir = stage;
      if (res.size() > 1) {
        std::string safe = t.name.empty() ? "table" + std::to_string(i + 1) : t.name;
        for (auto& c : safe)
          if (c == '/' || c == '\\' || c == ' ') c = '_';
        dir = stage + "/" + safe;
        ok(out.fs->CreateDir(dir), "create " + out.uri(dir));
      }
      const auto in = table_input(t);
      nlohmann::json tj = nlohmann::json::parse(nkdiff::report_json(in, t.merged));
      tj["pairs"] = t.pairs;
      write_json(out, dir + "/report.json", tj);
      write_text(out, dir + "/report.md", nkdiff::report_markdown(in, t.merged));
      all.push_back(tj);
    }
    if (res.size() > 1) {
      std::sort(all.begin(), all.end(), [](const nlohmann::json& a, const nlohmann::json& b) {
        const double sa = a["storage"]["saving"].is_number() ? a["storage"]["saving"].get<double>() : 0;
        const double sb = b["storage"]["saving"].is_number() ? b["storage"]["saving"].get<double>() : 0;
        const double fa = a["storage"]["full_bytes"].is_number() ? a["storage"]["full_bytes"].get<double>() : 0;
        const double fb = b["storage"]["full_bytes"].is_number() ? b["storage"]["full_bytes"].get<double>() : 0;
        return sa * fa > sb * fb;  // most bytes saved first
      });
      std::ostringstream md;
      md << "# 多表汇总\n\n按每年能省的存储量排序（省的比例 × 全量大小）。\n\n"
         << "| 表 | 方式 | 新全量行数 | 新增 | 修改 | 删除 | 变化占比 | 主键唯一 | 全量大小 | 10 年省 | 建议检查点间隔 |\n"
         << "|---|---|---:|---:|---:|---:|---:|---|---:|---:|---:|\n";
      for (const auto& t : all) {
        auto pct = [](double f) { char b[32]; std::snprintf(b, sizeof b, "%.1f%%", f * 100); return std::string(b); };
        const double fb = t["storage"]["full_bytes"].is_number() ? t["storage"]["full_bytes"].get<double>() : 0;
        char size[32];
        std::snprintf(size, sizeof size, "%.2f GB", fb / (1 << 30));
        md << "| " << t["table"].get<std::string>() << " | " << (t["mode"] == "key" ? "主键" : "整行") << " | "
           << t["rows"]["right"].get<uint64_t>() << " | " << t["inserts"].get<uint64_t>() << " | " << t["updates"].get<uint64_t>()
           << " | " << t["deletes"].get<uint64_t>() << " | " << pct(t["rates"]["change"].get<double>()) << " | "
           << (t["mode"] != "key" ? "—" : t["key_quality"]["unique"].get<bool>() ? "是" : "**否**") << " | " << size << " | "
           << pct(t["storage"]["saving"].get<double>()) << " | " << t["storage"]["suggested_checkpoint_days"].get<int>()
           << " 天 |\n";
      }
      write_text(out, stage + "/summary.md", md.str());
      write_json(out, stage + "/summary.json", all);
    }
  });
  std::cout << "output: " << fastcmp::resolve(cfg.out, cfg.storage).uri() << "\n";
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  CLI::App app{"fastcmp: compare two Parquet / ORC / CSV datasets, with or without a key"};
  app.require_subcommand(1);
  Cli o;
  auto add_engine = [&](CLI::App* c) {
    c->add_option("-t,--threads", o.threads, "worker threads (default: all cores)");
    c->add_option("--memory", o.memory, "memory budget, e.g. 8GB (sets the partition count)");
    c->add_option("--partitions", o.partitions, "spill partitions, a power of two (default: automatic)");
    c->add_option("--spill-dir", o.spill, "directory for temporary spill files (default: next to the output)");
    c->add_option("--spill-compression", o.spill_compression,
                  "none | lz4 (default none): lz4 halves spill files, costs ~2 core-seconds per GB spilled");
    c->add_flag("--overwrite", o.overwrite, "replace an existing output directory");
    c->add_flag("--no-disk-check", o.no_disk_check, "skip the free-space check for spill files");
  };
  auto add_match = [&](CLI::App* c) {
    c->add_option("--key", o.key, "key columns, comma separated: rows with the same key are the same row (I / U / D); "
                                  "default: none, the whole row is the identity (I / D)");
    c->add_option("--exclude", o.exclude, "columns or patterns not compared but kept in the output, e.g. etl_time,plat_*");
    c->add_option("--on-duplicate", o.on_duplicate, "keys with several rows: fail | separate | multiset (default fail)");
    c->add_option("--group-by", o.group_by, "report counts per value of a column, e.g. create_time:month");
    c->add_option("--table", o.table, "table name: in the report and the Hive tables of create_table.sql, e.g. audit.orders_diff");
    c->add_option("--checkpoint-days", o.ckpt1, "report: days between checkpoints in year 1 (default 7)");
    c->add_option("--checkpoint-days-later", o.ckpt2, "report: days between checkpoints after year 1 (default 30)");
    c->add_option("--retention-years", o.years, "report: years kept (default 10)");
    c->add_option("--max-read", o.max_read, "report: most full snapshots one day's read may touch (default 4)");
  };
  auto add_result = [&](CLI::App* c) {
    c->add_option("-o,--out", o.out, "output directory: data/, stats/, create_table.sql, report.md, summary.json, schema.json");
    c->add_option("--format", o.out_format, "output file format: parquet | orc (default parquet)");
    c->add_option("--compression", o.compression, "zstd | snappy | gzip | lz4 | none (default zstd; snappy with --compat hive3)");
    c->add_option("--compat", o.compat,
                  "none | hive3: write files that Hive 3.x reads (snappy; Parquet: INT96 timestamps, writer.time.zone=UTC)");
    c->add_option("--dictionary-off", o.dict_off, "output columns written without dictionary encoding, comma separated");
    c->add_option("--dictionary-on", o.dict_on, "output columns that always keep dictionary encoding, comma separated");
    c->add_flag("--no-auto-dictionary", o.no_auto_dict,
                "do not sample the output to turn dictionary encoding off for high-cardinality columns");
    c->add_flag("--key-only-deletes", o.key_only_deletes, "with --key: D rows hold only the key columns (default: the old row)");
    c->add_flag("--delete-values", o.delete_values, "D rows hold the old row (the default)");
    c->add_option("--hive-partition", o.hive_partition,
                  "create_table.sql: partitioned tables, this run as partition col=value[,col=value], e.g. dt=20261231");
    c->add_option("--beeline", o.beeline, "run create_table.sql with beeline at this JDBC URL, e.g. jdbc:hive2://hs2:10000/audit");
    c->add_option("--beeline-bin", o.beeline_bin, "beeline command (default: beeline)");
    c->add_option("--beeline-user", o.beeline_user, "beeline -n user");
    c->add_option("--beeline-password-file", o.beeline_password_file, "beeline -w: file holding the password");
  };
  auto* diff = app.add_subcommand(
      "diff", "compare two datasets: the result table holds the source columns and fc_op (I/U/D), fc_side, fc_count, fc_changed");
  add_common(diff, o);
  add_match(diff);
  add_engine(diff);
  add_result(diff);
  auto* delta = app.add_subcommand("delta", "the same as diff (its earlier name)");
  add_common(delta, o);
  add_match(delta);
  add_engine(delta);
  add_result(delta);
  auto* analyze = app.add_subcommand("analyze", "analysis report: change rates, changed columns, key quality, storage estimate");
  add_common(analyze, o);
  add_match(analyze);
  add_engine(analyze);
  analyze->add_option("-o,--out", o.out, "output directory for report.md / report.json (default: print the report)");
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
      std::cout << "fastcmp " << kVersion << " (Arrow " << ARROW_VERSION_STRING << ")" << std::endl;
      return 0;
    }
#if ARROW_VERSION_MAJOR >= 21
    auto st = arrow::compute::Initialize();
    if (!st.ok()) throw std::runtime_error("arrow compute: " + st.ToString());
#endif
    Config cfg;
    apply(o, cfg);
    const int rc = app.got_subcommand("schema")    ? cmd_schema(cfg)
                   : app.got_subcommand("analyze") ? cmd_analyze(cfg, o.config)
                                                   : cmd_compare(cfg);
    fastcmp::finalize_storage();
    return rc;
  } catch (const std::exception& e) {
    std::cerr << "fastcmp: error: " << e.what() << std::endl;
    fastcmp::finalize_storage();
    return 2;
  }
}
