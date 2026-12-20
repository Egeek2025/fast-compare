#include "storage.h"

#include <arrow/filesystem/localfs.h>
#include <arrow/io/interfaces.h>
#include <arrow/result.h>
#include <arrow/util/config.h>  // ARROW_S3, ARROW_HDFS: whether this Arrow build has them
#ifdef ARROW_HDFS
#include <arrow/filesystem/hdfs.h>
#endif
#ifdef ARROW_S3
#include <arrow/filesystem/s3fs.h>
#endif

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <stdexcept>

namespace fastcmp {

namespace {

template <typename T>
T ok(arrow::Result<T> r, const std::string& what) {
  if (!r.ok()) throw std::runtime_error(what + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}

std::mutex g_mu;
std::map<std::string, std::shared_ptr<arrow::fs::FileSystem>> g_cache;
bool g_s3_used = false;

std::string lower(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

// Output of a command, or "" if it fails.
std::string run_capture(const std::string& cmd) {
  FILE* p = popen(cmd.c_str(), "r");
  if (!p) return "";
  std::string out;
  char buf[4096];
  size_t n;
  while ((n = fread(buf, 1, sizeof buf, p)) > 0) out.append(buf, n);
  if (pclose(p) != 0) return "";
  while (!out.empty() && (out.back() == '\n' || out.back() == '\r')) out.pop_back();
  return out;
}

// libhdfs starts a JVM whose class path must list every Hadoop jar (wildcards are
// not expanded). If CLASSPATH has none, take it from `hadoop classpath --glob`, the
// same as pyarrow does, with HADOOP_CONF_DIR first so the cluster's settings apply.
void ensure_hadoop_classpath() {
  const char* cp = std::getenv("CLASSPATH");
  if (cp && std::string(cp).find("hadoop") != std::string::npos) return;
  std::string hadoop = "hadoop";
  if (const char* home = std::getenv("HADOOP_HOME")) {
    std::string bin = std::string(home) + "/bin/hadoop";
    if (std::filesystem::exists(bin)) hadoop = bin;
  }
  std::string jars = run_capture("'" + hadoop + "' classpath --glob 2>/dev/null");
  if (jars.empty())
    throw std::runtime_error(
        "HDFS needs the Hadoop client: set HADOOP_HOME (or put `hadoop` on PATH), or set CLASSPATH to the "
        "output of `hadoop classpath --glob`; JAVA_HOME must point to a JDK or JRE");
  std::string full;
  if (const char* conf = std::getenv("HADOOP_CONF_DIR")) full = std::string(conf) + ":";
  full += jars;
  if (cp && *cp) full += std::string(":") + cp;
  setenv("CLASSPATH", full.c_str(), 1);
}

struct ParsedUri {
  std::string scheme, authority, path, query;
};

ParsedUri split_uri(const std::string& u) {
  ParsedUri p;
  auto sep = u.find("://");
  p.scheme = lower(u.substr(0, sep));
  std::string rest = u.substr(sep + 3);
  auto q = rest.find('?');
  if (q != std::string::npos) {
    p.query = rest.substr(q + 1);
    rest = rest.substr(0, q);
  }
  auto slash = rest.find('/');
  p.authority = rest.substr(0, slash);
  p.path = slash == std::string::npos ? "/" : rest.substr(slash);
  return p;
}

std::shared_ptr<arrow::fs::FileSystem> cached(const std::string& key,
                                              const std::function<std::shared_ptr<arrow::fs::FileSystem>()>& make) {
  std::lock_guard<std::mutex> g(g_mu);
  auto it = g_cache.find(key);
  if (it != g_cache.end()) return it->second;
  auto fs = make();
  g_cache[key] = fs;
  return fs;
}

}  // namespace

std::string Location::uri(const std::string& p) const {
  if (scheme == "file") return p;
  if (scheme == "s3") return "s3://" + p;
  return prefix_ + p;
}

Location Location::at(const std::string& p) const {
  Location l = *this;
  l.path = p;
  return l;
}

Location resolve(const std::string& in, const StorageConfig& cfg) {
  Location loc;
  if (in.find("://") == std::string::npos || in.rfind("file://", 0) == 0) {
    std::string p = in.rfind("file://", 0) == 0 ? in.substr(7) : in;
    loc.scheme = "file";
    loc.path = std::filesystem::absolute(p).lexically_normal().string();
    if (loc.path.size() > 1 && loc.path.back() == '/') loc.path.pop_back();
    loc.fs = cached("file", [] { return std::make_shared<arrow::fs::LocalFileSystem>(); });
    return loc;
  }
  ParsedUri u = split_uri(in);
  if (u.scheme == "s3" || u.scheme == "s3a") {
#ifndef ARROW_S3
    throw std::invalid_argument("this fastcmp was built with an Arrow that has no S3 support: " + in);
#else
    std::string s3uri = in;
    if (u.scheme == "s3a") s3uri = "s3" + in.substr(3);  // Hadoop-style name for the same thing
    {
      // The AWS SDK must be up before options are built (they create credential providers).
      std::lock_guard<std::mutex> g(g_mu);
      auto st = arrow::fs::EnsureS3Initialized();
      if (!st.ok()) throw std::runtime_error("S3 init: " + st.ToString());
      g_s3_used = true;
    }
    std::string path;
    auto opts = ok(arrow::fs::S3Options::FromUri(s3uri, &path), "S3 location " + in);
    if (!cfg.s3_endpoint.empty()) {
      std::string e = cfg.s3_endpoint;
      if (e.rfind("http://", 0) == 0) {
        opts.scheme = "http";
        e = e.substr(7);
      } else if (e.rfind("https://", 0) == 0) {
        opts.scheme = "https";
        e = e.substr(8);
      }
      while (!e.empty() && e.back() == '/') e.pop_back();
      opts.endpoint_override = e;
    }
    if (!cfg.s3_region.empty()) opts.region = cfg.s3_region;
    if (path.empty() || path.find('/') == 0) throw std::invalid_argument("S3 location needs a bucket: " + in);
    while (path.size() > 1 && path.back() == '/') path.pop_back();
    loc.scheme = "s3";
    loc.path = path;
    const std::string key = "s3|" + opts.scheme + "|" + opts.endpoint_override + "|" + opts.region;
    loc.fs = cached(key, [&] {
      return std::static_pointer_cast<arrow::fs::FileSystem>(
          ok(arrow::fs::S3FileSystem::Make(opts), "S3 for " + in));
    });
    return loc;
#endif
  }
  if (u.scheme == "hdfs" || u.scheme == "viewfs") {
#ifndef ARROW_HDFS
    throw std::invalid_argument("this fastcmp was built with an Arrow that has no HDFS support: " + in);
#else
    // hdfs:///path uses fs.defaultFS from core-site.xml.
    std::string authority = u.authority.empty() ? "default" : u.authority;
    std::string norm = u.scheme + "://" + authority + u.path + (u.query.empty() ? "" : "?" + u.query);
    auto opts = ok(arrow::fs::HdfsOptions::FromUri(norm), "HDFS location " + in);
    // Arrow asks for 3 replicas by default; 0 lets the cluster's dfs.replication apply.
    if (u.query.find("replication=") == std::string::npos) opts.ConfigureReplication(0);
    if (u.scheme == "viewfs") opts.ConfigureEndPoint("viewfs://" + authority, 0);
    if (!cfg.hdfs_user.empty()) opts.ConfigureUser(cfg.hdfs_user);
    if (!cfg.hdfs_kerb_ticket.empty()) opts.ConfigureKerberosTicketCachePath(cfg.hdfs_kerb_ticket);
    for (const auto& kv : cfg.hdfs_conf) opts.ConfigureExtraConf(kv.first, kv.second);
    loc.scheme = u.scheme;
    loc.path = u.path;
    while (loc.path.size() > 1 && loc.path.back() == '/') loc.path.pop_back();
    loc.prefix_ = u.scheme + "://" + u.authority;
#if ARROW_VERSION_MAJOR >= 21
    const std::string& user = opts.user();
    const std::string& ticket = opts.kerb_ticket();
#else  // Arrow 20 (the el7 build) keeps them in connection_config
    const std::string& user = opts.connection_config.user;
    const std::string& ticket = opts.connection_config.kerb_ticket;
#endif
    const std::string key = u.scheme + "|" + authority + "|" + user + "|" + ticket;
    loc.fs = cached(key, [&] {
      ensure_hadoop_classpath();
      auto r = arrow::fs::HadoopFileSystem::Make(opts, arrow::io::default_io_context());
      if (!r.ok())
        throw std::runtime_error("cannot connect to " + loc.prefix_ + ": " + r.status().ToString() +
                                 " (check HADOOP_CONF_DIR, JAVA_HOME, and for Kerberos a valid ticket)");
      return std::static_pointer_cast<arrow::fs::FileSystem>(*r);
    });
    return loc;
#endif
  }
  throw std::invalid_argument("unsupported location " + in + ": use a local path, s3://bucket/prefix, hdfs:// or viewfs://");
}

void finalize_storage() {
  {
    std::lock_guard<std::mutex> g(g_mu);
    g_cache.clear();
  }
#ifdef ARROW_S3
  if (g_s3_used) (void)arrow::fs::FinalizeS3();
#endif
}

}  // namespace fastcmp
