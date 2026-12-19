// Where inputs are read from and the output is written: a local path, S3
// (s3://bucket/prefix) or HDFS (hdfs://namenode:port/path, hdfs://nameservice/path,
// viewfs://...). Everything goes through Arrow's filesystem layer, so the readers
// and the Parquet writer are the same for every store. The core library (nkdiff)
// knows nothing of this; spill files are always local.
#pragma once

#include <arrow/filesystem/filesystem.h>

#include <map>
#include <memory>
#include <string>

namespace fastcmp {

struct StorageConfig {
  // S3. Credentials come only from the AWS default chain (AWS_ACCESS_KEY_ID /
  // AWS_SECRET_ACCESS_KEY, ~/.aws, instance or pod role), never from the job file.
  std::string s3_endpoint;  // e.g. http://minio:9000; also AWS_ENDPOINT_URL or ?endpoint_override=
  std::string s3_region;    // also AWS_REGION or ?region=
  // HDFS (Arrow's HadoopFileSystem over the official libhdfs, which runs the Hadoop
  // Java client in-process). Kerberos, NameNode HA, wire encryption and the rest
  // come from the cluster's core-site.xml / hdfs-site.xml (HADOOP_CONF_DIR).
  std::string hdfs_user;
  std::string hdfs_kerb_ticket;                   // Kerberos ticket cache, e.g. /tmp/krb5cc_1000
  std::map<std::string, std::string> hdfs_conf;   // extra Hadoop settings, e.g. dfs.client.socket-timeout
};

class Location {
 public:
  std::shared_ptr<arrow::fs::FileSystem> fs;
  std::string path;    // path inside fs (S3: bucket/key, HDFS: /dir, local: absolute)
  std::string scheme;  // file | s3 | hdfs | viewfs

  bool local() const { return scheme == "file"; }
  // Directories can be renamed atomically (local disk, HDFS); not on S3.
  bool atomic_rename() const { return scheme != "s3"; }
  // `p` (a path inside fs) written as a URI for messages and summary.json.
  std::string uri(const std::string& p) const;
  std::string uri() const { return uri(path); }
  Location at(const std::string& p) const;  // same store, another path

 private:
  friend Location resolve(const std::string&, const StorageConfig&);
  std::string prefix_;  // "", "s3://", "hdfs://host:port"
};

// Parses a local path or a URI. Filesystems are shared: the same bucket or
// namenode resolves to one instance.
Location resolve(const std::string& uri_or_path, const StorageConfig& cfg);

// Call once before exit (shuts down the AWS SDK if S3 was used).
void finalize_storage();

}  // namespace fastcmp
