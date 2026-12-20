# 读写 S3 和 HDFS

`--left`、`--right`、`-o`（以及作业文件里的 `uri`、`path`、`tables[].pairs`）都可以写成：

| 写法 | 存储 |
|---|---|
| `/data/a`、`./a`、`a.parquet`、`file:///data/a` | 本地文件系统 |
| `s3://桶/前缀`、`s3a://桶/前缀` | S3 或 S3 兼容服务（MinIO、Ceph、SeaweedFS、各家云的对象存储） |
| `hdfs://namenode:8020/路径`、`hdfs://nameservice/路径` | HDFS（含 NameNode HA） |
| `hdfs:///路径` | HDFS，用 `core-site.xml` 的 `fs.defaultFS` |
| `viewfs://集群/路径` | ViewFs |

三种存储可以混用，比如左边 HDFS、右边 S3、结果写本地。读 Parquet / ORC / CSV 和写结果的代码对三种存储完全相同。

**落盘文件总在本地**：输出在本地时放在输出旁边的临时目录里，输出在 S3 / HDFS 时放系统临时目录（`TMPDIR`），用 `--spill-dir` 可以指定。大表比对前留够本地磁盘（约为两边数据解压后的大小，见[命令行参考](cli.md#fastcmp-diff)）。

## S3

```bash
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
fastcmp diff --left s3://lake/orders/dt=2026-12-18 --right s3://export/orders_20261218 \
  -o s3://audit/diff/orders_20261218 --s3-endpoint http://minio:9000 --s3-region us-east-1
```

**密钥**只从 AWS SDK 的默认来源读取，按顺序：

1. 环境变量 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`（临时凭证再加 `AWS_SESSION_TOKEN`）；
2. `~/.aws/credentials` 和 `~/.aws/config`（可用 `AWS_PROFILE` 选配置）；
3. EC2 实例角色、容器或 Kubernetes 的角色。

作业文件里写 `storage.s3.access_key`、`secret_key`、`session_token` 会直接报错，避免把密钥写进文件。

**地址**（S3 兼容服务需要）可以这样给：

- 命令行 `--s3-endpoint`，或作业文件 `storage.s3.endpoint`（两者都给时命令行优先；给了任何一个，就不再看下面两种）；
- 地址里的参数：`s3://桶/前缀?endpoint_override=minio:9000&scheme=http`；
- 环境变量 `AWS_ENDPOINT_URL`。

`--s3-endpoint` 写成 `http://...` 时用明文 HTTP，写成 `https://...` 时用 HTTPS；不写协议时由地址参数 `scheme=` 决定，默认 HTTPS。

**区域**：`--s3-region` 或 `storage.s3.region`（命令行优先），也可以写在地址参数 `?region=` 里；都没给时由 AWS SDK 决定（`AWS_REGION` 等）。

**注意**：

- S3 没有改名操作，结果直接写在输出前缀下，`_SUCCESS` 最后写。读 S3 上的结果要以 `_SUCCESS` 存在为准，见[结果怎样提交](output.md#结果怎样提交)。
- 读 Parquet 时每个文件的 footer 只取一次，打开文件时带上列表里已知的大小，省掉额外的请求。

## HDFS

```bash
export JAVA_HOME=/usr/lib/jvm/java-17 HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/etc/hadoop/conf
kinit etl@CORP.EXAMPLE                       # 集群开了 Kerberos 时
fastcmp diff --left hdfs://ns1/warehouse/orders/dt=2026-12-18 --right /data/export/orders.csv \
  -o hdfs://ns1/audit/diff/orders_20261218
```

HDFS 走 Arrow 的 HadoopFileSystem，底层是 Hadoop 官方的 libhdfs：在 fastcmp 进程里起一个 JVM，跑 Hadoop 自己的 Java 客户端。所以集群 `core-site.xml` / `hdfs-site.xml` 里的设置都和 Hadoop 客户端一样生效：Kerberos、NameNode HA、RPC 和数据传输加密、加密区（KMS）、ViewFs。

**运行机器需要**：

- JDK 或 JRE（`JAVA_HOME`）。
- Hadoop 客户端：设 `HADOOP_HOME`，或让 `hadoop` 命令在 PATH 里。fastcmp 用 `hadoop classpath --glob` 拼出 CLASSPATH，`HADOOP_CONF_DIR` 排在最前面。已经设好、并且含 `hadoop` 字样的 `CLASSPATH` 直接用；否则原来的 CLASSPATH 接在后面。
- `libhdfs.so`：一般在 `$HADOOP_HOME/lib/native/`，Arrow 自己会找；在别处时用 `ARROW_LIBHDFS_DIR` 指定目录。

不用 HDFS 时不需要 Java；fastcmp 本身不链接 libhdfs 和 JVM，用到 HDFS 时才加载。

**认证和用户**：

- 开了 Kerberos：先 `kinit`，或在作业文件里设 `storage.hdfs.kerberos_ticket_cache: /tmp/krb5cc_1000` 指定票据缓存。
- 没开 Kerberos：`--hdfs-user etl` 或 `storage.hdfs.user` 指定以哪个用户访问。

**其他 Hadoop 设置**写在 `storage.hdfs.conf`：

```yaml
storage:
  hdfs:
    conf:
      dfs.client.socket-timeout: "120000"
      dfs.replication: "2"
```

写文件的副本数默认用集群的 `dfs.replication`。

**连不上时**错误信息会提示检查 `HADOOP_CONF_DIR`、`JAVA_HOME` 和 Kerberos 票据。常见原因是没设 `HADOOP_CONF_DIR`（`hdfs:///` 找不到默认集群）或 Kerberos 票据过期。

## 输入目录的规则

不论哪种存储都一样：递归读目录下的文件，路径中以 `.` 或 `_` 开头的文件和目录跳过（`_SUCCESS`、`.crc`、`_temporary/`、`.hive-staging...`），格式按扩展名判断或用 `format` 指定。详见[命令行参考：输入](cli.md#输入)。

## 速度

本机实测（单机回环，数据在页缓存，2000 万行对 2000 万行，输入输出在同一种存储上）：本地 8.8～10.6 秒，S3 11.4～12.5 秒，HDFS 13.7～14.8 秒（含约 0.7 秒的 JVM 启动），结果完全一致。原始记录在仓库的 `results/remote_storage.txt`。

为什么 HDFS 用 Arrow 自带的 JNI 客户端而不是 libhdfs3、S3 有没有别的选择，见[存储接入的设计说明](storage_and_iceberg.md)。
