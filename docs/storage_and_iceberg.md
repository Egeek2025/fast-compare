# S3 / HDFS 接入方式的比较，以及 Iceberg C++ 库的评估（2026-12-19）

测量都在同一台 4 核 Xeon、15 GB 内存的机器上，服务端和客户端在一台机器上走回环，数据在页缓存里。所以数字反映的是客户端本身的开销，不是网络速度。原始数字见 `results/remote_storage.txt`。下文“实测”指在这台机器上跑过，“看源码”指读了对应版本的代码，“估计”是没跑过的推断。

## 1. HDFS：Arrow 的 HadoopFileSystem（官方 libhdfs）对 libhdfs3

| | Arrow HadoopFileSystem（libhdfs，JNI） | libhdfs3（ClickHouse 维护的分支） |
|---|---|---|
| 是什么 | Hadoop 官方的 C 接口，进程里起 JVM 跑 Hadoop 的 Java 客户端；Arrow 运行时 dlopen 加载 | 纯 C++ 重新实现的 HDFS RPC 和数据传输协议 |
| fastcmp 的构建成本 | 零：Arrow 自带（`ARROW_HDFS`，官方包和 pyarrow 轮子都已打开），程序不链接 JVM | 要自己编：protobuf、libxml2、libgsasl、krb5、uuid、boost 头文件、yasm（ISA-L）；本机 53 秒编完（实测），库 42 MB（带调试信息）。还要自己写一层 Arrow 文件系统适配（估计约 400 行，1～2 天，含测试） |
| 部署 | 每台机器要 JDK/JRE 和 Hadoop 客户端 jar（本机 Hadoop 3.4.1 的 common+hdfs 约 180 MB） | 只要一个 .so 和它的依赖库，配置写在 `LIBHDFS3_CONF` 指向的 xml 里 |
| Kerberos | 和 Hadoop 一致 | 支持（GSASL）（看源码） |
| NameNode HA | 和 Hadoop 一致；本机实测：配两个 NameNode、第一个连不上，自动切到第二个 | 支持 `dfs.nameservices` 和故障切换（看源码） |
| 传输加密 | `dfs.encrypt.data.transfer`、`dfs.data.transfer.protection`、`hadoop.rpc.protection=privacy` 全支持 | 源码里找不到这几项，也没有 SASL QOP 协商（看源码）：集群开了这些就连不上或读不了 |
| 加密区（KMS）、ViewFs、RBF、Observer 读 | 支持 | 没有（看源码） |
| 维护 | 随 Hadoop 发布 | 原 Apache/Pivotal 版本已停；ClickHouse 分支仍在提交（最近一次 2026-12-09），但只为 ClickHouse 自己的需要，没有正式发布版本 |
| 顺序读吞吐（实测，4 MB 读） | 单线程 1404～1469 MB/s，4 线程 1967～2251 MB/s | 单线程 2261～2493 MB/s，4 线程 3788～4134 MB/s |
| 连接时间、内存（实测） | 0.64～0.89 秒（JVM 启动），峰值 151 MB | 不到 0.01 秒，11 MB |
| Parquet 解码后（实测） | 两边 1.41 GB 全部解码 2.5～2.8 秒，本地盘 2.9～3.9 秒 | 没法直接接 Arrow：把 libhdfs3 冒充 libhdfs.so 给 Arrow 用会报错（工作目录格式不同），而且 Arrow 仍要求能加载 libjvm.so |

结论：选 Arrow 自带的 HadoopFileSystem。

- libhdfs3 的原始读速度快约 1.7～1.9 倍，但 fastcmp 的瓶颈在 Parquet 解码和哈希：同样的数据从 HDFS 读并解码只要 2.5～2.8 秒，和本地盘一样快，客户端快一点在整体上看不出来。
- 线路加密和加密区是很多生产集群的硬要求，libhdfs3 缺这一块就意味着在这些集群上根本用不了，而这个问题只有拿到集群实测才会暴露。
- 代价是运行机器要有 Java 和 Hadoop 客户端。跑比对的机器通常是集群的客户端节点，本来就有。
- 如果以后遇到没有 Java、集群也没开加密的环境，可以再加一个 libhdfs3 后端（编译开关控制），工作量估计 1～2 天。

还有一个选择是 Hadoop 自带的 libhdfs++（`lib/native/libhdfspp.so`，纯 C++）。据我了解它以读为主，写入支持不完整，Arrow 也不支持它，不适合这里还要写结果的需求（只确认了库文件存在，这一点没核实、没实测）。

## 2. S3：Arrow 的 S3FileSystem

- 实测：在 SeaweedFS 的 S3 接口上（MinIO 镜像在这里拉不到），两边 1.41 GB Parquet 全部解码 3.1～3.4 秒，本地盘 2.9～3.9 秒；fastcmp 2000 万行对 2000 万行、输入输出都在 S3 上 11.4～12.5 秒，本地 8.8～10.6 秒。
- Arrow 的顺序流读法每次读调用发一个带范围的 GET，4 MB 一读时单线程只有 364～456 MB/s，16 MB 一读到 872 MB/s；boto3 单线程 1571～1617 MB/s。fastcmp 读 Parquet 用的是合并后的并发范围读（`pre_buffer`），不走这条慢路；CSV 走流读，以后如果 CSV 在 S3 上慢，可以加大读块。
- 其他选择：直接用 AWS SDK C++（Arrow 底下就是它，自己写等于重复造轮子）；Apache OpenDAL 的 C++ 绑定（还不成熟，也没有 Arrow 文件系统接口）；ClickHouse 那样自己写 HTTP 客户端（工作量大）。都没有比 Arrow 自带更合适的理由，没有逐个实测。
- 用 Arrow 的另一个好处：S3、HDFS、本地是同一个接口，读文件、写结果的代码一行都不用分支。

## 3. Iceberg C++ 库（iceberg-cpp）的成本和收益

### 现状（看 v0.5.0 源码，2026-12-14 发布；main 到 2026-12-17）

- **Hive Metastore 目录还不能用**：`HiveCatalog` 的每个方法都返回“not yet implemented”，Thrift 客户端、HMS 地址解析、Iceberg 与 Hive 的 schema 转换已经进来，正在逐步补，默认编译选项是关的（`ICEBERG_BUILD_HIVE=OFF`）。REST 和 SQL 目录可用。
- **读**：Parquet 和 Avro 数据文件；位置删除、等值删除、删除向量都会在扫描时应用（`DeleteFilter`），支持按快照读、增量扫描、并行扫描。**ORC 数据文件不支持**（读写都返回 not implemented）。
- **写**：数据文件、位置/等值删除文件，以及 append、overwrite、row delta、replace partitions 等提交操作，但提交要经过目录，Hive 目录不能用就提交不到 HMS 管的表。
- **存储**：本地和 S3；有一个基于 Arrow 文件系统的通用 FileIO（内部头文件），所以 HDFS 可以借我们已经有的 Arrow HadoopFileSystem 接上，但不是公开接口。
- **工具链**：库本身要 C++23（GCC 14+ / Clang 18+）。新增 `ICEBERG_CXX20_COMPAT` 可以让调用方用 C++20 头文件，fastcmp 不用升级，但编库的机器仍要 GCC 14。
- **Arrow**：自带模式会静态编一份 Arrow 26.0.1；这一版已打开 zstd（之前 0.4.0 缺 zstd 的问题修了），但仍然关了 SIMD（`ARROW_SIMD_LEVEL NONE`），之前实测写 Parquet 慢约 30% 应该就是这个原因。也可以用系统的 Arrow，但版本要对上 26.0.1，并需要 Arrow 的 CMake 包（pyarrow 轮子里没有）。fastcmp 动态链接系统 Arrow，同一个进程里不能再静态带一份，所以只能用系统 Arrow 模式。

### 引入的成本

| 项 | 估计 |
|---|---|
| 构建 | 编库的机器要装 GCC 14；0.4.0 时实测全量编译约 8 分钟（4 核），依赖要能下载或预先放好；0.5.0 没重编 |
| 依赖 | nanoarrow、avro-cpp、spdlog、zstd、curl（REST）、Thrift（Hive），加上要锁死 Arrow 版本 |
| Hive 目录 | 等上游补完，或者自己写：从 HMS 取表的 `metadata_location` 只需一个 Thrift 调用，读表够用，约 1～2 天；完整的提交（锁、并发检查）不建议自己做 |
| ORC | 你们的 Hive 表如果是 ORC，iceberg-cpp 目前读不了，要上游支持或自己补（工作量大） |
| HDFS | 用内部的 Arrow FileIO 接到我们的 HadoopFileSystem，约半天，但依赖非公开接口 |
| 接入 fastcmp | 把扫描结果的 Arrow 批送进现有流程，约 1～2 天；加测试 |

### 收益

- **按快照读**：比对时钉住快照，两边数据在比对过程中不会变；还能直接比“同一张表的两个快照”（今天对昨天）。
- **正确处理删除**：merge-on-read 的表（Spark 写的位置删除、等值删除、删除向量）只读数据文件会多出已删除的行，必须应用删除，自己写容易出错。
- **按分区和列统计裁剪**：只比某几个分区时少读很多数据。
- **写回 Iceberg**：结果直接成为一张 Iceberg 表，方便查询；但要靠目录提交，HMS 目录不能用之前做不了。

### 建议

现在不引入。理由：你们用的 Hive Metastore 目录在最新版里还是空壳，ORC 也读不了，引入后既要 GCC 14、又要锁 Arrow 版本，却还读不了你们的表。

替代办法：

1. 要比对 Iceberg 表时先走已经合并的 Spark + nkdiff 路线：Spark 原生支持 Hive 目录、快照、各种删除和 ORC，这条路线已经测过 1 亿行。
2. 只有追加写入、没有删除文件的 Iceberg 表（copy-on-write），可以直接把 fastcmp 指向表的数据目录或某个分区目录。但这样会把已被新快照替换掉、还没清理的旧文件也读进来，只有确认没做过覆盖和合并时才可靠，这点要在使用说明里写清楚。
3. 盯着上游的 Hive 目录工作，等 `HiveCatalog` 能 `LoadTable` 后再评估，那时主要成本只剩工具链和 Arrow 版本。如果在那之前就需要，可以先自己写“从 HMS 取 metadata_location + 只读扫描”这一小块（约 3～4 天，含 HDFS 接入和测试），前提是表是 Parquet。
