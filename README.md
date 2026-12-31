# fast-compare：无主键大表的差异比对（核心库 nkdiff + 命令行工具 fastcmp）

**使用手册（安装、全部参数、作业文件字段、输出格式）：<https://egeek2025.github.io/fast-compare/>**

两张结构相同、没有主键、允许完全重复行的表，算出“左表净多出哪些行、各多几份”和“右表净多出哪些行、各多几份”。
实现了设计里的阶段一到三，阶段四提供可插拔的输出接口（内存、CSV、列式分批），不绑定任何引擎。

## 核心库的分层（核心库本身只需 C++17，命令行工具用 C++20）

* 主流列式引擎（ClickHouse、Doris、StarRocks、DuckDB、Velox）都是 C++，以后做成 UDF、聚合函数或扩展时可以直接链接；Spark 可以通过 JNI + Arrow 调用。
* 不依赖任何第三方库（哈希自己实现，测试框架自带），方便嵌入。
* 输入是**零拷贝的列式批视图**（`Batch` / `Column`）：定长列是值数组，字符串是 offsets + data（Arrow 布局），NULL 用每行一个字节的 null map（ClickHouse 布局；Arrow 位图在批级展开一次即可）。
* 阶段一、二的统计量全部可交换、可结合（count、xor、和），所以可以按分片/线程/节点各自算再合并，正好对应引擎里的 partial/final 聚合。

```
include/nkdiff/
  types.h        列式批视图、Schema、测试和输出用的 OwnedBatch
  hash.h         阶段一：整行哈希（按列、无拼接、可向量化）
  encode.h       规范化行编码：阶段三精确比对用，也是交给输出接口的格式
  fingerprint.h  阶段二：分桶与四项桶指纹、剪枝
  cancel.h       阶段三：桶内多重集抵消（按哈希 + 行字节精确比对）
  sink.h         阶段四接口：DiffSink + MemorySink / CsvSink / ColumnarSink / CountingSink
  diff.h         两遍流程 diff_tables()：先比桶指纹、只重读不一致的桶（差异少时用），以及只算指纹的 fingerprint_table()
  spill_diff.h   单遍流程 SpillDiff：只读一遍，按哈希分区落盘（或放内存），再逐分区精确抵消（差异多或数据只能读一遍时用）
  keyed_diff.h   按行身份比对 KeyedDiff：按主键（或没有主键时按整行 / 整行减排除列）配对，输出新增、修改（含改了哪些列）、删除
  report.h       KeyedDiff 统计的分析报告：JSON 和中文 Markdown，含变化率、各列变化、主键质量、存储估算
src/             对应实现
tests/           单元测试（26 + 8 个用例）、fastcmp 端到端测试 e2e.py / e2e_delta.py，以及 S3/HDFS 上的端到端测试 e2e_remote.py
docs/            S3/HDFS 接入方式的比较、Iceberg C++ 库的评估、按行身份比对和分析报告（delta_and_report.md）
bench/           生成数据的基准测试
results/         本机跑出的基准结果原文
spark/           Spark 集成：按行哈希 shuffle 后在每个分区里用 JNI 调 nkdiff，见 spark/README.md
```

构建与运行：

```
cmake -S . -B build && cmake --build build -j
./build/nkdiff_tests
./build/nkdiff_bench 10000000 4 100 --baseline   # 每边行数 线程数 变更ppm
```

## 对原设计做的几处修正

### 1. 行哈希的编码：NULL、空串、类型、列顺序

* 每列有自己的种子（全局种子 + 列号 + 类型），所以 `(a,b)` 和 `(b,a)` 不同，`("ab","c")` 和 `("a","bc")` 也不同（不做字符串拼接）。
* NULL 用和“有值”不同的运算并入行哈希（旋转 + 加 NULL 种子，而不是异或值的哈希），所以不存在某个固定取值恰好和 NULL 撞上的情况。NULL、0、空串、字符串 `'NULL'` 互不相同（有测试）。
* 字符串把长度并入初始状态，`''` 与 NULL、`'ab'` 与 `'ab\0'` 都不同。
* 浮点默认把 `-0.0` 视为 `0.0`、所有 NaN 视为同一个（`HashOptions::normalize_float`，可关）。精确比对用的行编码做同样的规范化，所以输出里 `-0.0` 会显示成 `0.0`。
* 定长列是无分支循环，GCC 在 `-march=native` 下已自动向量化（检查过汇编里有 `vpmullq`）。字符串列是标量循环。

### 2. COUNT + XOR 的盲区，改成四项指纹

XOR 会把成对的相同哈希抵消掉。例如左表 `{A, A}`、右表 `{B, B}`：两边行数相同、XOR 都是 0，原设计会把这个桶剪掉，漏报全部差异。测试 `xor_blind_spot_is_caught_by_sums` 复现了这一点（用原来的 COUNT+XOR 确实输出为空）。

现在每个桶保存四项：`count`、`xor`（保留以兼容原设计）、`sum`（哈希之和 mod 2^64）、`msum`（另一个混合后的哈希之和 mod 素数 2^61−1）。
第二个和取素数模，是因为在 mod 2^64 下，如果某行的重复次数变化恰好是 2 的幂，差值可能落在被溢出掉的高位里；素数模没有这个问题（测试 `mod_prime_sum_catches_power_of_two_count_change`）。

### 3. 哈希碰撞

* **阶段三是精确的**：内存哈希表里只有“64 位哈希相同且规范化行字节完全相同”才算同一行；哈希相同但内容不同的行分开存放，并计入 `hash_collisions`。测试里把哈希截到 4 位强制大量碰撞，结果仍与参考实现完全一致。
* **阶段二剪枝是概率性的**：只有当某个左表独有行和某个右表独有行的 64 位整行哈希完全相同、又恰好落在同一桶里互相抵消时，才可能漏报。差异行数为 d 时，这个概率大约是 d²/2^64（d = 1 万时约 5×10⁻¹²）。指纹和本身的偶然相等还要再乘上约 2^-125。
* 哈希不是密码学哈希。如果担心有人针对性构造碰撞，每次运行换一个随机种子（`HashOptions::seed`）。

### 4. 桶的数量要随差异量放大

差异行随机分布时，大约有 d 个桶会不一致，所以进入阶段三的数据比例约为 d / 2^B。原设计的 4096 个桶在差异只有一千多行时就已经有 26% 的桶不一致，达不到“跳过 99%”。本库默认 B = 16（65536 桶），建议 2^B 至少是预期差异行数的 30～50 倍。B 越大，阶段一往桶统计里散写的内存越大（每桶每边 32 字节），B = 20 时阶段一明显变慢。

### 5. 阶段三的内存与多轮扫描

阶段三先把不一致桶的行追加写入各桶的缓冲区（顺序写），再逐桶抵消：每个桶单独建一个只为该桶大小准备的开放寻址表，处理时能留在 L2/L3 里，桶之间多线程并行。
`memory_budget_bytes` 按桶的行数估算内存，把不一致的桶分成若干轮，每轮重新扫描一次两张表。差异很多（比如 1%）时几乎所有桶都不一致，这时本方法退化成一次分区化的全量多重集差集，仍比朴素全表哈希快，但优势变小。

### 6. 第二遍扫描

阶段三需要真实行值，所以要再扫一遍两张表，只保留不一致桶的行。`reuse_stage1_hashes = true` 时复用第一遍的哈希（每行 8 字节），省掉重新计算，但要求数据源 rewind 后按完全相同的顺序回放相同的批。在引擎里，第二遍更合适的做法是把 `bucket IN (...)` 作为过滤条件下推。

## 测试

`./build/nkdiff_tests`：26 个用例、696 项检查全部通过；ASan + UBSan 构建下也全部通过。覆盖：

* NULL / 空串 / 0 / 字符串 `'NULL'` 互不相同；列顺序、字符串边界、字符串长度
* 浮点 `-0.0` 与 NaN 的规范化；分批方式不影响哈希；行编码可还原
* XOR 盲区；2 的幂次重复数变化；指纹合并与一次算出的结果相同
* 两表内容相同但顺序不同且有重复 → 无差异、阶段三不扫描
* 重复次数变化（左 3 份 A、右 1 份 A → 左表多 2 份 A）
* UPDATE = 删旧行 + 插新行；只改了多份重复中的一份
* NULL 变化；强制哈希碰撞下仍精确
* 60 组随机数据（小值域、大量重复，随机删、改、插、加重复，随机桶位数、分区数、线程数、内存预算）与 `std::map` 参考实现逐行比对
* 内存预算很小时自动分多轮；CSV 与列式输出格式
* 单遍流程 SpillDiff：40 组随机数据（1 到 256 个分区、落盘和内存两种、1 到 4 个并发喂数器）与参考实现逐行比对；强制哈希碰撞；每个分区一个输出对象；两边一致和空输入；误用（分区数不是 2 的幂、喂数器没关就 finish、finish 两次）会报错

## 基准测试（本机：4 核 Xeon 2.1GHz、AVX-512、15 GB 内存，数据在内存中）

8 列（3 个 INT64、INT32、FLOAT64、BOOL、2 个字符串），约 1% 完全重复行，5～10% NULL，右表行顺序打乱。原文在 `results/`。

| 场景 | 线程 | 总耗时 | 阶段一+二 | 阶段三 | 进入阶段三的数据 |
|---|---|---|---|---|---|
| 每边 1000 万行，约 1260 行差异，B=16 | 1 | 2.41 s | 1.15 s | 1.26 s | 1.9% |
| 同上 | 4 | 0.70 s | 0.33 s | 0.37 s | 1.9% |
| 同上，复用第一遍哈希 | 4 | 0.42 s | 0.33 s | 0.09 s | 1.9% |
| 同上，B=12（原设计 4096 桶） | 4 | 1.06 s | 0.29 s | 0.77 s | 26.4% |
| 每边 1000 万行，1% 变更（约 12.5 万行差异），B=16 | 1 | 11.48 s | 1.17 s | 10.32 s | 85% |
| 同上 | 4 | 3.60 s | 0.32 s | 3.28 s | 85% |
| 同上，B=20 | 4 | 1.74 s | 0.63 s | 1.11 s | 12% |
| 每边 3000 万行，约 3750 行差异，B=16 | 4 | 2.13 s | 0.86 s | 1.26 s | 5.5% |
| 同上，复用第一遍哈希 | 4 | 1.51 s | 0.94 s | 0.57 s | 5.5% |

* 两个 1000 万行场景的结果都和朴素精确算法逐项一致（`--baseline`）；3000 万行场景和变更日志一致，没有跑朴素算法对照。
* 对照：朴素的全表精确哈希表差集（单线程），每边 1000 万行要 15～16 s，并且要把约 1000 万个不同行全部放进内存。本库单线程在差异少时是 2.4 s，差异 1% 时是 11.5 s，优势随差异量变大而缩小。
* 阶段一纯哈希：单线程约 2000 万行/秒、2 GB/s 列式数据。
* 按线性外推，每边 1 亿行、4 线程，阶段一+二约 3 s（不含读盘和解压，实际瓶颈通常在 I/O）。

### 单遍比对接口 SpillDiff（spill_diff.h）

fastcmp 的主流程就在这个接口里，引擎里的比对函数（Doris、ClickHouse 等）也用它，只是数据来源和输出换成引擎自己的。不依赖 Arrow。

```cpp
nkdiff::SpillDiffOptions opt;
opt.spill_dir = "/fast/tmp";   // 留空则分区放在内存里
opt.partitions = nkdiff::suggest_partitions(estimated_bytes, 8ULL << 30, threads);
nkdiff::SpillDiff d(schema, opt);

// 每个线程一个喂数器，可以并发
auto f = d.feeder();
f.add(nkdiff::Side::LeftExtra, left_batch);    // 左表的一批
f.add(nkdiff::Side::RightExtra, right_batch);  // 右表的一批
f.close();

// 全部喂完后：一个输出对象（调用串行），或者每个分区一个（并行）
nkdiff::SpillDiffStats st = d.finish([&](int partition) { return make_my_sink(partition); });
```

抵消时每个分区读回后，先按哈希的下几位重新分成约 512 KB 的小块（可用 `sub_partition_bytes` 调），逐块建哈希表抵消，这样表和行数据都在 CPU 缓存里；差异行也按块顺序交给输出。每个线程的大缓冲区不清零、跨分区复用。1 亿行时抵消加写出快约 28%，代价是每个线程多一份分区大小的内存（实测峰值从 1.9 GB 到 2.1 GB）。

落盘文件可以用 LZ4 压缩（`compression = SpillCompression::LZ4`，fastcmp 用 `--spill-compression lz4`，默认关闭）：落盘约减半（1 亿行 21.6 GB 降到 10.6 GB），但多用约 24% 的 CPU，4 核机器上慢约 16%。本地盘紧张，或核数多、磁盘是瓶颈时再打开。LZ4 源码在 `third_party/lz4`（BSD 2-Clause），不需要系统库。

输出对象实现 `DiffSink`：`begin()`、`reserve(行数)`、每个差异行一次 `on_row(侧, 份数, 编码后的行)`、`finish()`。编码后的行可以用 `decode_row()` 还原，也可以像 fastcmp 那样直接解码进自己的列缓冲。

## fastcmp 命令行工具（第一期）

`fastcmp diff` 比对两个目录或文件（Parquet、ORC、CSV/DSV），写出结果表：源表的字段（类型和源表相同），加上 `fc_op`（I / U / D）、`fc_side`（left / right）、`fc_count`（份数）、`fc_changed`（U 行改了哪些列），格式是 Parquet 或 ORC（`--format orc`）。给 `--key` 时按主键配对，能得出修改 U；不给时按整行比，只有 I 和 D。输入和输出可以是本地路径、`s3://` 或 `hdfs://`，两边可以在不同的存储上（见下面“读写 S3 和 HDFS”）。不给主键时同样的行出现几次就比几次（多重集）。只读一遍数据：读的同时按行哈希分区落盘，再逐个分区抵消，剩下的就是差异。

```
fastcmp diff --left /data/a --right /data/b -o /data/diff_ab \
  --ignore etl_time --case-insensitive
```

退出码：0 表示两边一致，1 表示有差异，2 表示出错（出错时不留下半成品输出）。

输出目录：

- `data/part-NNNNN.parquet`：结果表。源表的列在前，后面是 `fc_op`、`fc_side`、`fc_count`、`fc_changed`。
- `stats/part-00000.parquet`：统计表，一次运行一行：两边行数、I/U/D 数、未变行数、每列改了多少行。
- `create_table.sql`：结果表、统计表的 Hive 建表语句。`--hive-partition dt=20261231` 时建分区表、这次的结果加成一个分区；`--beeline jdbc:hive2://...` 时比对完直接用 beeline 执行。
- `report.md`、`report.json`：分析报告。
- `summary.json`：行数、增删改行数、各阶段耗时、输入文件清单（大小和修改时间）、所用选项、跳过的列。
- `schema.json`：每列两侧的原始类型、统一后的比对类型和规则。
- `_SUCCESS`：写完的标记。先写到同级的临时目录，完成后一次改名，所以看到目录就说明结果完整。

输出编码：第一个写出的文件抽样最多 65,536 行，不同值超过一半的列（如订单号、时间戳）不用字典编码，所有文件共用这个结果，写进 `summary.json` 的 `output.dictionary_off`。1 亿行时抵消加写出快约 7%，文件略小。`--dictionary-off a,b`、`--dictionary-on c` 手动指定，优先于抽样；`--no-auto-dictionary` 关掉抽样。

输出格式：`--format parquet`（默认）或 `--format orc`。两边类型相同的列按源表的类型写（`int32`、`decimal(10,2)`、时间戳的单位和时区都不变），两边不同的列按比较类型写，`schema.json` 的 `written_as` 记着每列写成了什么。

给 Hive 3 读：加 `--compat hive3`（或 YAML 里 `output: {compat: hive3}`），Parquet 和 ORC 都适用。Hive 3.1 自带 parquet-mr 1.10 和 ORC 1.5，常见的 Hadoop 构建没有 zstd 本地库，读 zstd 的 Parquet 会报 `Can not read value at 0 in block -1`；ORC 1.5 不认 zstd，也不认带时区的时间戳。兼容模式改用 snappy 压缩（显式写了 `--compression` 则以它为准，并提示风险）；Parquet 时间戳写成 INT96，并在文件尾写 `writer.time.zone=UTC`，否则 Hive 会按集群时区把时间平移（台北差 8 小时）；ORC 里带时区的时间戳写成 UTC 时间。代价是 Parquet 文件比 zstd 大约 50%。`tests/hive3/run.sh` 用 hive-exec 3.1.3 自己的 Parquet 和 ORC 读取代码检查输出，需要 Java 和 Maven。

常用选项：`--compare a,b,c` 只比这些列；`--ignore` 排除非业务列；`--rename right.ORDER_ID=order_id`；`--by-position` 按列位置配对；`--trim-strings`、`--empty-as-null`；`--left-delimiter '|'`、`--right-delimiter '\x01'`；`--memory 8GB` 决定分区数；`--spill-dir` 指定落盘目录；`--overwrite`。复杂的比对可以写成 YAML，用 `--config job.yaml`，样例见 `app/example.yaml`。

类型统一的规则（详见 `schema.json` 的 `rule`）：

- 整数不同宽度按 int64 比；整数和小数按 float64 比；decimal 不同精度按值比（1.20 等于 1.2000）。
- 时间戳统一到更细的单位，带时区的按 UTC 时刻比；不带时区的默认按 UTC 解释。
- 浮点按值精确比较，-0.0 等于 0.0，NaN 等于 NaN。
- 一边是 CSV 时，按另一边的类型解析 CSV；两边都是 CSV 时按文本比（`1.0` 和 `1` 不同），`--csv-typed` 可改成按类型比。
- CSV 里不加引号的空字段和 `\N` 是 NULL，加引号的 `""` 是空串（Spark、pyarrow、DuckDB 写出的 CSV 都是这样）。Hive 文本表在 YAML 里设 `strings_can_be_null: false`，这时只有 `\N` 是 NULL。
- 嵌套类型（list、struct、map）不比，记在 `summary.json` 的 `columns_skipped`。

### 按主键比对和分析报告：fastcmp diff --key / analyze

`fastcmp diff --key id`（可复合；`fastcmp delta` 是同一个命令的旧名字）按主键比两天的快照，输出新增 I、修改 U（`fc_changed` 列出改了的列）、删除 D（带旧行的值，`--key-only-deletes` 时只带主键）；没有主键时按整行、或整行减去 `--exclude` 的列来认定同一行，结果是按份数的新增和删除。`--exclude` 的列不参与比较但照样输出，`--ignore` / `--exclude` 都支持 `plat_*` 这样的通配。主键重复时 `--on-duplicate fail | separate | multiset`。

`fastcmp analyze` 只出报告（`report.md` 中文、`report.json`）：增删改的行数和比例、每列改动多少、只改一列的行、主键是否唯一、主键含 NULL、可选按列分组（如 `--group-by create_time:month`）、按“检查点 + 每日变更”估算 10 年省多少存储和建议的检查点间隔。用 YAML 的 `tables:` 可以一次评估多张表、每张表多对日期，并生成按可省存储排序的汇总。

```
fastcmp diff    --left hdfs:///ods.db/t/ds=2026-12-18 --right hdfs:///ods.db/t/ds=2026-12-19 \
                --key id --exclude 'etl_time,plat_*' --compat hive3 -o hdfs:///audit/t_diff/dt=20261219 \
                --table audit.t_diff --hive-partition dt=20261219 --beeline 'jdbc:hive2://hs2:10000/audit'
fastcmp analyze --left ... --right ... --key id --exclude 'etl_time,plat_*' --group-by create_time:month
fastcmp analyze -c tables.yaml -o /reports/2026-12
```

删除的表示、没有主键时怎样用变更重建某一天、报告各项的含义、多表作业的写法、Spark 上的用法和速度，见 [docs/delta_and_report.md](docs/delta_and_report.md)。

### 读写 S3 和 HDFS

`--left`、`--right`、`-o` 都可以写成本地路径、`s3://桶/前缀` 或 `hdfs://...`，可以混用（比如左边 HDFS、右边 S3、结果写本地）。读写都走 Arrow 的文件系统层，读 Parquet/ORC/CSV 和写结果的代码对三种存储完全相同；核心库 nkdiff 不依赖 Arrow，也不知道存储在哪。落盘文件总在本地：输出在本地时放在输出旁边，输出在 S3/HDFS 时放系统临时目录，`--spill-dir` 可以指定。

```
# S3（或 MinIO 等兼容服务）
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
fastcmp diff --left s3://lake/orders/dt=2026-12-18 --right s3://export/orders_20261218 \
  -o s3://audit/diff/orders_20261218 --s3-endpoint http://minio:9000 --s3-region us-east-1

# HDFS（含 HA：hdfs://nameservice/...；hdfs:///path 用 core-site.xml 的 fs.defaultFS）
export HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/etc/hadoop/conf JAVA_HOME=/usr/lib/jvm/java-17
kinit etl@CORP.EXAMPLE                       # 集群开了 Kerberos 时
fastcmp diff --left hdfs://ns1/warehouse/orders/dt=2026-12-18 --right /data/export/orders.csv \
  -o hdfs://ns1/audit/diff/orders_20261218
```

- **S3**：Arrow 的 S3FileSystem（AWS SDK C++）。密钥只从 AWS 的默认来源取：环境变量、`~/.aws/credentials`、实例或容器角色；作业文件里写 `access_key` 会直接报错。地址可以用 `--s3-endpoint`、YAML 的 `storage.s3.endpoint`、环境变量 `AWS_ENDPOINT_URL`，或 URI 参数 `?endpoint_override=host:port&scheme=http`。`s3a://` 当作 `s3://`。
- **HDFS**：Arrow 的 HadoopFileSystem，底层是 Hadoop 官方的 libhdfs（在进程里起一个 JVM 跑 Hadoop 的 Java 客户端）。所以 Kerberos、NameNode HA、RPC 和数据传输加密、加密区（KMS）、ViewFs 都按集群的 `core-site.xml` / `hdfs-site.xml` 生效，和 Hadoop 自己的客户端一致。运行机器需要 JDK/JRE 和 Hadoop 客户端：设 `HADOOP_HOME`（或 `hadoop` 在 PATH 里），fastcmp 会自己用 `hadoop classpath --glob` 拼出 CLASSPATH（`HADOOP_CONF_DIR` 排在最前）；`ARROW_LIBHDFS_DIR` 可指定 libhdfs.so 的位置。不用 HDFS 时不需要 Java，程序本身也不链接 libhdfs 和 JVM（Arrow 运行时才加载）。写文件的副本数用集群的 `dfs.replication`。YAML 里 `storage.hdfs.user`、`kerberos_ticket_cache`、`conf`（任意 Hadoop 设置）。
- **结果的提交方式**：本地和 HDFS 先写到同级的 `<输出>.tmp-<id>`，完成后一次改名，输出目录要么是完整结果、要么保持原样（和以前一样）。S3 没有改名操作，直接写在输出前缀下，`_SUCCESS` 最后写；`--overwrite` 时先删旧的 `_SUCCESS` 再删旧文件，所以读 S3 上的结果要以 `_SUCCESS` 为准。任何一种存储，失败的运行都会删掉自己写的东西。
- 输入目录下以 `.` 或 `_` 开头的文件和目录（`_SUCCESS`、`.crc`、`_temporary/`）会被跳过。
- 读 Parquet 时每个文件的 footer 只取一次（列出工作单元时并行读取，之后每个行组直接复用），打开文件时带上列表里已知的大小，省掉 S3 上的额外请求。

本机实测（单机回环，数据在页缓存，原文见 `results/remote_storage.txt`）：2000 万行对 2000 万行，输入输出在同一种存储上，本地 8.8～10.6 秒，S3 11.4～12.5 秒，HDFS 13.7～14.8 秒（含约 0.7 秒的 JVM 启动），结果完全一致。为什么 HDFS 选 Arrow 自带的 JNI 客户端而不是 libhdfs3、S3 有没有别的选择，见 `docs/storage_and_iceberg.md`。

### 下载和构建

[Releases](https://github.com/Egeek2025/fast-compare/releases) 里有 el7、el8、el9 的 x86_64 和 aarch64 可执行包，自带 Arrow 库，解压即可运行 `bin/fastcmp`；还有同时带两种架构 JNI 库的 Spark jar。

自己构建需要 C++20 编译器（GCC 10+ 或 Clang 14+）、CMake 3.16+、Arrow C++（含 Parquet、compute、ORC；要读写 S3 和 HDFS 时需打开 `ARROW_S3`、`ARROW_HDFS`）、yaml-cpp、CLI11、nlohmann-json。最快的办法：

```
scripts/deps.sh --prefix ~/fc-deps      # Arrow 取自 pyarrow wheel，其余从固定版本编译
scripts/build.sh --deps ~/fc-deps       # 编译、单元测试、冒烟测试
scripts/el-build.sh el8                 # 或者：在容器里构建、测试并打出 el8 发布包
```

已装好 Arrow 等依赖时直接 `cmake -S . -B build && cmake --build build -j`。只编核心库加 `-DFASTCMP_BUILD_APP=OFF`，不需要任何依赖。各发行版的依赖、ARM64、可移植构建、Spark JNI、CI 和发布流程见 [docs/build.md](docs/build.md)。

### 测试

- `tests/e2e.py`：18 个端到端场景，每个都用 DuckDB 的 `EXCEPT ALL` 逐行核对：各种类型和边界值（NULL、空串、NaN、-0.0、decimal 精度、时间戳单位和时区、重复行）、20 万行随机数据配不同分区数和线程数、Parquet 对 CSV、CSV 对 CSV、ORC 对 Parquet、两边一致、列选项、字符串选项、嵌套列、覆盖输出、错误输入、YAML、CSV 的 NULL 约定、输出编码、Hive 3 兼容、ORC 输出、保持源表类型、所有数字类型的取值（0、正负、最大最小、NULL）原样写出。在 AddressSanitizer 和 UBSan 下也全部通过。

```
python tests/e2e.py --bin build/fastcmp
```

- `tests/e2e_delta.py`：`fastcmp diff --key` / `analyze` 的 10 个场景，用 DuckDB 核对：有主键时和按主键 `FULL OUTER JOIN`（NULL 主键也配对）逐行比，包括每行改了哪些列；没有主键（整行、整行减排除列）时和 `EXCEPT ALL` 比；每个场景都用旧快照加变更重建新快照，必须完全一致；还有删除带旧值、三种主键重复处理、按月分组、多表汇总、错误参数、Hive 3 兼容，以及结果表的列、统计表、分区建表语句和 beeline 调用（用替身 beeline 核对参数和语句）。`tests/test_keyed.cpp` 是核心库 KeyedDiff 的单元测试（随机数据对照参考实现、强制哈希碰撞、落盘和 LZ4）。

```
python tests/e2e_delta.py --bin build/fastcmp
```

- `tests/e2e_remote.py`：S3 和 HDFS 上的 10 个场景，同样用 DuckDB 逐行核对：S3 上的 Parquet 对 Parquet、ORC 对 `.csv.gz`（地址取自 `AWS_ENDPOINT_URL`）、跳过 `_SUCCESS`/`.crc`/`_temporary`、覆盖和失败后不留残余、作业文件里写密钥会报错；HDFS 上的读写和原子覆盖、HDFS 对 S3 输出到本地、NameNode HA（配置两个 NameNode、第一个连不上，客户端自动切到第二个）、失败不留残余；不支持的地址。没配 S3 或 HDFS 时对应的场景跳过。

```
FASTCMP_S3_ENDPOINT=http://127.0.0.1:8333 FASTCMP_S3_BUCKET=bench AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
FASTCMP_HDFS=hdfs://localhost:9000 HADOOP_HOME=... HADOOP_CONF_DIR=... JAVA_HOME=... \
python tests/e2e_remote.py --bin build/fastcmp
```

### 速度（2000 万行对 2000 万行，60% 的行有改动，4 核，数据已在页缓存）

| 输入 | 读取+哈希+落盘 | 抵消+写出 | 合计 | 峰值内存 |
|---|---|---|---|---|
| Parquet 对 Parquet | 4.3 秒 | 5.7 秒 | 9.8 秒 | 1.9 GB |
| ORC 对 ORC | 3.2 秒 | 8.2 秒 | 11.4 秒 | 1.1 GB |
| CSV 对 CSV（按文本） | 6.8 秒 | 9.5 秒 | 16.4 秒 | |
| Parquet 对 CSV | 5.2 秒 | 8.5 秒 | 13.7 秒 | |
| 同一份数据 Parquet 对 CSV（一致） | 5.3 秒 | 3.1 秒 | 8.4 秒 | |

两边各多出 11,994,499 行，和原型、DuckDB 的结果一致；输出 zstd 压缩 32 个文件，共 542 MB。冷启动时（数据不在页缓存）读取受磁盘速度限制，这台机器上 ORC 读取要 25 秒。

## 第四阶段和接入引擎的待定问题

1. 跑在哪个引擎上，两张表是否在同一个系统里。如果在同一引擎，阶段一、二最好直接在引擎里做聚合（需要把同一个哈希函数做成 UDF），库只负责比对指纹和阶段三；如果跨系统（比如 MySQL 对 Hive），要先定类型对齐规则。
2. 更多类型和比较语义：DECIMAL(>18)、带时区的时间戳、CHAR 尾部空格、排序规则（是否按字节比较）、数组/JSON 等。
3. 审计结果表的结构：已定为原表所有列 + `fc_op`、`fc_side`、`fc_count`、`fc_changed`，分区和重跑覆盖由 `--hive-partition` 处理，运行批次号和时间在统计表里。
4. “服务端直写”的方式：由库把结果批量写回（`ColumnarSink` 已按块输出），还是只把差异行的哈希和份数交给引擎，由引擎执行 `INSERT ... SELECT`，数据不离开服务端。
5. 两遍扫描之间数据必须不变：需要快照、时间旅行读，或比对期间冻结写入。
6. 预期的差异量级：决定桶位数，以及差异很大时阶段三是否需要落盘。
