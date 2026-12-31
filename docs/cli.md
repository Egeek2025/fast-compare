# 命令行参考

```
fastcmp <子命令> [参数]
```

| 子命令 | 作用 |
|---|---|
| [`diff`](#fastcmp-diff) | 按主键（`--key`）或按整行比对两份数据，写出结果表（源表字段加 `fc_op` 等标记列）、统计表、报告和建表语句 |
| `delta` | `diff` 的旧名字，完全相同 |
| [`analyze`](#fastcmp-analyze) | 和 `diff` 同样的比对，只出分析报告；可以一次评估多张表 |
| [`schema`](#fastcmp-schema) | 打印两边的列怎样配对、按什么类型比 |
| [`version`](#fastcmp-version) | 打印版本 |

`fastcmp --help`、`fastcmp diff --help` 列出参数。下面的表格以代码为准。

**写法约定**

- 列表参数用逗号分隔，空格会被去掉：`--ignore 'etl_time, plat_*'`。
- `--ignore`、`--exclude` 的每一项可以是列名，也可以是通配：`*` 任意多个字符，`?` 一个字符。有通配符时记得加引号，免得被 shell 展开。
- 大小写：列名默认区分大小写，加 `--case-insensitive` 后不区分（`--ignore`、`--exclude`、`--key`、`--compare` 也跟着不区分）。
- 参数和[作业文件](config.md)可以同时用：先读 `-c` 指定的文件，再用命令行参数覆盖，规则见[命令行和作业文件的优先级](config.md#命令行和作业文件的优先级)。

## 退出码

| 子命令 | 0 | 1 | 2 |
|---|---|---|---|
| `diff`（`delta`） | 两边一致 | 有新增、修改或删除，或者有按 `--on-duplicate separate` 单独写出的重复主键行 | 出错（包括 `--beeline` 建表失败，这时输出目录是完整的） |
| `analyze` | 报告已生成（不论有没有变化） | — | 出错 |
| `schema`、`version` | 成功 | — | 出错 |

- 参数写错（未知参数、缺少值、类型不对）也是 2。`--help` 是 0。
- 出错时错误信息写在标准错误，以 `fastcmp: error:` 开头，输出目录不会留下半成品（见[结果怎样提交](output.md#结果怎样提交)）。
- 有主键时遇到重复主键且 `--on-duplicate fail`（默认）是出错，退出码 2。

## 通用参数

`diff`、`delta`、`analyze`、`schema` 都有这些参数。

### 输入

| 参数 | 默认 | 说明 |
|---|---|---|
| `-c, --config FILE` | | [YAML 作业文件](config.md) |
| `--left PATH` | | 左边：一个文件或一个目录。本地路径、`s3://桶/前缀` 或 `hdfs://...`，见[读写 S3 和 HDFS](storage.md) |
| `--right PATH` | | 右边，写法同上 |
| `--left-format F` | 按扩展名判断 | `parquet`、`orc`、`csv`（`tsv`、`dsv`、`txt` 也当 CSV） |
| `--right-format F` | 按扩展名判断 | 同上 |
| `--left-delimiter C` | `,` | 左边 CSV 的分隔符：一个字符，或 `\t`（`tab`）、`\x01`、`\001`、`^A` |
| `--right-delimiter C` | `,` | 右边 CSV 的分隔符 |

读目录时：

- 递归读目录下的所有文件，路径中任何一级以 `.` 或 `_` 开头的都跳过（`_SUCCESS`、`.crc`、`_temporary/`）。
- 不给格式时按扩展名判断：`.parquet`、`.orc`、`.csv`、`.tsv`、`.dsv`。同一边出现两种格式会报错，这时要指定格式。
- 判断出格式后，读扩展名属于这种格式的文件（Parquet 还接受 `.parq`，CSV 还接受 `.txt`）和没有扩展名的文件（Hive、Spark 写出的 `part-00000` 这类）。
- CSV 文件可以是压缩的：`a.csv.gz`、`a.csv.zst` 先解压再按 CSV 读。Parquet、ORC 文件不支持外层再压缩（它们内部自带压缩）。
- 文件按路径排序。只看第一个文件的表结构，其余文件读到时再检查。

CSV 的表头、引号、转义、NULL 标记等更多设置只能写在作业文件里，见 [`left` / `right`](config.md#left--right)。

### 列的配对和比较

| 参数 | 默认 | 说明 |
|---|---|---|
| `--compare a,b,c` | 全部列 | 只比较这些列（两边都要有）。也决定输出里列的顺序 |
| `--ignore a,b` | | 完全去掉这些列：不比较、也不输出。支持通配。可以和作业文件里的 `ignore` 叠加。给了 `--compare` 时以 `--compare` 为准，写在 `--compare` 里的列照样比较 |
| `--rename side.源列名=新列名` | | 改列名后再配对，可写多个：`--rename right.ORDER_NO=order_id,left.AMT=amount` |
| `--case-insensitive` | 关 | 列名配对不区分大小写 |
| `--by-position` | 按列名 | 按列的位置配对（先各自去掉 `--ignore` 的列） |
| `--trim-strings` | 关 | 字符串比较前去掉两端的空白 |
| `--empty-as-null` | 关 | 空字符串当 NULL |
| `--csv-typed` | 关 | 预留：两边都是 CSV 时也按类型比。目前两边都是 CSV 时没有类型来源，总是按文本比；两边格式都显式写成 `csv` 时加这个开关会报错，其他情况下不起作用 |

按列名配对时，只在一边出现、又没被忽略的列会报错（错误信息列出这些列）；用 `--ignore` 去掉，用 `--rename` 对上，或者用 `--compare` 只比列出的列。嵌套类型的列（list、struct、map）自动跳过并记入 `summary.json`。细节见[比对规则](rules.md)。

### 存储

| 参数 | 默认 | 说明 |
|---|---|---|
| `--s3-endpoint URL` | AWS | S3 兼容服务的地址，如 `http://minio:9000`；写 `http://` 用明文 HTTP，写 `https://` 用 HTTPS |
| `--s3-region R` | 由 AWS SDK 决定 | S3 区域 |
| `--hdfs-user U` | Hadoop 客户端的默认 | 没开 Kerberos 时以哪个用户访问 HDFS |

密钥不从命令行和作业文件读取，见[读写 S3 和 HDFS](storage.md)。

## fastcmp diff

比对两份数据，写出结果表：源表的字段，加上 fastcmp 添加的 `fc_op`、`fc_side`、`fc_count`、`fc_changed`。`fastcmp delta` 是同一个命令的旧名字，参数和输出完全相同。

```bash
# 没有主键：整行相同才算同一行
fastcmp diff --left /data/a --right /data/b -o /data/diff_ab --ignore etl_time

# 有主键：同一个 id 是同一行，能得出修改
fastcmp diff --left hdfs:///ods.db/t/ds=2026-12-18 --right hdfs:///ods.db/t/ds=2026-12-19 \
             --key id --exclude 'etl_time,plat_*' --compat hive3 \
             -o hdfs:///audit/t_diff/dt=20261219 --table audit.t_diff --hive-partition dt=20261219 \
             --beeline 'jdbc:hive2://hs2:10000/audit'
```

左边看作旧的一边，右边看作新的一边。怎样认定“同一行”：

| 方式 | 写法 | 结果 |
|---|---|---|
| 有主键 | `--key id` 或 `--key a,b` | 按主键配对：只在右边的是 I，只在左边的是 D，两边都有且比较列不同的是 U，`fc_changed` 列出改了哪些列 |
| 没有主键，整行 | 不给 `--key` | 整行就是身份，结果只有 I 和 D，`fc_count` 是份数。一次修改会是一条 D（旧值）加一条 I（新值） |
| 没有主键，整行减排除列 | 不给 `--key`，给 `--exclude` | 身份是排除之外的列；排除的列不比较，但照样输出 |

主键不一定是表上定义的主键，只要这几列在每边都不重复就行。两个系统对账、没有新旧之分时，看 `fc_side`（`left` / `right`）比看 I / D 更直观。

结果表的例子（旧表 `1 张三 100.00`、`2 李四 200.00`、`3 王五 300.00`，新表 `1 张三 100.00`、`2 李四 250.00`、`4 赵六 400.00`，`--key id`）：

```
id  name  amount  fc_op  fc_side  fc_count  fc_changed
2   李四  250.00  U      right    1         amount
4   赵六  400.00  I      right    1         NULL
3   王五  300.00  D      left     1         NULL
```

不给 `--key` 时：

```
id  name  amount  fc_op  fc_side  fc_count  fc_changed
2   李四  200.00  D      left     1         NULL
3   王五  300.00  D      left     1         NULL
2   李四  250.00  I      right    1         NULL
4   赵六  400.00  I      right    1         NULL
```

除通用参数外：

| 参数 | 默认 | 说明 |
|---|---|---|
| `-o, --out DIR` | 必填（可写在作业文件里） | 输出目录：`data/`、`stats/`、`create_table.sql`、`report.md`、`report.json`、`summary.json`、`schema.json` |
| `--overwrite` | 关 | 替换已有的输出目录 |
| `--key a,b` | 无（按整行） | 主键列，可以是复合主键。必须是两边都有、参与比较的列，不能同时被排除 |
| `--exclude a,'plat_*'` | | 不参与比较、但写进输出的列；支持通配。可以和作业文件里的叠加 |
| `--on-duplicate M` | `fail` | 只在给了 `--key` 时有用。主键重复时：`fail` 报错退出；`separate` 把重复主键的行写到 `duplicates/`；`multiset` 同一主键内整行相同的抵消，剩下的记 D 和 I |
| `--key-only-deletes` | 关 | 有主键时 D 行只填主键列，其他列为 NULL（默认带旧行的全部值） |
| `--group-by 列[:day\|:month\|:year]` | | 报告里按这一列分组统计，如 `create_time:month`。带单位时列必须是日期、时间戳或文本 |
| `--table NAME` | 输出目录的最后一级 | 报告里的表名，也是 `create_table.sql` 里的 Hive 表名，可以写成 `库.表` |
| `--hive-partition k=v` | | 建分区表，这次的结果作为分区 `k=v`（可以有多个：`dt=20261219,hour=08`），见“建表” |
| `--beeline URL` | | 比对完用本机的 beeline 连到这个 JDBC 地址执行 `create_table.sql`，如 `jdbc:hive2://hs2:10000/audit` |
| `--beeline-bin PATH` | `beeline` | beeline 命令 |
| `--beeline-user NAME` | | beeline `-n` |
| `--beeline-password-file F` | | beeline `-w`：存密码的文件。密码不会出现在命令行上 |
| `--format F` | `parquet` | 输出文件格式：`parquet` 或 `orc`，见下面的“输出格式” |
| `--compression C` | `zstd`（`--compat hive3` 时 `snappy`） | 输出文件的压缩：`zstd`、`snappy`、`gzip`（ORC 里叫 `zlib`，两个名字都可以）、`lz4`、`none` |
| `--compat M` | `none` | `none` 或 `hive3`：写 Hive 3.x 能读的文件，见下面的“给 Hive 3 读” |
| `--dictionary-off a,b` | | 这些输出列不用字典编码 |
| `--dictionary-on c` | | 这些输出列总用字典编码 |
| `--no-auto-dictionary` | 关 | 不抽样决定字典编码 |
| `--checkpoint-days N` | `7` | 报告的存储估算：第 1 年每几天一个检查点 |
| `--checkpoint-days-later N` | `30` | 报告的存储估算：第 1 年以后每几天一个检查点 |
| `--retention-years N` | `10` | 报告的存储估算：保留几年 |
| `--max-read F` | `4` | 报告的存储估算：读某一天最多读几份全量的数据量，用来给出建议的检查点间隔 |
| `-t, --threads N` | 全部核数 | 工作线程数 |
| `--memory SIZE` | `4GB` | 内存预算，用来决定落盘分区数，如 `8GB`、`512MB` |
| `--partitions N` | 自动 | 落盘分区数，必须是 2 的幂。自动时在 16 到 4096 之间，按“每个线程一个分区、约占预算的三分之一”选 |
| `--spill-dir DIR` | 见下 | 落盘文件放哪里（必须是本地目录） |
| `--spill-compression C` | `none` | `none` 或 `lz4`：lz4 让落盘文件约小一半，每落盘 1 GB 多用约 2 核秒 |
| `--no-disk-check` | 关 | 跳过落盘空间检查 |

- 也接受 `--compare`、`--ignore` 等通用参数：`--ignore` 的列完全去掉，`--exclude` 的列只是不比较。
- 不给 `--key`、`--exclude`、`--group-by` 时用多重集引擎，比按主键的引擎快约 18%（2000 万行 53 秒对 64 秒），结果相同，只是不统计整行重复的行数（`summary.json` 和报告里这几项是 `null`）。
- 结果表里的列名不能和 `fc_op`、`fc_side`、`fc_count`、`fc_changed` 重名，重名时报错，可以用 `--rename` 改名。

**落盘文件**：比对时每行按哈希写进一个分区文件，读完再逐个分区抵消，所以需要本地磁盘空间，约为两边数据解压后的大小（Parquet / ORC 按文件大小的 5 倍估算，CSV 按 1.2 倍）。

- 不给 `--spill-dir` 时：输出在本地，就放在输出的临时目录 `<输出>.tmp-<id>/_spill` 里；输出在 S3 / HDFS，放系统临时目录（`TMPDIR`，默认 `/tmp`）下的 `fastcmp-<id>`。
- 给了 `--spill-dir D` 时放在 `D/fastcmp-<id>`。
- 运行前检查剩余空间：不足估算值的一半时报错退出，不足估算值时只打印警告。`--no-disk-check` 关掉检查。
- 结束时（成功或失败）都会删除。

**输出格式**：

- 文件是 `data/part-NNNNN.parquet` 或 `data/part-NNNNN.orc`。
- 每列的类型和源表相同：两边类型相同的列（CSV 一边算作另一边的类型）原样写，如 `int32`、`decimal(10,2)`、`timestamp(ms, Asia/Taipei)`；两边类型不同的列按比较用的统一类型写（见[比对规则](rules.md#类型怎样统一)）。每列实际写成什么记在 `schema.json` 的 `written_as`。
- 写出的值是比较时的值：用了 `--trim-strings`、`--empty-as-null` 时，字符串是处理过的。
- 文件格式本身没有的类型取最近的：Parquet 没有秒单位，秒级时间戳写成毫秒。ORC 的时间戳都是纳秒，时区名不保存（带时区的写成 UTC 时刻）；时刻（time）写成文本，如 `08:30:00.250`；无符号整数写成更宽的有符号整数，`uint64` 写成 `decimal(20,0)`。

**给 Hive 3 读**：Hive 3.1 自带 parquet-mr 1.10 和 ORC 1.5，常见的 Hadoop 构建没有 zstd 本地库，读默认输出会报 `Can not read value at 0 in block -1`（原因是 `native zStandard library not available`）；ORC 1.5 根本不认 zstd（`Unknown compression`），也不认带时区的时间戳（`Type 10 has an unknown kind`）。加 `--compat hive3` 后：

- 压缩改用 `snappy`。显式写了 `--compression` 时以它为准；写的不是 `snappy`、`gzip`/`zlib`、`none` 时打印警告。
- Parquet：时间戳写成 INT96，文件尾写 `writer.time.zone=UTC`。不写的话 Hive 会把 INT96 按集群时区平移（在台北差 8 小时）。文件比 zstd 大约 50%。
- ORC：带时区的时间戳写成不带时区的 UTC 时间；不带时区的照原样写。
- 无符号整数写成更宽的有符号整数（`uint8` 写成 `int16`，`uint32` 写成 `int64`，`uint64` 写成 `decimal(20,0)`）。Hive 没有无符号整数，读 Parquet 的 `uint32` 时大于 2^31 的值会读成 NULL。
- 其他类型不变。

不论是否兼容模式，某个行组里整列都是 NULL 时，这一列不用字典编码：Hive 的向量化读取（Hive 3 查询的默认方式）遇到空字典会报 `ArrayIndexOutOfBoundsException`。

Hive 2.x、Spark、Trino、pyarrow 不需要这个开关。仓库里的 `tests/hive3/run.sh` 用 hive-exec 3.1.3 自己的 Parquet 和 ORC 读取代码检查一个输出目录（需要 Java 和 Maven）。

**字典编码**：默认抽样第一个写出的文件（最多 65,536 行），不同值超过一半的列不用字典编码（布尔列、抽样里非 NULL 值不到 1000 个的列不判断，保持字典编码），所有文件都按这个结果写，记在 `summary.json` 的 `output.dictionary_off`。`--dictionary-off`、`--dictionary-on` 优先于抽样。

**建表**：每次都在输出目录写 `create_table.sql`，包括结果表、统计表（`表名_stats`），用了 `--on-duplicate separate` 时还有重复主键表（`表名_duplicates`）。

- 不给 `--hive-partition` 时，表直接建在这次的目录上；表已经存在时改指向这次的目录（`ALTER TABLE ... SET LOCATION`）。
- 给了 `--hive-partition dt=20261219` 时，表按 `dt` 分区，这次的目录加成分区 `dt='20261219'`；同一分区重跑时先删掉旧分区再加（外部表，旧文件不会被删）。按天跑时每天加一个分区，表只建一次。分区列不能和结果表的列重名。
- 给了 `--beeline` 时，比对和提交输出都完成后，用 `beeline -u URL [-n 用户] [-w 密码文件] -f create_table.sql` 执行这些语句。Kerberos 集群把 principal 写进 JDBC 地址，运行前先 `kinit`。beeline 失败时退出码是 2，但输出目录是完整的，可以手动执行 `create_table.sql`。

屏幕输出：

```
different: left 1000 rows, right 1010 rows: 20 I, 35 U, 10 D, 945 unchanged
output: hdfs://ns1/audit/t_diff/dt=20261219  (12.3 s)
creating Hive tables: beeline -u jdbc:hive2://hs2:10000/audit -f create_table.sql
```

有重复主键时还会打印 `duplicated keys: left N, right N`。输出目录的内容见[输出格式](output.md)，怎样用变更重建某一天见[按主键比对和分析报告](delta_and_report.md)。

## fastcmp analyze

和 `delta` 做同样的比对，但不写变更行，只出报告。

```bash
fastcmp analyze --left ... --right ... --key id --exclude 'etl_time,plat_*' --group-by create_time:month
fastcmp analyze -c tables.yaml -o /reports/2026-12      # 多张表、每张表多对日期
```

参数和 `delta` 相同，只有这些区别：

| 参数 | 说明 |
|---|---|
| `-o, --out DIR` | 可选。不给时把中文报告（Markdown）打印到标准输出；给了时写 `report.md`、`report.json` |
| 没有 `--format`、`--compression`、`--compat`、`--delete-values` | 不写变更行，用不到 |

- 两种用法：用 `--left`、`--right` 比一对快照；或者用 `-c` 指定带 [`tables:`](config.md#tables) 的作业文件，一次评估多张表，每张表可以有多对日期。作业文件里有 `tables:` 时，`--left`、`--right` 不起作用。
- 有多张表时，输出目录里每张表一个子目录，顶层另有按可省存储排序的 `summary.md` 和 `summary.json`，见[输出格式：analyze](output.md#analyze-的输出)。
- 每一对快照的进度和增删改行数打印在标准错误。
- 主键不一定唯一的表，建议加 `--on-duplicate multiset`，否则遇到重复主键就会报错退出。报告里会统计重复主键的个数和例子。
- 报告各项的含义见[按主键比对和分析报告](delta_and_report.md#分析报告fastcmp-analyze)。

## fastcmp schema

不读数据（只读每边第一个文件的表结构），打印两边的列怎样配对、按什么类型比较，用来在大表比对前检查配置：

```bash
fastcmp schema --left /data/a --right /data/b --case-insensitive
fastcmp schema -c job.yaml
```

只接受[通用参数](#通用参数)。输出是 JSON：

```json
{
  "columns": [
    {
      "compared_as": "int64",
      "left": {"column": "ID", "type": "int32"},
      "name": "id",
      "right": {"column": "id", "type": "int64"},
      "rule": "integers widened to int64"
    }
  ],
  "csv_compared_as_text": false,
  "left": {"files": 12, "format": "parquet"},
  "right": {"files": 3, "format": "csv"},
  "skipped": []
}
```

（实际输出的键按字母排序，每个键占一行，这里为了紧凑合并了几行。）

- `name`：配对后的列名（`--rename` 之后的名字），也是输出里的列名。
- `left.column`、`right.column`：两边原来的列名；`type`：两边原来的类型（CSV 一边是 `string`，读的时候再按 `compared_as` 解析）。
- `compared_as`：统一后的比较类型，也是输出列的类型；`rule`：用了哪条规则，取值见[比对规则](rules.md#类型怎样统一)。
- `skipped`：因为是嵌套类型而没有比较的列。
- `csv_compared_as_text`：两边都是 CSV、按文本比较时为 `true`。

## fastcmp version

```bash
$ fastcmp version
fastcmp 0.3.1 (Arrow 26.0.1)
```

## 环境变量

| 变量 | 作用 |
|---|---|
| `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`AWS_SESSION_TOKEN`、`AWS_PROFILE` | S3 密钥（AWS SDK 的默认来源） |
| `AWS_ENDPOINT_URL` | S3 地址，没给 `--s3-endpoint` 时由 AWS SDK 读取 |
| `AWS_REGION` | S3 区域，没给 `--s3-region` 时由 AWS SDK 读取 |
| `JAVA_HOME` | HDFS：找 JVM |
| `HADOOP_HOME` | HDFS：用 `hadoop classpath --glob` 拼出 CLASSPATH |
| `HADOOP_CONF_DIR` | HDFS：集群配置目录，排在 CLASSPATH 最前面 |
| `CLASSPATH` | HDFS：里面已含 `hadoop` 字样时直接用；否则用 `hadoop classpath --glob` 的结果，原来的 CLASSPATH 接在后面 |
| `ARROW_LIBHDFS_DIR` | HDFS：`libhdfs.so` 所在目录 |
| `TMPDIR` | 输出在 S3 / HDFS、没给 `--spill-dir` 时，落盘文件放这里 |
