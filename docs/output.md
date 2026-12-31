# 输出格式

## 结果怎样提交

三个子命令写输出目录的方式相同：

- **本地和 HDFS**：先写到同级的临时目录 `<输出>.tmp-<id>`，全部写完再一次改名成 `<输出>`。所以输出目录要么是完整的结果，要么保持原样。`--overwrite` 时旧目录先移到 `<输出>.old-<id>`，新目录改名到位后再删掉旧的。
- **S3**：没有改名操作，直接写在输出前缀下，`_SUCCESS` 最后写。`--overwrite` 时先删旧的 `_SUCCESS`，再删旧文件。读 S3 上的结果要以 `_SUCCESS` 存在为准。
- 失败的运行会删掉自己写的东西，退出码 2。
- 输出目录已存在且不为空、又没加 `--overwrite` 时，运行前直接报错，不动已有的目录。输出路径是一个文件时也报错。

## diff 的输出

```
<输出>/
  diff/part-00000.parquet ...   差异行（--format orc 时是 .orc）
  summary.json                  行数、差异行数、耗时、输入文件清单、选项
  schema.json                   每列的配对、比较类型和写出类型
  create_table.sql              Hive 建表语句（见“在 Hive / Spark 里读结果”）
  _SUCCESS                      空文件，写完的标记
```

### 差异行（diff/*.parquet 或 *.orc）

每个落盘分区写一个文件 `part-NNNNN.parquet`（或 `.orc`）（编号是分区号，没有差异的分区不写文件，所以编号可能不连续）。两边一致时 `diff/` 是空目录。

| 列 | 类型 | 说明 |
|---|---|---|
| `_side` | string，非空 | `left`：左边多出的行；`right`：右边多出的行 |
| `_count` | int64，非空 | 这一行在这一边多出的份数 |
| 比较的各列 | 和源表相同；两边类型不同时是比较类型（见[命令行参考：输出格式](cli.md#fastcmp-diff)） | 列名是配对后的名字，顺序是比较的顺序 |

同一个不同的行在一边只出现一次，份数在 `_count` 里。要展开成重复行可以用 `explode(sequence(1, _count))`。

### summary.json

```json
{
  "version": "0.2.1",
  "run_id": "3f2a9c1b07",
  "started_at": "2026-12-20T02:00:00Z",
  "finished_at": "2026-12-20T02:01:02Z",
  "seconds_total": 62.1,
  "identical": false,
  "exit_code": 1,
  "rows": {"left": 100000000, "right": 100000000},
  "diff_rows": {"left_extra": 59991272, "right_extra": 59991272},
  "diff_distinct_rows": {"left_extra": 59633211, "right_extra": 59940249},
  "hash_collisions": 0,
  "spill_bytes": 23191732224,
  "spill_raw_bytes": 23191732224,
  "partitions": 128,
  "threads": 4,
  "seconds": {"read_hash_spill": 24.0, "cancel_write": 38.0},
  "output": {"uri": "/data/diff_ab", "files": 128, "bytes": 2900000000, "dictionary_off": ["order_id"]},
  "left":  {"uri": "/data/a", "format": "parquet", "files": [{"path": "/data/a/part-0.parquet", "bytes": 123, "mtime": 1766000000}]},
  "right": {"uri": "/data/b", "format": "parquet", "files": ["..."]},
  "options": {"compare": [], "ignore": ["etl_time"], "case_insensitive": false, "match_by": "name",
              "trim_strings": false, "empty_as_null": false, "format": "parquet", "compression": "zstd", "compat": "none",
              "spill_compression": "none", "dictionary_auto": true, "memory_limit": 4294967296},
  "columns_skipped": []
}
```

（数值只是示意；实际文件里键按字母排序。）

| 字段 | 说明 |
|---|---|
| `identical`、`exit_code` | 两边是否一致，和进程的退出码相同（0 或 1） |
| `rows` | 两边读到的行数 |
| `diff_rows` | 两边多出的行数（按份数计） |
| `diff_distinct_rows` | 两边多出的不同的行数，也就是 `diff/` 里每边的行数 |
| `hash_collisions` | 64 位哈希相同但内容不同的次数；不影响结果的正确性 |
| `spill_bytes`、`spill_raw_bytes` | 落盘的字节数（压缩后、压缩前；没开 lz4 时相同） |
| `partitions`、`threads` | 实际用的落盘分区数和线程数 |
| `seconds` | 读取+哈希+落盘、抵消+写出两段的耗时 |
| `output.files`、`output.bytes` | 写出的 Parquet 文件数和总大小 |
| `output.dictionary_off` | 不用字典编码的输出列 |
| `left.files`、`right.files` | 读过的每个文件的路径、大小和修改时间（Unix 秒），用来事后核对输入 |
| `options` | 生效的比较和输出选项 |
| `columns_skipped` | 因为是嵌套类型而没有比较的列 |

### schema.json

和 `fastcmp schema` 打印的内容相同（不含 `left` / `right` 的文件数）：`columns` 里每列的 `name`、两边原来的 `column` 和 `type`、`compared_as`、`written_as`（写进输出文件的类型）、`rule`，以及 `skipped`、`csv_compared_as_text`。见[命令行参考：schema](cli.md#fastcmp-schema)。

## delta 的输出

```
<输出>/
  delta/part-00000.parquet ...   变更行（--format orc 时是 .orc）
  duplicates/part-00000.parquet  只在 --on-duplicate separate 时（没有重复主键时是空目录）
  report.md   report.json        分析报告
  summary.json  schema.json  create_table.sql  _SUCCESS
```

### 变更行（delta/*.parquet）

| 列 | 类型 | 说明 |
|---|---|---|
| `_op` | string，非空 | `I` 新增、`U` 修改、`D` 删除 |
| `_count` | int64，非空 | 份数。有主键时总是 1；没有主键时是新增或删除了几份 |
| `_changed` | string，可空 | U 行改了哪些列，列名逗号分隔；I、D 行为 NULL |
| 表的各列 | 和源表相同，规则同 diff | 包括 `exclude` 的列，不包括 `ignore` 的列 |

- **I**：新的一边的整行。
- **U**：新值的整行，加上 `_changed`。没有主键时没有 U。
- **D**：有主键时默认是“墓碑”，只有主键列有值、其余为 NULL；加 `--delete-values` 后带旧行的值。没有主键时 D 行带整行（身份就是整行），排除列的值取自旧的一边。

### 重复主键（duplicates/*.parquet）

只在 `--on-duplicate separate` 时写：重复主键的所有行（两边的），第一列 `_side`（`left` / `right`），后面是表的各列。这些主键不产生 I / U / D。

### delta 的 summary.json

| 字段 | 说明 |
|---|---|
| `version`、`started_at`、`finished_at`、`seconds_total` | 版本和时间 |
| `rows` | 两边读到的行数 |
| `inserts`、`updates`、`deletes`、`unchanged` | 增、改、删、未变的行数 |
| `duplicate_keys`、`duplicate_rows` | 两边重复主键的个数和涉及的行数（没有主键时是重复的行） |
| `null_key_rows` | 两边主键含 NULL 的行数 |
| `mode` | `key`（有主键）或 `identity`（按整行） |
| `key_columns`、`carried_columns` | 主键列（没有主键时是身份列）、排除列 |
| `hash_collisions`、`spill_bytes`、`partitions`、`threads`、`seconds` | 同 diff（`seconds` 是 `read_hash_spill` 和 `match_write`） |
| `output` | `uri`、`files`、`bytes`、`rows`（变更行数）、`dictionary_off`、`duplicate_files`、`duplicate_rows` |
| `left`、`right`、`options`、`columns_skipped` | 同 diff；`options` 里是 `key`、`exclude`、`ignore`、`on_duplicate`、`delete_values`、`group_by` 等 |

`schema.json` 同 diff。`report.md`、`report.json` 见下一节。

## analyze 的输出

不给 `-o` 时只把 Markdown 报告打印到标准输出，不写文件。给了 `-o` 时：

**一张表（`--left` / `--right`，或 `tables:` 里只有一张）**

```
<输出>/
  report.md      中文报告
  report.json    同样内容的 JSON
  _SUCCESS
```

**多张表**

```
<输出>/
  ods.customer/report.md  report.json
  ods.order_snapshot/report.md  report.json
  summary.md     按“保留期内能省的比例 × 全量大小”从大到小排序的汇总表
  summary.json   各表 report.json 组成的数组，同样排序
  _SUCCESS
```

子目录名是表名，`/`、`\`、空格换成 `_`（表名的规则见 [tables](config.md#tables)）。`analyze` 写的 `report.json` 比 `delta` 的多一个 `pairs` 数组，是每一对快照各自的结果（每项带 `left`、`right`）；只有一对时它和外层的数字相同。

### report.json

| 字段 | 说明 |
|---|---|
| `table`、`left`、`right` | 表名，两边的位置 |
| `mode` | `key` 或 `identity` |
| `key_columns`、`compared_columns`、`carried_columns` | 主键（身份）列、比较列、排除列 |
| `excluded_patterns`、`dropped_patterns` | 写的 `exclude`、`ignore` |
| `rows` | 两边的行数 |
| `inserts`、`updates`、`deletes`、`unchanged` | 增、改、删、未变 |
| `insert_distinct`、`delete_distinct` | 没有主键时，新增、删除的不同的行数 |
| `rates` | `insert`、`update`、`delete`：占新全量行数的比例；`change`：每日变更分区要存整行的比例（有主键时 = 新增 + 修改，没有主键时 = 新增 + 删除） |
| `key_quality` | `unique`（主键是否唯一）、`duplicate_keys`、`duplicate_rows`、`separated_rows`、`null_key_rows`、`duplicate_key_samples`（最多 20 个重复主键的值） |
| `avg_changed_columns_per_update`、`changed_columns_histogram` | 每条修改平均改了几列；改了 k 列的修改行数（下标是 k） |
| `columns` | 每个比较列：`changed`（改了的行数）、`rate_of_matched`（占两边都有的行）、`share_of_updates`（占修改行）、`only_changed`（只改了这一列的行数）、`suspect_noise`（几乎每条修改都改了它，通常是时间戳或平台字段，可以考虑放进 `exclude`） |
| `group_by`、`groups`、`groups_overflow_rows` | 只在给了 `group_by` 时有：每组的行数和增删改 |
| `storage` | 存储估算：`full_bytes`（全量大小，取新一边输入文件的大小，没有时取旧一边）、`left_bytes`、`right_bytes`、`delta_bytes_estimate`（每日变更分区的估算大小 = `full_bytes` × `rates.change`）、`retention_years`、`checkpoint_days_year1`、`checkpoint_days_later`、`current_full_equivalents`（每天存全量时保留期内共几份全量）、`plan_full_equivalents`（检查点 + 每日变更折合几份全量）、`saving`（保留期内比每天存全量省的比例）、`max_read_full`、`suggested_checkpoint_days`（读一天最多读 `max_read_full` 份全量时可设的最大检查点间隔，1 到 31 天） |
| `hash_collisions`、`seconds` | 同 summary.json；`seconds` 是这次比对的耗时 |

各项怎样理解、存储估算的模型见[按主键比对和分析报告](delta_and_report.md#分析报告fastcmp-analyze)。

## 在 Hive / Spark 里读结果

输出是普通的 Parquet 或 ORC 目录，可以直接建外部表。每次运行都在输出目录里写一个 `create_table.sql`，复制到 Hive 里执行即可：

```sql
-- Hive table over this fastcmp 0.2.1 output. Change the table name as needed.
-- Columns and types are those written to the files (schema.json: written_as).
CREATE EXTERNAL TABLE IF NOT EXISTS orders_diff (
  `_side` STRING,
  `_count` BIGINT,
  `order_id` BIGINT,
  `amount` DECIMAL(10,2),
  `create_time` TIMESTAMP
)
STORED AS PARQUET
LOCATION 'hdfs:///audit/orders_diff/diff';
```

- 列名和类型是文件里实际写的（`schema.json` 的 `written_as`），换成 Hive 的写法：`uint32` 是 `BIGINT`，`uint64` 是 `DECIMAL(20,0)`，时刻（time）是 `STRING`。
- 表名：给了 `--table`（或作业文件里的 `output.table`、`delta.table`）时用它，可以写成 `库.表`；否则取输出目录的最后一级，非字母数字换成 `_`。
- `delta` 的语句建在 `delta/` 上；用了 `--on-duplicate separate` 时再加一张 `表名_duplicates` 建在 `duplicates/` 上。
- 没加 `--compat hive3` 时，语句开头会注明 Hive 3 读不了的地方（zstd 压缩、时间戳），提醒重跑时加上。
- S3 上的输出，Hive 一般要把 LOCATION 里的 `s3://` 改成 `s3a://`，语句里会注明。

```python
spark.read.parquet("hdfs:///audit/orders_diff/ds=2026-12-19/diff").groupBy("_side").sum("_count").show()
```

建表时 LOCATION 指向 `diff/`（或 `delta/`）子目录，不要指向输出目录本身，免得把 `summary.json` 等文件也当数据读。

ORC 输出（`--format orc`）建表时写 `STORED AS ORC`，列和类型以 `schema.json` 的 `written_as` 为准。

**Hive 3.x**：比对时加 `--compat hive3`，否则 Hive 3.1 读 zstd 的 Parquet 会报 `Can not read value at 0 in block -1`，读 ORC 会报 `Unknown compression` 或 `Type 10 has an unknown kind`。兼容模式下时间戳列在 Hive 里建成 `TIMESTAMP`，显示的就是源数据里的时间（带时区的源列显示 UTC 时间），和集群时区无关。

文件的格式细节：都由 Arrow C++ 写出。Parquet 格式版本 2.6，时间戳默认是 INT64（源列的单位，秒级写成毫秒），`--compat hive3` 时是 INT96；文件里还存了 Arrow 的 schema，pyarrow、Spark 等 Arrow 读取方读回来是源表的类型（包括时区名）。ORC 文件版本 0.12，时间戳是纳秒。
