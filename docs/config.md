# 作业文件（YAML）参考

复杂一点的比对可以写成 YAML 作业文件，用 `-c job.yaml`（或 `--config job.yaml`）指定。`diff`（和旧名字 `delta`）、`analyze`、`schema` 读同一种文件；每个子命令只用和自己有关的字段，其余的不报错也不起作用。

!!! warning "拼错的字段不会报错"
    作业文件里认不出的字段会被直接忽略，不会提示。写完后建议先跑一次 `fastcmp schema -c job.yaml` 看列的配对，结果目录里的 `summary.json` 的 `options` 也记录了实际生效的设置。

## 完整示例

```yaml
left:
  uri: hdfs:///warehouse/ods.db/orders/ds=2026-12-18
  format: parquet                  # parquet | orc | csv；不写时按扩展名判断
right:
  uri: /data/export/orders_20261218
  format: csv
  csv:
    delimiter: "|"
    header: true
    null_values: ["", "\\N"]
    # strings_can_be_null: false   # Hive 文本表：只有 \N 是 NULL

columns:
  match_by: name                   # name | position
  case_insensitive: true
  rename:
    right.ORDER_NO: order_id
  ignore: [etl_time, "plat_*"]
  # compare: [order_id, user_id, qty, price]
  # key: [order_id]                # 按主键比；不写时按整行
  # exclude: [update_time]

compare:
  mode: multiset
  normalize:
    trim_strings: false
    empty_as_null: false
    # timestamp_tz: Asia/Shanghai

engine:
  threads: 0                       # 0 = 全部核数
  memory_limit: 8GB
  # spill_dir: /fast/tmp
  # spill_compression: lz4

storage:
  hdfs:
    user: etl
  # s3:
  #   endpoint: http://minio:9000
  #   region: us-east-1

output:
  path: /data/diff/orders_20261218
  compression: zstd
  # format: orc                   # 或 parquet（默认）
  # compat: hive3                 # 给 Hive 3.x 读：snappy，Hive 认得的时间戳
  overwrite: false

hive:
  table: audit.orders_diff
  partition: dt=20261218          # 或写成 {dt: "20261218"}
  # beeline: jdbc:hive2://hs2:10000/audit
  # user: etl
  # password_file: /home/etl/.hive_pw
```

## left / right

两边各一段，字段相同。

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `uri` | 字符串 | | 文件或目录：本地路径、`s3://`、`hdfs://`、`viewfs://`。命令行 `--left` / `--right` |
| `format` | 字符串 | 按扩展名判断 | `parquet`、`orc`、`csv`（`tsv`、`dsv`、`txt` 同 `csv`）。命令行 `--left-format` / `--right-format` |
| `csv` | 映射 | | CSV 的读法，只在这一边是 CSV 时有用，见下表 |

`csv` 下的字段：

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `delimiter` | 字符 | `,` | 分隔符。一个字符，或 `"\t"`（也可写 `tab`）、`'\x01'`、`'\001'`、`^A`。命令行 `--left-delimiter` / `--right-delimiter` |
| `header` | 布尔 | `true` | 第一行是不是列名。`false` 时列名自动取 `f0`、`f1`……，这时通常要配合 `columns.match_by: position` 或 `rename` |
| `quote` | 字符 | `"` | 引号字符。写空字符串 `""` 表示不处理引号 |
| `escape` | 字符 | 无 | 转义字符，如 `'\'`。不写时不处理转义 |
| `newlines_in_values` | 布尔 | `false` | 加引号的值里是否可能有换行。有时要打开，读得会慢一些 |
| `null_values` | 字符串列表 | `["", "\\N"]` | 哪些写法表示 NULL |
| `strings_can_be_null` | 布尔 | `true` | 对字符串列也认 `null_values`。默认时，不加引号的空字段和 `\N` 是 NULL，加引号的 `""` 是空串（Spark、pyarrow、DuckDB 写出的 CSV 都是这样）。Hive 文本表设 `false`：只有 `\N` 这类非空的标记是 NULL，空字段是空串 |

YAML 里双引号中的 `\t`、`\x01` 会先被 YAML 转成真正的控制字符，单引号里则保持原样再由 fastcmp 解析，两种写法结果相同。

## columns

列的配对、选择和身份。

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `match_by` | 字符串 | `name` | `name` 按列名配对；`position` 按位置配对（先各自去掉 `ignore` 的列，两边剩下的列数必须相同）。命令行 `--by-position` |
| `case_insensitive` | 布尔 | `false` | 列名不区分大小写。命令行 `--case-insensitive` |
| `rename` | 映射 | | `left.源列名: 新列名` 或 `right.源列名: 新列名`，改名后再配对。键必须以 `left.` 或 `right.` 开头。命令行 `--rename` |
| `ignore` | 字符串列表 | | 完全去掉的列（改名之后的名字），支持 `*`、`?` 通配。给了 `compare` 时以 `compare` 为准。命令行 `--ignore` |
| `compare` | 字符串列表 | 全部列 | 只比较这些列，也决定输出列的顺序。命令行 `--compare` |
| `key` | 字符串列表 | 无 | 主键列；不写时按整行比。命令行 `--key` |
| `exclude` | 字符串列表 | | 不参与比较、但写进输出的列，支持通配。命令行 `--exclude` |

## compare

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `mode` | 字符串 | `multiset` | 只能是 `multiset`，写别的会报错 |
| `columns` | 字符串列表 | | 同 `columns.compare`；两处都写时以这里为准 |
| `normalize.trim_strings` | 布尔 | `false` | 字符串比较前去掉两端的空白（含 Unicode 空白）。命令行 `--trim-strings` |
| `normalize.empty_as_null` | 布尔 | `false` | 空字符串当 NULL。命令行 `--empty-as-null` |
| `normalize.csv_as_strings` | 布尔 | `true` | 预留。两边都是 CSV 时目前总是按文本比；设 `false` 时，如果两边的 `format` 都显式写成 `csv` 会报错，其他情况下不起作用。命令行 `--csv-typed` 等于设 `false` |
| `normalize.timestamp_tz` | 字符串 | `UTC` | 一边是不带时区的时间戳、另一边带时区时，不带时区的值按哪个时区解释，如 `Asia/Shanghai` |

`trim_strings`、`empty_as_null` 只作用于按字符串比较的列（两边都是 CSV 时就是全部列）。注意它们在 `normalize` 下面，直接写在 `compare:` 下不起作用。

## engine

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `threads` | 整数 | `0` | 工作线程数，`0` 表示全部核数。命令行 `-t` |
| `memory_limit` | 大小 | `4GB` | 内存预算，用来决定落盘分区数。写法 `8GB`、`512MB`、`1.5G`、`1073741824`；单位 B、K/KB、M/MB、G/GB、T/TB，按 1024 进位，不区分大小写。命令行 `--memory` |
| `partitions` | 整数 | `0`（自动） | 落盘分区数，必须是 2 的幂。命令行 `--partitions` |
| `spill_dir` | 字符串 | 见[命令行参考](cli.md#fastcmp-diff) | 落盘文件的本地目录。命令行 `--spill-dir` |
| `spill_compression` | 字符串 | `none` | `none` 或 `lz4`。命令行 `--spill-compression` |
| `check_disk` | 布尔 | `true` | `diff` 运行前检查落盘空间。命令行 `--no-disk-check` 等于设 `false` |

## storage

只在用到 `s3://`、`hdfs://` 时有用，输入和输出共用。详见[读写 S3 和 HDFS](storage.md)。

| 字段 | 类型 | 说明 |
|---|---|---|
| `s3.endpoint` | 字符串 | S3 兼容服务的地址，如 `http://minio:9000`。命令行 `--s3-endpoint` |
| `s3.region` | 字符串 | 区域。命令行 `--s3-region` |
| `s3.access_key`、`s3.secret_key`、`s3.session_token` | | **不能写**：写了直接报错。密钥只从 AWS 的默认来源读取 |
| `hdfs.user` | 字符串 | 没开 Kerberos 时的用户名。命令行 `--hdfs-user` |
| `hdfs.kerberos_ticket_cache` | 字符串 | Kerberos 票据缓存文件，如 `/tmp/krb5cc_1000` |
| `hdfs.conf` | 映射 | 任意 Hadoop 配置项，如 `{dfs.client.socket-timeout: "120000"}`。值都写成字符串 |

## output

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `path`（或 `uri`） | 字符串 | | 输出目录。命令行 `-o` |
| `format` | 字符串 | `parquet` | `parquet` 或 `orc`。命令行 `--format` |
| `table` | 字符串 | 输出目录的最后一级 | `create_table.sql` 里的 Hive 表名，可以写成 `库.表`。命令行 `--table` |
| `compression` | 字符串 | `zstd`（`compat: hive3` 时 `snappy`） | `zstd`、`snappy`、`gzip`（或 `zlib`）、`lz4`、`none`。命令行 `--compression` |
| `compat` | 字符串 | `none` | `none` 或 `hive3`：写 Hive 3.x 能读的文件（snappy；Parquet 用 INT96 时间戳和文件尾 `writer.time.zone=UTC`，ORC 不用带时区的时间戳），见[命令行参考](cli.md#fastcmp-diff)。命令行 `--compat` |
| `overwrite` | 布尔 | `false` | 替换已有的输出目录。命令行 `--overwrite` |
| `dictionary.auto` | 布尔 | `true` | 抽样决定哪些列不用字典编码。命令行 `--no-auto-dictionary` 等于设 `false` |
| `dictionary.off` | 字符串列表 | | 这些输出列不用字典编码。命令行 `--dictionary-off` |
| `dictionary.on` | 字符串列表 | | 这些输出列总用字典编码。命令行 `--dictionary-on` |

`diff` 按 `output` 写 Parquet 或 ORC；`analyze` 只用 `path`、`overwrite`。

## hive

`create_table.sql` 和 beeline 的设置。

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `table` | 字符串 | 输出目录的最后一级 | Hive 表名，可以写成 `库.表`。命令行 `--table` |
| `partition` | 字符串或映射 | | 分区：`dt=20261218` 或 `{dt: "20261218", hour: "08"}`。命令行 `--hive-partition` |
| `beeline` | 字符串 | | 比对完用 beeline 连到这个 JDBC 地址执行 `create_table.sql`。命令行 `--beeline` |
| `beeline_bin` | 字符串 | `beeline` | beeline 命令。命令行 `--beeline-bin` |
| `user` | 字符串 | | beeline `-n`。命令行 `--beeline-user` |
| `password_file` | 字符串 | | beeline `-w`：存密码的文件。命令行 `--beeline-password-file` |

## diff / delta / analyze

按主键比对和报告的设置可以写在 `diff:`、`delta:` 或 `analyze:` 段里（字段相同，不论跑哪个子命令都会读；几段都有同一字段时，后读的 `analyze:` 为准）。

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `table`（或 `name`） | 字符串 | | 报告里显示的表名，也是 `create_table.sql` 里的 Hive 表名。命令行 `--table` |
| `key` | 字符串列表 | 无 | 主键列 |
| `exclude` | 字符串列表 | | 不比较、但输出的列，支持通配 |
| `ignore` | 字符串列表 | | 完全去掉的列，支持通配 |
| `on_duplicate` | 字符串 | `fail` | `fail`、`separate`、`multiset`，只在有主键时起作用。命令行 `--on-duplicate` |
| `delete_values` | 布尔 | `true` | 有主键时 D 行带旧行的值；`false` 时只有主键列有值。命令行 `--key-only-deletes` 等于设 `false` |
| `group_by` | 字符串 | | `列名`，或 `列名:day`、`列名:month`、`列名:year`。命令行 `--group-by` |
| `checkpoint_days_year1` | 整数 | `7` | 存储估算：第 1 年每几天一个检查点。命令行 `--checkpoint-days` |
| `checkpoint_days_later` | 整数 | `30` | 存储估算：第 1 年以后。命令行 `--checkpoint-days-later` |
| `retention_years` | 整数 | `10` | 存储估算：保留几年。命令行 `--retention-years` |
| `max_read_full` | 小数 | `4` | 存储估算：读一天最多读几份全量。命令行 `--max-read` |
| `format` | 字符串 | | 同时设两边的 `format`；`left.format`、`right.format` 写了时以它们为准 |

`key`、`exclude`、`ignore` 也可以写在 `columns:` 里，`columns:` 里的优先。

## tables

只有 `analyze` 读 `tables:`：一次评估多张表，每张表可以有多对快照。文件里其他段（`columns`、`analyze`、`engine`、`storage` 等）是所有表共用的设置，每张表再按自己的字段覆盖。

```yaml
# fastcmp analyze -c tables.yaml -o /reports/2026-12
columns:
  exclude: [src_dt, data_dt, etl_time, "plat_*"]   # 所有表共用
analyze:
  on_duplicate: multiset
engine:
  memory_limit: 8GB
tables:
  - name: ods.customer
    key: [cust_id]
    group_by: create_time:month
    pairs:
      - {left: hdfs:///warehouse/ods.db/customer/ds=2026-12-17, right: hdfs:///warehouse/ods.db/customer/ds=2026-12-18}
      - {left: hdfs:///warehouse/ods.db/customer/ds=2026-12-18, right: hdfs:///warehouse/ods.db/customer/ds=2026-12-19}
  - name: ods.order_snapshot        # 没有主键：整行（减排除列）作身份
    format: orc
    exclude: [etl_time]             # 替换上面共用的 exclude，不是追加
    pairs:
      - {left: hdfs:///warehouse/ods.db/order_snapshot/ds=2026-12-18, right: hdfs:///warehouse/ods.db/order_snapshot/ds=2026-12-19}
```

每张表的字段：

| 字段 | 说明 |
|---|---|
| `name`（或 `table`） | 表名，也用作输出子目录名（`/`、`\`、空格换成 `_`）。每张表都写上，免得重名：没写时沿用共用设置里的表名（`--table` 或 `analyze.name`），共用设置也没有时才用 `table1`、`table2`…… |
| `pairs` | 必填。快照对的列表，每项 `{left: 旧, right: 新}`，两项都要有 |
| `key`、`exclude`、`ignore`、`on_duplicate`、`delete_values`、`group_by`、`checkpoint_days_year1`、`checkpoint_days_later`、`retention_years`、`max_read_full`、`format` | 和 [diff / delta / analyze](#diff--delta--analyze) 段相同。写了就**替换**共用的值（列表也是整个替换），没写就沿用共用的值。表里的 `format` 同时设两边，并且优先于顶层的 `left.format`、`right.format` |

- 表的字段优先于命令行参数：命令行的 `--key`、`--exclude` 等先和共用设置合并，再被每张表自己写的字段覆盖。
- 文件里有 `tables:` 时，顶层的 `left`、`right` 和命令行的 `--left`、`--right` 不起作用（但 `left.csv`、`right.csv` 这类读法设置仍然对每一对生效）。
- 一张表的多对快照合在一起统计，报告里另有每一对的结果。

## 命令行和作业文件的优先级

1. 先读作业文件。
2. 再用命令行参数覆盖：
    - `--ignore`、`--exclude` 是**追加**到文件里的列表上；
    - `--compare`、`--key` 和其他参数是**替换**；
    - 开关类参数只在传了的时候生效：`--case-insensitive`、`--overwrite` 等把设置打开，`--no-disk-check`、`--no-auto-dictionary` 把设置关掉；不传时沿用文件里的值。命令行没有办法把文件里打开的 `case_insensitive`、`overwrite` 等关掉，要改文件。
3. `analyze` 的 `tables:` 里每张表的字段最后生效，见上一节。

作业文件内部，同一设置写在几处时：`columns.key` / `columns.exclude` 优先于 `diff:` / `delta:` / `analyze:` 段；`columns.ignore` 优先于这几段的 `ignore`；`compare.columns` 优先于 `columns.compare`；`left.format` / `right.format` 优先于 `delta.format`。
