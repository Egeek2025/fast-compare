# 比对规则

`diff`、`delta`、`analyze` 用同一套规则配对列、统一类型、比较值。比对前可以用 `fastcmp schema` 看每一列最终按什么规则比。

## 列怎样配对

1. 先按 `rename` 改名（`right.ORDER_NO=order_id`）。
2. 去掉 `ignore` 里的列（按改名后的名字，支持 `*`、`?` 通配）。给了 `compare` 时，`compare` 里列出的列不受 `ignore` 影响。
3. 配对：
    - **按列名**（默认）：两边同名的列配成一对，`case_insensitive` 时不区分大小写。右边有两个同名列会报错。只在一边出现的列会报错并列出来，除非给了 `compare`（这时只看 `compare` 里的列）。
    - **按位置**（`match_by: position` / `--by-position`）：两边去掉 `ignore` 的列后按顺序配对，列数必须相同；用左边的列名作输出列名。
4. 选要比较的列：给了 `compare` 时只比这些（顺序也按它），否则比所有配上的列。
5. 嵌套类型（list、struct、map）的列不比较，记在 `summary.json` 的 `columns_skipped` 里；但如果这种列写在 `compare` 里，会报错。

最后一列也不剩时报错 `no columns left to compare`。

## 类型怎样统一

两边的列类型可以不同，按下面的规则统一成一种比较类型（`schema.json` 的 `compared_as`）。输出列在两边类型相同时用源表的类型，不同时用这个比较类型（`written_as`，见[命令行参考：输出格式](cli.md#fastcmp-diff)）。CSV 一边没有自己的类型，按另一边的类型解析。

| 两边的类型 | 比较类型 | `rule` |
|---|---|---|
| 相同的整数类型（包括两边都是 uint64） | 原类型 | `same integer type` |
| 一边 uint64、另一边是别的整数 | decimal(38,0) | `uint64 and another integer: compared as decimal(38,0)` |
| 其他不同宽度的整数 | int64 | `integers widened to int64` |
| 两边都是 float32 | float32 | `float32, compared exactly` |
| 其他浮点组合 | float64 | `float64, compared exactly` |
| 整数和浮点 | float64 | `integer and float: compared as float64` |
| 布尔 | 布尔 | `boolean` |
| 字符串（含字典编码的字符串） | string | `string, compared byte by byte` |
| 二进制 | binary | `binary, compared byte by byte` |
| 字符串和二进制 | binary | `string and binary: compared as bytes` |
| decimal（精度、小数位可以不同） | decimal(38, 两边较大的小数位) | `decimal(38,s), compared by value` |
| 整数和 decimal | decimal(38, decimal 的小数位) | `integer and decimal: compared as decimal(38,s)` |
| 日期 | date32 | `date (days)` |
| 两边都不带时区的时间戳 | 两边较细的单位 | `timestamp without time zone` |
| 至少一边带时区的时间戳 | 较细的单位，UTC | `timestamp in UTC` |
| 一天中的时间（time） | time64，至少微秒 | `time of day` |
| 时长（duration） | 较细的单位 | `duration` |
| 一边全是 NULL（null 类型） | 另一边的类型 | 同另一边 |
| 两边都是 null 类型 | string | `all NULL` |
| 两边都是 CSV | string | `both sides CSV: compared as text` |

- decimal 按值比：`1.20` 等于 `1.2000`。精度超过 38 位的 decimal 报错。
- 时间戳：带时区的按 UTC 时刻比。一边带时区、一边不带时，不带时区的值默认按 UTC 解释，可以用 `compare.normalize.timestamp_tz` 改成别的时区（如 `Asia/Shanghai`）。
- 其他组合（比如一边整数、一边字符串，两边都是 Parquet / ORC）报错 `types cannot be compared without an explicit rule`，错误信息带上两边的类型。可以先在上游统一类型，或者把这一列放进 `ignore`。
- 不支持的非嵌套类型（比如 interval、值不是字符串的字典编码列）报错 `type not supported`。

## 值怎样比较

- **重复行**：按多重集比，同样的行出现几次就算几份。左边 3 份、右边 1 份，就是左边多 2 份。
- **NULL**：NULL 等于 NULL；NULL、空串、0、字符串 `'NULL'` 互不相同。
- **浮点**：按值精确比较（不设误差），`-0.0` 等于 `0.0`，所有 NaN 相等。输出里 `-0.0` 显示为 `0.0`。
- **字符串**：按字节比较，区分大小写和首尾空格。`trim_strings` 去掉首尾空白，`empty_as_null` 把空串当 NULL，这两个只作用于按字符串比较的列。
- **哈希碰撞**：先比 64 位哈希，再比完整的行内容，所以结果是精确的，碰撞不会造成误报或漏报（`summary.json` 的 `hash_collisions` 记录碰到的次数）。

## CSV

- **一边是 CSV**：CSV 按另一边的类型解析后再比。比如另一边是 decimal(10,2)，CSV 里的 `1.5` 就按 1.50 比。
- **两边都是 CSV**：按文本比，`1.0` 和 `1` 不同，`1.5` 和 `1.50` 也不同。
- **NULL 的写法**：默认不加引号的空字段和 `\N` 是 NULL，加引号的 `""` 是空串（Spark、pyarrow、DuckDB 写出的 CSV 都是这样）。Hive 文本表在作业文件里设 `strings_can_be_null: false`：这时字符串列只有 `\N` 是 NULL，空字段是空串。`null_values` 可以改成别的标记。
- **没有表头**：`header: false` 时列名是 `f0`、`f1`……，通常配合按位置配对，或者用 `rename` 改成另一边的列名。
- **压缩**：`.csv.gz`、`.csv.zst` 直接读（只有 CSV 支持这种外层压缩）。
- 分隔符、引号、转义、值里的换行见[作业文件参考](config.md#left--right)。

## delta / analyze 的身份规则

- 有主键（`key`）：按主键配对，主键里的 NULL 也当一个值（和 SQL 的 `<=>` 一样）。主键列必须是参与比较的列，不能同时在 `exclude` 里。
- 没有主键：身份是所有参与比较、又不在 `exclude` 里的列。全被排除时报错。
- `exclude` 的列不参与比较，但写进输出；`ignore` 的列完全去掉。
- 主键重复的处理见 [`--on-duplicate`](cli.md#fastcmp-delta)；没有主键时重复行按份数比，不受它影响。

## Spark 上的区别

Spark 接口（`NkDiff`、`NkDelta`）的值比较规则相同，但不做类型统一：两边对应列的类型必须完全相同，详见 [Spark 接口](spark.md)。
