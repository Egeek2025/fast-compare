# 按行身份比对（fastcmp diff --key）和自动分析报告（fastcmp analyze）

两天的全量快照比一次，得到“新增 / 修改（改了哪些列）/ 删除”，用来把每日全量分区改存成“检查点全量 + 每日变更”，并在动手前自动评估每张表值不值得改、能省多少。

## 怎么认定“同一行”：三种方式

| 方式 | 参数 | 结果 |
|---|---|---|
| 有主键 | `--key id` 或 `--key a,b`（复合主键） | 按主键配对：只在新的一边是新增 I，只在旧的一边是删除 D，两边都有且比较列不同是修改 U（`fc_changed` 列出改了哪些列） |
| 没有主键，全字段 | 不给 `--key` | 整行就是身份，按多重集合比：每个不同的行，哪边多几份就是几条 I 或 D（`fc_count`），没有修改 |
| 没有主键，全字段减去排除的列 | 不给 `--key`，加 `--exclude etl_time,plat_*` | 身份是排除后的其余列；排除的列不参与比较，但照样写进输出 |

`--exclude` 在有主键时同样可用：排除的列不算变化（例如只有 etl_time 变了的行算未变），但 I / U 行里带着新值。`--ignore` 是完全去掉某些列（不比较也不输出）。两者都支持 `*`、`?` 通配。

比较规则和 `fastcmp diff` 相同：NULL 等于 NULL，-0.0 等于 0.0，所有 NaN 相等，两边类型按同一套规则对齐。主键里有 NULL 时，NULL 也当一个值来配对（和 SQL 的 `<=>` 一样），报告里会单独统计这样的行数。

### 主键重复怎么办（`--on-duplicate`）

| 取值 | 做法 |
|---|---|
| `fail`（默认） | 遇到第一个重复的键就报错退出（退出码 2，不留输出），错误信息里有这个键的值 |
| `separate` | 重复键的所有行（两边的）写到 `duplicates/`，带 `fc_side`；这些键不产生 I / U / D |
| `multiset` | 在同一个键里，比较列完全相同的行两两抵消，剩下的旧行记 D（带整行），新行记 I，不配成 U |

报告总会统计两边各有多少个重复键、涉及多少行，并给出最多 20 个例子；`fastcmp analyze` 默认用 `fail`，评估一张没把握的表时建议加 `--on-duplicate multiset`。

## 输出（`fastcmp diff -o DIR`）

`fastcmp delta` 是 `fastcmp diff` 的旧名字，两个写法完全相同。

```
DIR/data/part-NNNNN.parquet     结果表
DIR/duplicates/...              只在 --on-duplicate separate 且有重复键时
DIR/stats/part-00000.parquet    统计表，一行
DIR/create_table.sql            Hive 建表语句
DIR/report.md  report.json      分析报告（见下）
DIR/summary.json  schema.json  _SUCCESS
```

结果表先是源表的列（排除的列也在，`--ignore` 的不在），后面是 `fc_op`（I / U / D）、`fc_side`（`left` / `right`，这一行的值取自哪一边）、`fc_count`（份数，有主键时总是 1）、`fc_changed`（U 行改了的列名，逗号分隔，其余为 NULL）。

- **删除怎么表示**：D 行带旧行的全部值。有主键时加 `--key-only-deletes` 则只有主键列有值、其余为 NULL（“墓碑”，文件更小）。没有主键时 D 行总是带整行（身份列就是整行），`fc_count` 是删掉几份，排除列的值取自旧的一边。
- **修改**：U 行是新值的整行，加改了的列名。
- 退出码：0 两边一样，1 有变化，2 出错。输出目录先写临时目录再整体改名（S3 上最后写 `_SUCCESS`）。

## 怎样用变更重建某一天

有主键（存储方案里的 `part='F'` 检查点 + `part='C'` 变更，`fc_op` 区分）：前一天的快照里去掉变更里出现过的主键，再加上 I 和 U 行。

```sql
SELECT s.* FROM snap_prev s LEFT ANTI JOIN chg c ON s.id <=> c.id
UNION ALL
SELECT <列> FROM chg c WHERE c.fc_op IN ('I', 'U')
```

跨多天时按主键取最后一次变更（`row_number() over (partition by 主键 order by ds desc)`），最后一次是 D 的丢掉，这就是方案文档里视图的写法。

没有主键：快照是多重集合，按身份列计份数：检查点里每行 +1，之后每天 I 加 `fc_count` 份、D 减 `fc_count` 份，结果为正的行按份数展开。

```sql
SELECT <身份列>, sum(n) AS n FROM (
  SELECT <身份列>, 1 AS n FROM ckpt
  UNION ALL SELECT <身份列>, CASE fc_op WHEN 'I' THEN fc_count ELSE -fc_count END FROM chg WHERE ds BETWEEN ...)
GROUP BY <身份列> HAVING sum(n) > 0
-- 再用 explode(sequence(1, n)) 展开成 n 行
```

排除的列（如 etl_time）在没有主键时不属于身份，重建出来的是当初写入那份的值。同一身份有好几份、排除列又各不相同时，比对先让排除列也完全相同的份数抵消，多出来的份数从剩下的行里取，所以输出的排除列一定是那一边真实存在的值。

端到端测试（`tests/e2e_delta.py`、`spark/tests/test_spark_delta.py`）对三种方式都做了这一步：用旧快照加变更重建，必须和新快照逐行一致。

## 分析报告（`fastcmp analyze`）

只做比对、不写变更行，输出 `report.md`（给人看，中文）和 `report.json`。不给 `-o` 时把报告打印到屏幕。

报告内容：

- 新增 / 修改 / 删除 / 未变的行数和占新全量的比例；
- 每列被改动的行数、占修改行和匹配行的比例，以及“只改了这一列”的行数（排除这一列后这些行就不算修改）。几乎每条修改都改了的列会标出来，通常是时间戳或平台字段，适合放进 `--exclude`；
- 每条修改行平均改了几列，以及改动列数的分布；
- 主键是否唯一（重复键个数、行数、例子），主键含 NULL 的行数；
- 可选按一列分组（`--group-by create_time:month`，日期、时间戳或文本列可按天 / 月 / 年截取）：每组的行数、新增、修改、删除和变化占比，用来看变化是否集中在最近创建的记录；
- 存储估算：变更分区约为“变化行占比 × 全量大小”（全量大小取新一边输入文件的大小），按“近 1 年每 7 天一个检查点、之后每 30 天一个”估算 10 年要存几份全量、比每天存全量省多少，并给出读某一天最多读 4 份全量时可设的检查点间隔。这些参数都能改：`--checkpoint-days`、`--checkpoint-days-later`、`--retention-years`、`--max-read`。

### 多张表一起评估

```yaml
# fastcmp analyze -c tables.yaml -o /reports/2026-12
columns:
  exclude: [src_dt, data_dt, etl_time, "plat_*"]   # 所有表共用
analyze:
  on_duplicate: multiset
  checkpoint_days_year1: 7
tables:
  - name: ods.customer
    key: [cust_id]
    group_by: create_time:month
    pairs:
      - {left: hdfs:///warehouse/ods.db/customer/ds=2026-12-17, right: hdfs:///warehouse/ods.db/customer/ds=2026-12-18}
      - {left: hdfs:///warehouse/ods.db/customer/ds=2026-12-18, right: hdfs:///warehouse/ods.db/customer/ds=2026-12-19}
  - name: ods.order_snapshot        # 没有主键：整行（减排除列）作身份
    format: orc
    pairs:
      - {left: hdfs:///warehouse/ods.db/order_snapshot/ds=2026-12-18, right: hdfs:///warehouse/ods.db/order_snapshot/ds=2026-12-19}
```

每张表一个子目录（`report.md`、`report.json`，几对日期合在一起统计，`pairs` 里另有每一对的结果），顶层 `summary.md` / `summary.json` 按“10 年能省的比例 × 全量大小”从大到小排序。

## 在 Spark 上跑

```python
from pyspark.sql import DataFrame
def arr(xs):
    a = spark.sparkContext._gateway.new_array(spark._jvm.java.lang.String, len(xs))
    for i, x in enumerate(xs): a[i] = x
    return a
NkDelta = spark._jvm.io.fastcompare.spark.NkDelta
old = spark.table("ods.customer").where("ds = '2026-12-18'").drop("ds")
new = spark.table("ods.customer").where("ds = '2026-12-19'").drop("ds")
# 变更行（列名和 0.2 的 fastcmp delta 一样：_op、_count、_changed 在前）；key 传 None 就是没有主键
chg = DataFrame(NkDelta.delta(old._jdf, new._jdf, arr(["cust_id"]), arr(["etl_time", "plat_*"]), 200), spark)
chg.write.mode("overwrite").orc("hdfs:///warehouse/store_hot.db/customer_hist/ds=2026-12-19/part=C")
# 报告：返回 [JSON, Markdown]
rep = NkDelta.analyze(old._jdf, new._jdf, arr(["cust_id"]), arr(["etl_time"]), 200, "ods.customer")
```

完整参数：`delta(left, right, key, exclude, numPartitions, spillDir, nativePartitions, onDuplicate, deleteValues)`，`analyze(left, right, key, exclude, numPartitions, spillDir, nativePartitions, onDuplicate, groupBy, table, leftBytes, rightBytes, checkpointDaysYear1, checkpointDaysLater, retentionYears, maxReadFull)`。两边按列名对齐（不区分大小写），类型必须相同。`onDuplicate` 为 `separate` 时，重复键的行以 `_op` = XL（旧的一边）或 XR（新的一边）输出。Spark 上的 `groupBy` 只接受列名：要按月分组，先在两边加一列 `date_format(create_time, 'yyyy-MM')`，并把它放进 exclude。

## 速度（2000 万行对 2000 万行）

数据由 `bench/gen_snapshots.py` 生成：主键 + 40 个值列（BIGINT、DOUBLE、DECIMAL(18,2)、STRING、DATE、TIMESTAMP 混合）+ etl_time + plat_dt，Parquet zstd，每边约 3.6 GB。新的一边 2% 的行删除、2% 新增、39% 的行改了 1～3 列，etl_time 每行都变。机器：4 核、15 GB 内存；每次运行前清空页缓存。

| 做法 | 2000 万行 × 40 列 | 500 万行 × 140 列 |
|---|---|---|
| fastcmp delta（按主键，写变更） | 58 秒，峰值内存 2.5 GB | 55 秒，5.5 GB |
| fastcmp analyze（只出报告） | 44 秒 | 43 秒 |
| fastcmp delta（没有主键，整行减排除列） | 64 秒 | |
| Spark NkDelta.delta，写 Parquet | 135 秒 | 184 秒 |
| Spark SQL 按主键 FULL OUTER JOIN 算变更列，写 Parquet | 256 秒 | 157 秒 |
| Spark NkDelta.analyze | 101 秒 | 121 秒 |

三种做法的结果逐行一致（Spark `exceptAll` 比较所有输出列，差异 0 行），增删改的行数和每列改动数也等于生成脚本算出的预期值。2000 万行时变更分区实际 1.5 GB，报告估算 1.59 GB。

140 列时 Spark 上大部分时间花在宽行的 shuffle 上（只读、合并、按主键重分区就要 98 秒），这部分 NkDelta 和纯 SQL 一样；nkdiff 本身的配对约 23 秒，写 216 万行变更约 60 秒，所以宽表上 NkDelta 反而比纯 SQL 慢约 18%。列少的时候 NkDelta 快一倍左右。单机 fastcmp 在两种表上都最快：按 140 列线性推算，3 千万行一天约 5～6 分钟（4 核），落盘空间约为两边 Parquet 的 3 倍。原始记录在 `results/delta_20m.txt`。
