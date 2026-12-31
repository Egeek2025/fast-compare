# Spark 接口

`nkdiff-spark` jar 把 fastcmp 的比对放到 Spark 上分布式运行：两边的行先按哈希（或按主键）shuffle 到同一个分区，再在每个分区里经 JNI 调用 C++ 的 nkdiff 抵消或配对。比较规则和 fastcmp 相同：NULL 等于 NULL，`-0.0` 等于 `0.0`（输出为 `0.0`），所有 NaN 相等，重复行按份数比。

| 类和方法 | 对应的命令 | 返回 |
|---|---|---|
| `io.fastcompare.spark.NkDiff.diff` | `fastcmp diff` | DataFrame：`_side`、`_count`、比较的列 |
| `io.fastcompare.spark.NkDelta.delta` | `fastcmp delta` | DataFrame：`_op`、`_count`、`_changed`、表的列 |
| `io.fastcompare.spark.NkDelta.analyze` | `fastcmp analyze` | `String[]`：`{报告 JSON, 报告 Markdown}` |

单机放得下时，fastcmp 比 Spark 快约一倍、更省内存（数字见[按主键比对和分析报告](delta_and_report.md#速度2000-万行对-2000-万行)）。Spark 接口的用处是数据已经在 Spark 里，或者要分到多台机器上算。

## 部署

```bash
spark-submit --jars nkdiff-spark-0.2.1.jar ...
pyspark      --jars nkdiff-spark-0.2.1.jar
```

- jar 里带 x86_64 和 aarch64 两种 JNI 库，执行器按自己的架构加载，不用另外分发 .so。
- 加载顺序：系统属性 `-Dnkdiff.lib=/绝对路径/libnkdiff_spark.so`；用 `--files` 分发的 `libnkdiff_spark.so`；jar 里的 `native/linux-<架构>/`；最后是 `java.library.path`。
- 按 Spark 3.5 编译和测试（Java 17 字节码）。其他 Spark 大版本按[构建指南](build.md#spark-jni-库和-jar)重新编译 jar。
- JNI 库只依赖 glibc 2.17 以上。

**内存**：nkdiff 的内存在 JVM 堆外，Spark 不计入。要相应调大 `spark.executor.memoryOverhead`：不落盘时约为“每个分区的数据量 × 每个执行器同时跑的任务数”。分区数一般按每个分区 100～300 MB 估。也可以给 `spillDir` 让任务把数据落到执行器本地盘。

## NkDiff.diff

```java
Dataset<Row> NkDiff.diff(Dataset<Row> left, Dataset<Row> right, int numPartitions)
Dataset<Row> NkDiff.diff(Dataset<Row> left, Dataset<Row> right, int numPartitions,
                         String spillDir, int nativePartitions)
```

| 参数 | 说明 |
|---|---|
| `left`、`right` | 两边的 DataFrame。**按位置**配对：列数必须相同，同一位置的列名必须相同（不区分大小写）、类型必须完全相同 |
| `numPartitions` | shuffle 分区数，每个分区一个任务 |
| `spillDir` | `null`：任务内的数据放内存；给一个每个执行器本地都有的目录则落盘，任务结束自动删除。三参数版本是 `null` |
| `nativePartitions` | 任务内再分的子分区数（2 的幂），同一时间只有一个子分区建哈希表。三参数版本是 16 |

返回的 DataFrame：`_side`（string，`left` / `right`）、`_count`（bigint），后面是左边的列，类型不变。

和 fastcmp 不同，这里没有 `ignore`、`rename`、类型统一：先在 DataFrame 上 `drop`、`select`、`cast` 好，再传进来。

```python
from pyspark.sql import DataFrame
NkDiff = spark._jvm.io.fastcompare.spark.NkDiff
left  = spark.table("ods.orders").where("ds = '2026-12-18'").drop("ds", "etl_time")
right = spark.table("ods.orders").where("ds = '2026-12-19'").drop("ds", "etl_time")
right = right.select(*left.columns)          # 按位置配对，先把列顺序对齐
diff = DataFrame(NkDiff.diff(left._jdf, right._jdf, 200, None, 16), spark)
diff.write.mode("overwrite").parquet("hdfs:///audit/orders_diff/ds=2026-12-19")
```

```scala
import io.fastcompare.spark.NkDiff
val d = NkDiff.diff(left.drop("dt", "etl_time"), right.drop("dt", "etl_time"), 200)
```

## NkDelta.delta

```java
Dataset<Row> NkDelta.delta(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                           int numPartitions)
Dataset<Row> NkDelta.delta(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                           int numPartitions, String spillDir, int nativePartitions,
                           String onDuplicate, boolean deleteValues)
```

| 参数 | 说明 |
|---|---|
| `left`、`right` | 旧快照、新快照。**按列名**配对（不区分大小写），列数必须相同，对应列的类型必须完全相同 |
| `key` | 主键列；`null` 或空数组表示没有主键，按整行（减排除列）认定同一行 |
| `exclude` | 不参与比较、但输出的列，支持 `*`、`?` 通配；可以是 `null` |
| `numPartitions` | shuffle 分区数 |
| `spillDir`、`nativePartitions` | 同 `NkDiff.diff`；五参数版本是 `null`、16 |
| `onDuplicate` | `fail`（默认，`null` 也是）、`separate`、`multiset`。`separate` 时重复主键的行以 `_op` = `XL`（旧的一边）或 `XR`（新的一边）出现在结果里 |
| `deleteValues` | 有主键时 D 行是否带旧值；五参数版本是 `false`（只有主键列有值） |

返回的列是 `_op`、`_count`、`_changed`，后面是表的列。这是 fastcmp 0.2 的布局；fastcmp 0.3 的结果表改成了源表的列在前、`fc_op`、`fc_side`、`fc_count`、`fc_changed` 在后，Spark 接口还没有跟着改。

```python
def arr(xs):
    """Python 列表转成 Java 的 String[]"""
    a = spark.sparkContext._gateway.new_array(spark._jvm.java.lang.String, len(xs))
    for i, x in enumerate(xs):
        a[i] = x
    return a

NkDelta = spark._jvm.io.fastcompare.spark.NkDelta
old = spark.table("ods.customer").where("ds = '2026-12-18'").drop("ds")
new = spark.table("ods.customer").where("ds = '2026-12-19'").drop("ds")
chg = DataFrame(NkDelta.delta(old._jdf, new._jdf, arr(["cust_id"]), arr(["etl_time", "plat_*"]), 200), spark)
chg.write.mode("overwrite").orc("hdfs:///warehouse/store_hot.db/customer_hist/ds=2026-12-19/part=C")

# 没有主键、重复行按份数比、D 行带整行
chg2 = DataFrame(NkDelta.delta(old._jdf, new._jdf, None, arr(["etl_time"]), 200, None, 16, "multiset", True), spark)
```

## NkDelta.analyze

```java
String[] NkDelta.analyze(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                         int numPartitions, String table)
String[] NkDelta.analyze(Dataset<Row> left, Dataset<Row> right, String[] key, String[] exclude,
                         int numPartitions, String spillDir, int nativePartitions, String onDuplicate,
                         String groupBy, String table, long leftBytes, long rightBytes,
                         int checkpointDaysYear1, int checkpointDaysLater, int retentionYears,
                         double maxReadFull)
```

不输出行，各任务的统计在 driver 上合并后生成报告，返回 `{JSON, Markdown}`，内容和 `fastcmp analyze` 的 `report.json`、`report.md` 相同。

| 参数 | 说明 |
|---|---|
| `left` … `onDuplicate` | 同 `delta`。**注意**：六参数的简短版本 `onDuplicate` 是 `multiset`，而 `fastcmp analyze` 默认是 `fail` |
| `groupBy` | 按这一列分组统计；只接受列名（不能写 `:month`）。要按月分组，先在两边加一列 `date_format(create_time, 'yyyy-MM')`，并把它放进 `exclude` |
| `table` | 报告里的表名 |
| `leftBytes`、`rightBytes` | 两边快照的存储大小，用于存储估算；负数表示从 DataFrame 读的文件大小加总（读不到时是 0） |
| `checkpointDaysYear1`、`checkpointDaysLater`、`retentionYears`、`maxReadFull` | 存储估算的参数，简短版本是 7、30、10、4.0 |

```python
rep = NkDelta.analyze(old._jdf, new._jdf, arr(["cust_id"]), arr(["etl_time"]), 200, "ods.customer")
report_json, report_md = rep[0], rep[1]
print(report_md)
```

## 支持的类型

BIGINT、INT、SMALLINT、TINYINT、DOUBLE、FLOAT、BOOLEAN、STRING、BINARY、DATE、TIMESTAMP、TIMESTAMP_NTZ、DECIMAL（精度 ≤ 18）。嵌套类型和更宽的 DECIMAL 会直接报错；要比较时先转换（比如 `to_json(col)`、`cast(x as string)`）。

## 测试和速度

仓库里的 `spark/tests/test_spark.py`、`test_spark_delta.py` 把结果和 Spark SQL（`GROUP BY` + `SUM(±1)`、按主键 `FULL OUTER JOIN`、`EXCEPT ALL`）逐行比对。速度数字见 `spark/README.md` 和[按主键比对和分析报告](delta_and_report.md#速度2000-万行对-2000-万行)。
