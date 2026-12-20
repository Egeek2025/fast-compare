# nkdiff-spark：在 Spark 上分布式跑无主键比对

Spark 先按所有比对列的哈希把两边的行 shuffle 到同一个分区，再在每个分区里用 nkdiff（C++，经 JNI）做 +1/−1 抵消。
结果和 fastcmp 一样：每个不同的差异行一行，`_side`（`left` 或 `right`，哪一边多）、`_count`（多几份），后面是比对的列。

规则和 fastcmp 相同：NULL 等于 NULL，-0.0 等于 0.0（输出为 0.0），所有 NaN 相等，重复行按次数比。

## 用法

```python
from pyspark.sql import DataFrame
left = spark.table("cat.db.t").where("dt = '2026-12-18'").drop("dt", "etl_time")
right = spark.table("cat.db.t").where("dt = '2026-12-19'").drop("dt", "etl_time")
diff = DataFrame(spark._jvm.io.fastcompare.spark.NkDiff.diff(left._jdf, right._jdf, 200, None, 16), spark)
diff.write.parquet("hdfs:///audit/diff_20261219")
```

Scala/Java 直接调用 `io.fastcompare.spark.NkDiff.diff(left, right, numPartitions)`，或 `diff(left, right, numPartitions, spillDir, nativePartitions)`：

- `numPartitions`：shuffle 分区数，每个分区一个任务。每个分区的数据要放得进该任务的内存（不落盘时），一般按每分区 100～300 MB 估算。
- `spillDir`：`null` 表示任务内的数据放内存；给一个各执行器本地都有的目录则落盘，任务结束自动删除。
- `nativePartitions`：任务内再分的子分区数（2 的幂），同一时间只有一个子分区建哈希表，默认 16。

nkdiff 的内存在 JVM 堆外，Spark 不计入，所以要相应调大 `spark.executor.memoryOverhead`（不落盘时约为每个分区数据量 × 每执行器并发任务数）。

两边列数、列名（不区分大小写）和类型必须一致。支持 BIGINT、INT、SMALLINT、TINYINT、DOUBLE、FLOAT、BOOLEAN、STRING、BINARY、DATE、TIMESTAMP、TIMESTAMP_NTZ、DECIMAL(≤18)；嵌套类型和更宽的 DECIMAL 会直接报错。

## 按主键比对：NkDelta

`io.fastcompare.spark.NkDelta` 和 `fastcmp delta` / `analyze` 一样：按主键（或没有主键时按整行、整行减排除列）把两边 shuffle 到同一分区，每个分区里用 nkdiff 的 KeyedDiff 配对。`delta(...)` 返回 `_op`（I / U / D）、`_count`、`_changed` 加表的列；`analyze(...)` 不输出行，各任务的统计在 driver 上合并后返回报告 `[JSON, Markdown]`。用法和参数见 [../docs/delta_and_report.md](../docs/delta_and_report.md)。

测试：`python tests/test_spark_delta.py build/nkdiff-spark.jar`，有主键时和 Spark SQL 按主键 `FULL OUTER JOIN`（`<=>`）的结果逐行比（含改了哪些列），没有主键时和 `EXCEPT ALL` 比，并用变更重建新快照核对；Spark 3.5.2（Java 17）上 29 项全部通过。速度测试脚本是 `tests/bench_delta.py`。

## 构建与部署

```
SPARK_JARS=$SPARK_HOME/jars ./build.sh        # 输出 build/nkdiff-spark.jar 和 build/libnkdiff_spark.so
spark-submit --jars build/nkdiff-spark.jar ...
```

- 需要 g++（C++17）、gcc（编 LZ4）和 JDK 17 以上的 javac（产出 Java 17 字节码）。
- .so 会打进 jar 的 `native/linux-x86_64/` 或 `native/linux-aarch64/`，执行器按自己的架构加载，所以只发 jar 即可。x86 和 ARM 各编一次，把两个 `native/` 目录合进同一个 jar，混合集群也能用一个 jar：每种架构上 `NATIVE_ONLY=1 ./build.sh` 只编 .so，再用 `NATIVE_DIR=<合并后的 native 目录> ./build.sh` 打包（见 [../docs/build.md](../docs/build.md)）。Release 里的 `nkdiff-spark-<版本>.jar` 就是这样做的，两个 .so 都在 CentOS 7（glibc 2.17）上编译，按 Spark 3.5 编译和测试。
- .so 静态链接了 libstdc++，只依赖 glibc：在集群里最老的系统上编译即可。
- 也可以用 `--files libnkdiff_spark.so` 或系统属性 `-Dnkdiff.lib=/abs/path` 指定。
- 按 Spark 大版本分别编译：3.5.5 和 4.3.0 各编了一次，各自测试通过；没有测过一个 jar 跨版本使用。

## 测试

```
python tests/test_spark.py build/nkdiff-spark.jar
```

12 个用例，每个都和 Spark SQL 的 `GROUP BY 所有列 + SUM(±1)` 结果逐行比对：NULL 位置、空串、-0.0、NaN、重复行、空表、顺序不同；6 组随机数据覆盖全部支持的类型、1～32 个分区、内存和落盘两种方式；类型不一致和嵌套类型报错。Spark 4.3（Java 21）和 Spark 3.5.5（Java 17）上都全部通过。

## 速度（本机 4 核，2000 万行对 2000 万行，60% 的行有改动，同一 JVM 热身后）

| 做法 | 只计算 | 计算并写 Parquet |
|---|---|---|
| nkdiff-spark（Spark 4.3，64 分区） | 7～8 秒 | 14～16 秒 |
| Spark SQL GROUP BY（Spark 4.3） | 22～25 秒 | 28～32 秒 |
| Spark SQL GROUP BY + Gluten 1.8（Spark 3.5） | 10～12 秒 | 15 秒 |
| fastcmp 单机 | | 10.9 秒 |

nkdiff-spark 的结果和 GROUP BY 逐行一致（两边各多出 11,994,499 行）。

## 速度：1 亿行对 1 亿行（同一台 4 核、15 GB 内存的机器）

数据和 `results/fastcmp_100m.txt` 用的是同一个生成脚本 gen.py（脚本本身不在仓库里），每边 1 亿行 Parquet（3.0 GB 和 3.7 GB），60% 的行有改动，约 1% 是完全重复的行。输出写 zstd Parquet，每次运行前清空页缓存。Spark 4.3.0，local[4]，driver 堆 8 GB，nkdiff 不落盘。

| 做法 | 耗时 | 峰值内存 | 磁盘 |
|---|---|---|---|
| fastcmp 单机（128 分区） | 62 秒（读+哈希+落盘 24 秒，抵消+写出 38 秒） | 1.9 GB | 落盘 21.6 GB |
| nkdiff-spark，64 分区 | 124 秒（map 约 49 秒，抵消+写出约 71 秒）；含 Spark 启动 135 秒 | 6.4 GB | shuffle 9.7 GB |
| nkdiff-spark，256 分区 | 135 秒；含 Spark 启动 144 秒 | 6.2～6.7 GB | shuffle 9.8 GB |

三次结果都用配套的校验脚本 verify.py 按生成规则算出的预期结果逐行核对，完全一致：两边各多出 59,991,272 行（左 59,633,211 个不同行，右 59,940,249 个）。峰值内存是进程树的 RSS 合计，磁盘是运行期间根分区多用的最大值。原始记录见 `results/bench_100m.txt`。

单机上 nkdiff-spark 比 fastcmp 慢约 2 倍，多出来的是 Spark 的 shuffle（排序、压缩、行格式）和行列转换。所以一台机器能跑完时用 fastcmp 更快、更省内存；nkdiff-spark 的用处是把比对分到多台机器上，集群上的速度还没有测过。
