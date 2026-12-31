# 快速上手

下面用两个小 CSV 文件把 `diff` 和 `analyze` 都跑一遍。假设 `fastcmp` 已经在 PATH 里（见[安装](install.md)）。

## 准备数据

```bash
mkdir -p /tmp/fc/l /tmp/fc/r && cd /tmp/fc
printf 'id,name,amount\n1,a,1.5\n2,b,2.5\n3,c,3.5\n3,c,3.5\n4,,\n' > l/part-0.csv
printf 'id,name,amount\n1,a,1.5\n2,b,9.5\n3,c,3.5\n5,e,5.5\n4,,\n'  > r/part-0.csv
```

左边 `(3,c,3.5)` 有两份，右边只有一份；`id=2` 的金额不同；右边多了 `id=5`。

`--left`、`--right` 可以是一个文件，也可以是一个目录（目录下的文件都读，`_` 和 `.` 开头的跳过）。

## diff：不给主键，按整行比

```bash
fastcmp diff --left l --right r -o out_diff
```

屏幕上打印：

```
different: left 5 rows, right 5 rows: 2 I, 0 U, 2 D, 3 unchanged
output: /tmp/fc/out_diff  (... s)
```

退出码是 1（有差异）。两边一样时打印 `identical`，退出码 0；出错时退出码 2。脚本里可以这样用：

```bash
fastcmp diff --left l --right r -o out_diff --overwrite
case $? in
  0) echo "一致" ;;
  1) echo "有差异，见 out_diff/data/" ;;
  *) echo "出错" ;;
esac
```

结果表在 `out_diff/data/part-*.parquet`，先是源表的字段，后面是 fastcmp 加的四列：

| id | name | amount | fc_op | fc_side | fc_count | fc_changed |
|---|---|---|---|---|---|---|
| 2 | b | 2.5 | D | left | 1 | NULL |
| 3 | c | 3.5 | D | left | 1 | NULL |
| 2 | b | 9.5 | I | right | 1 | NULL |
| 5 | e | 5.5 | I | right | 1 | NULL |

- `fc_op`：`D` 是只在左边（旧的一边）有的行，`I` 是只在右边（新的一边）有的行。
- `fc_side`：这一行取自哪一边。两个系统对账时看它更直观。
- `fc_count`：份数。左边多出的是一份 `(3,c,3.5)`，因为两边各有一份已经抵消。
- 没有主键时分不出修改：`id=2` 的金额改了，显示成一条 D（旧值）加一条 I（新值）。

可以用任何能读 Parquet 的工具看，比如 DuckDB：

```bash
duckdb -c "select * from 'out_diff/data/*.parquet' order by fc_side, id"
```

两边都是 CSV 时默认按文本比，所以 `1.5` 和 `1.50` 算不同。一边是 Parquet / ORC 时，CSV 按另一边的类型解析后再比。规则见[比对规则](rules.md)。

## diff --key：按主键看增删改

```bash
fastcmp diff --left l --right r --key id --on-duplicate separate -o out_key
```

| id | name | amount | fc_op | fc_side | fc_count | fc_changed |
|---|---|---|---|---|---|---|
| 2 | b | 9.5 | U | right | 1 | amount |
| 5 | e | 5.5 | I | right | 1 | NULL |

- `id=5` 是新增（I），`id=2` 是修改（U，`fc_changed` 是 `amount`，这一行是新值）。删除的行（D）带着旧行的全部值。
- 左边 `id=3` 有两行，主键重复。默认（`--on-duplicate fail`）遇到重复主键会报错退出；这里用 `separate`，把重复主键的行单独写到 `out_key/duplicates/`，不参与增删改。

没有主键的表不给 `--key`，按整行认定同一行；只有部分列（比如 `etl_time`）每天都变时，用 `--exclude etl_time` 把它们排除在身份之外。详见[按主键比对和分析报告](delta_and_report.md)。

## 统计和建表

每次运行还会写：

- `stats/`：一行统计，`left_rows`、`right_rows`、`inserts`、`updates`、`deletes`、`unchanged`、`changed_columns`（如 `amount=1`）等。
- `report.md`：中文报告。
- `create_table.sql`：结果表、统计表的 Hive 建表语句。加 `--beeline jdbc:hive2://主机:10000/库` 时，比对完直接用 beeline 执行；按天跑时加 `--hive-partition dt=20261231`，每天加一个分区。见[命令行参考：建表](cli.md#fastcmp-diff)。

## analyze：变化有多大、值不值得改存储

```bash
fastcmp analyze --left l --right r --key id --on-duplicate multiset
```

不给 `-o` 时直接把中文报告打印到屏幕；给 `-o DIR` 时写 `DIR/report.md` 和 `DIR/report.json`。报告里有增删改的比例、每列改了多少行、主键是否唯一，以及“检查点 + 每日变更”的存储估算。

## 写成作业文件

参数多了可以写进 YAML，用 `-c` 指定。命令行参数会覆盖文件里的同名设置。

```yaml
# job.yaml
left:  {uri: /tmp/fc/l}
right: {uri: /tmp/fc/r}
columns:
  ignore: [etl_time]
engine:
  memory_limit: 8GB
output:
  path: /tmp/fc/out_job
  overwrite: true
```

```bash
fastcmp diff -c job.yaml
fastcmp schema -c job.yaml       # 只看列怎样配对、按什么类型比，不读数据
```

所有字段见[作业文件（YAML）参考](config.md)。

## 真实数据上的写法

```bash
# HDFS 上两天的分区，忽略平台字段，结果写回 HDFS
fastcmp diff --left hdfs:///warehouse/ods.db/orders/ds=2026-12-18 \
             --right hdfs:///warehouse/ods.db/orders/ds=2026-12-19 \
             --ignore 'etl_time,plat_*' -o hdfs:///audit/orders_diff/ds=2026-12-19

# S3 上的导出文件对本地的 Parquet，两边列名大小写不同
fastcmp diff --left s3://export/orders_20261218/ --right /data/orders/dt=2026-12-18 \
             --case-insensitive --s3-endpoint http://minio:9000 -o /data/diff/orders_20261218
```

S3 和 HDFS 的设置见[读写 S3 和 HDFS](storage.md)。
