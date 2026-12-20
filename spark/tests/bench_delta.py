"""Times NkDelta against plain Spark SQL on two snapshots made by bench/gen_snapshots.py.

  python bench_delta.py JAR DATA_DIR [--parts 64] [--fastcmp-out DIR]

Runs, each writing Parquet to DATA_DIR/spark_*:
  nkdelta   NkDelta.delta(left, right, key=id, exclude=etl_time,plat_dt)
  sql       FULL OUTER JOIN on id with the changed columns worked out in SQL
  analyze   NkDelta.analyze (report only)
and checks that nkdelta, sql and (if given) fastcmp delta's output agree on
(_op, id, _changed) and on the row values.
"""
import argparse
import json
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def jarr(spark, xs):
    a = spark.sparkContext._gateway.new_array(spark._jvm.java.lang.String, len(xs))
    for i, x in enumerate(xs):
        a[i] = x
    return a


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("jar")
    ap.add_argument("data")
    ap.add_argument("--parts", type=int, default=64)
    ap.add_argument("--fastcmp-out")
    ap.add_argument("--runs", default="nkdelta,sql,analyze")
    a = ap.parse_args()
    spark = (SparkSession.builder.master("local[4]").config("spark.jars", a.jar)
             .config("spark.driver.memory", "8g").config("spark.sql.shuffle.partitions", str(a.parts))
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    left = spark.read.parquet(f"{a.data}/left")
    right = spark.read.parquet(f"{a.data}/right")
    excl = ["etl_time", "plat_dt"]
    cols = [c for c in left.columns if c not in excl and c != "id"]
    NkDelta = spark._jvm.io.fastcompare.spark.NkDelta
    res = {}
    runs = a.runs.split(",")

    if "nkdelta" in runs:
        t0 = time.time()
        d = DataFrame(NkDelta.delta(left._jdf, right._jdf, jarr(spark, ["id"]), jarr(spark, excl), a.parts, None, 16,
                                    "fail", False), spark)
        d.write.mode("overwrite").parquet(f"{a.data}/spark_nkdelta")
        res["nkdelta_write_s"] = round(time.time() - t0, 1)
        print("nkdelta", res["nkdelta_write_s"], flush=True)

    if "sql" in runs:
        t0 = time.time()
        l = left.select(*[F.col(c).alias("l_" + c) for c in left.columns], F.lit(1).alias("l_m"))
        r = right.select(*[F.col(c).alias("r_" + c) for c in right.columns], F.lit(1).alias("r_m"))
        j = l.join(r, F.col("l_id").eqNullSafe(F.col("r_id")), "full_outer")
        ch = F.concat_ws(",", *[F.when(~F.col("l_" + c).eqNullSafe(F.col("r_" + c)), F.lit(c)) for c in cols])
        op = F.when(F.col("l_m").isNull(), "I").when(F.col("r_m").isNull(), "D").otherwise("U")
        out = j.select(op.alias("_op"), F.lit(1).cast("long").alias("_count"),
                       F.when(op == "U", ch).alias("_changed"),
                       *[F.when(op == "D", F.col("l_" + c) if c == "id" else F.lit(None).cast(left.schema[c].dataType))
                         .otherwise(F.col("r_" + c)).alias(c) for c in left.columns])
        out = out.where("_op <> 'U' OR _changed <> ''")
        out.write.mode("overwrite").parquet(f"{a.data}/spark_sql")
        res["sql_write_s"] = round(time.time() - t0, 1)
        print("sql", res["sql_write_s"], flush=True)

    if "analyze" in runs:
        t0 = time.time()
        rep = NkDelta.analyze(left._jdf, right._jdf, jarr(spark, ["id"]), jarr(spark, excl), a.parts, None, 16, "fail",
                              None, "bench", -1, -1, 7, 30, 10, 4.0)
        res["analyze_s"] = round(time.time() - t0, 1)
        rj = json.loads(rep[0])
        res["analyze_counts"] = [rj["inserts"], rj["updates"], rj["deletes"]]
        print("analyze", res["analyze_s"], res["analyze_counts"], flush=True)

    # agreement checks
    key = ["_op", "id", "_changed"]
    def load(p):
        return spark.read.parquet(p)
    sets = {}
    if "nkdelta" in runs:
        sets["nkdelta"] = load(f"{a.data}/spark_nkdelta")
    if "sql" in runs:
        sets["sql"] = load(f"{a.data}/spark_sql")
    if a.fastcmp_out:
        sets["fastcmp"] = load(f"{a.data}/{a.fastcmp_out}/delta")
    names = list(sets)
    for i in range(len(names)):
        for k in range(i + 1, len(names)):
            x, y = sets[names[i]], sets[names[k]]
            common = [c for c in x.columns]
            y = y.select(*common)
            diff = x.exceptAll(y).count() + y.exceptAll(x).count()
            res[f"diff_{names[i]}_vs_{names[k]}"] = diff
            print(names[i], "vs", names[k], "rows differing:", diff, flush=True)
    for n, df in sets.items():
        res[f"counts_{n}"] = {r["_op"]: r["count"] for r in df.groupBy("_op").count().collect()}
    print(json.dumps(res))
    spark.stop()


if __name__ == "__main__":
    main()
