"""Checks NkDiff (Spark + JNI nkdiff) against Spark SQL's exact GROUP BY diff.

Usage: python test_spark.py JAR [--rows N]
Needs pyspark. Every case compares the two results as multisets of
(_side, _count, columns) and must match exactly.
"""
import argparse
import datetime as dt
import decimal
import random
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T


def nk(spark, left, right, parts, spill=None):
    jdf = spark._jvm.io.fastcompare.spark.NkDiff.diff(left._jdf, right._jdf, parts, spill, 16)
    return DataFrame(jdf, spark)


def reference(spark, left, right):
    cols = left.columns
    left.createOrReplaceTempView("ref_l")
    right.createOrReplaceTempView("ref_r")
    q = ", ".join(f"`{c}`" for c in cols)
    return spark.sql(f"""
      select case when n > 0 then 'left' else 'right' end as _side, abs(n) as _count, {q}
      from (select {q}, sum(sg) as n from
            (select {q}, 1 as sg from ref_l union all select {q}, -1 as sg from ref_r)
            group by {q}) where n <> 0""")


def canon(df):
    # -0.0 and 0.0 are one value; nkdiff prints 0.0, GROUP BY keeps whichever came first
    for f in df.schema.fields:
        if isinstance(f.dataType, (T.DoubleType, T.FloatType)):
            df = df.withColumn(f.name, df[f.name] + 0.0)
    return df


def same(a, b):
    a, b = canon(a), canon(b)
    return a.count() == b.count() and a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


SCHEMA = T.StructType([
    T.StructField("l", T.LongType()), T.StructField("i", T.IntegerType()), T.StructField("s", T.ShortType()),
    T.StructField("b", T.ByteType()), T.StructField("d", T.DoubleType()), T.StructField("f", T.FloatType()),
    T.StructField("bo", T.BooleanType()), T.StructField("st", T.StringType()), T.StructField("bi", T.BinaryType()),
    T.StructField("da", T.DateType()), T.StructField("ts", T.TimestampType()),
    T.StructField("de", T.DecimalType(10, 2)),
])


def rand_row(r):
    def maybe(v):
        return None if r.random() < 0.15 else v
    return (maybe(r.randint(-2, 2)), maybe(r.randint(0, 2)), maybe(r.randint(0, 1)), maybe(r.randint(0, 1)),
            maybe(r.choice([0.0, -0.0, 1.5, float("nan")])), maybe(r.choice([0.0, -0.0, 2.5, float("nan")])),
            maybe(r.random() < 0.5), maybe(r.choice(["", "a", "NULL", "ab", "a\u00e9"])),
            maybe(r.choice([b"", b"\x00", b"x"])), maybe(dt.date(2026, 1, 1 + r.randint(0, 1))),
            maybe(dt.datetime(2026, 1, 1, r.randint(0, 1), 0, 0, 123456)),
            maybe(decimal.Decimal(r.choice(["1.20", "1.2", "-0.01", "0"]))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("jar")
    ap.add_argument("--rows", type=int, default=3000)
    a = ap.parse_args()
    spark = (SparkSession.builder.master("local[4]").config("spark.jars", a.jar)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    failures = 0

    def check(name, left, right, parts, spill=None):
        nonlocal failures
        ok = same(nk(spark, left, right, parts, spill), reference(spark, left, right))
        print(("PASS " if ok else "FAIL ") + name, flush=True)
        failures += 0 if ok else 1

    # fixed edge cases
    L = [(1, None, "", float("-0.0")), (1, None, "", 0.0), (None, 1, None, float("nan")), (2, 2, "x", 1.0),
         (2, 2, "x", 1.0), (2, 2, "x", 1.0), (3, 3, "NULL", None)]
    R = [(1, None, "", 0.0), (1, None, "", 0.0), (1, None, None, 0.0), (None, 1, None, float("nan")),
         (2, 2, "x", 1.0), (None, 3, "NULL", None)]
    sch = "a long, b int, c string, d double"
    check("edge cases: NULL position, empty string, -0.0, NaN, duplicates",
          spark.createDataFrame(L, sch), spark.createDataFrame(R, sch), 3)
    e = spark.createDataFrame([], sch)
    check("empty left", e, spark.createDataFrame(R, sch), 2)
    check("both empty", e, e, 2)
    check("identical in another order", spark.createDataFrame(L, sch), spark.createDataFrame(L[::-1], sch), 4)

    # random data over every supported type, small value domains, many duplicates
    for seed in range(6):
        r = random.Random(seed)
        base = [rand_row(r) for _ in range(a.rows)]
        right = [x for x in base if r.random() > 0.2] + [rand_row(r) for _ in range(a.rows // 5)]
        r.shuffle(right)
        parts = [1, 3, 8, 32][seed % 4]
        spill = "/tmp/nkdiff-spark-test" if seed % 2 else None
        check(f"random seed {seed}, {parts} partitions, {'spill to disk' if spill else 'in memory'}",
              spark.createDataFrame(base, SCHEMA), spark.createDataFrame(right, SCHEMA), parts, spill)

    # errors
    try:
        nk(spark, spark.createDataFrame(L, sch), spark.createDataFrame([], "a long, b int, c string, d float"), 2)
        print("FAIL type mismatch was accepted"); failures += 1
    except Exception as ex:
        print("PASS type mismatch rejected:", str(ex).splitlines()[0][:120])
    try:
        x = spark.createDataFrame([([1],)], "a array<int>")
        nk(spark, x, x, 2)
        print("FAIL nested type was accepted"); failures += 1
    except Exception as ex:
        print("PASS nested type rejected:", str(ex).splitlines()[0][:120])

    print("failures:", failures)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
