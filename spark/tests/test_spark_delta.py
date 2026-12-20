"""Checks NkDelta (keyed diff on Spark + JNI) against Spark SQL.

Usage: python test_spark_delta.py JAR

Key mode is compared with a FULL OUTER JOIN on the key (<=>, so NULL keys match), with
the changed columns worked out in SQL; the modes without a key with EXCEPT ALL. Each
case also rebuilds the new snapshot from the old one plus the delta and checks it.
"""
import argparse
import datetime as dt
import decimal
import json
import random
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

FAILS = []


def jarr(spark, xs):
    if xs is None:
        return None
    a = spark.sparkContext._gateway.new_array(spark._jvm.java.lang.String, len(xs))
    for i, x in enumerate(xs):
        a[i] = x
    return a


def delta(spark, l, r, key, exclude, parts, spill=None, dup="fail", delete_values=False):
    NkDelta = spark._jvm.io.fastcompare.spark.NkDelta
    jdf = NkDelta.delta(l._jdf, r._jdf, jarr(spark, key), jarr(spark, exclude), parts, spill, 16, dup, delete_values)
    return DataFrame(jdf, spark)


def analyze(spark, l, r, key, exclude, parts, group=None, dup="multiset"):
    NkDelta = spark._jvm.io.fastcompare.spark.NkDelta
    res = NkDelta.analyze(l._jdf, r._jdf, jarr(spark, key), jarr(spark, exclude), parts, None, 16, dup, group, "t",
                          1000, 1000, 7, 30, 10, 4.0)
    return json.loads(res[0]), res[1]


def check(name, cond, msg=""):
    print(("PASS " if cond else "FAIL ") + name + ("" if cond else ": " + str(msg)))
    if not cond:
        FAILS.append(name)


def canon(df):
    for f in df.schema.fields:
        if isinstance(f.dataType, (T.DoubleType, T.FloatType)):
            df = df.withColumn(f.name, F.col(f.name) + 0.0)
    return df


def same(a, b):
    a, b = canon(a), canon(b)
    return a.count() == b.count() and a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


SCHEMA = T.StructType([
    T.StructField("id", T.LongType()), T.StructField("k2", T.StringType()),
    T.StructField("i", T.IntegerType()), T.StructField("s", T.ShortType()), T.StructField("d", T.DoubleType()),
    T.StructField("f", T.FloatType()), T.StructField("bo", T.BooleanType()), T.StructField("st", T.StringType()),
    T.StructField("bi", T.BinaryType()), T.StructField("da", T.DateType()), T.StructField("ts", T.TimestampType()),
    T.StructField("de", T.DecimalType(10, 2)), T.StructField("etl_time", T.StringType()),
])
VALS = ["i", "s", "d", "f", "bo", "st", "bi", "da", "ts", "de"]


def val(r, c):
    if r.random() < 0.12:
        return None
    return {
        "i": lambda: r.randint(0, 2), "s": lambda: r.randint(0, 1), "d": lambda: r.choice([0.0, -0.0, 1.5, float("nan")]),
        "f": lambda: r.choice([0.0, -0.0, 2.5]), "bo": lambda: r.random() < 0.5, "st": lambda: r.choice(["", "a", "b" * 20]),
        "bi": lambda: bytes([r.randint(0, 2)]), "da": lambda: dt.date(2026, 1, 1) + dt.timedelta(days=r.randint(0, 60)),
        "ts": lambda: dt.datetime(2026, 1, 1, r.randint(0, 3)), "de": lambda: decimal.Decimal(r.randint(0, 300)) / 100,
    }[c]()


def snapshots(seed, n=2000, dups=0, null_keys=0):
    r = random.Random(seed)
    left, right = [], []
    for i in range(n):
        row = {"id": i, "k2": r.choice(["a", "b"]), **{c: val(r, c) for c in VALS}, "etl_time": "e0"}
        left.append(row)
        x = r.random()
        if x < 0.1:
            continue
        nr = dict(row, etl_time="e1")
        if x < 0.5:
            for c in r.sample(VALS, r.randint(1, 3)):
                nr[c] = val(r, c)
        right.append(nr)
    for i in range(n // 10):
        right.append({"id": n + i, "k2": "a", **{c: val(r, c) for c in VALS}, "etl_time": "e1"})
    for i in range(null_keys):
        left.append({"id": None, "k2": f"n{i}", **{c: val(r, c) for c in VALS}, "etl_time": "e0"})
        right.append({"id": None, "k2": f"n{i}", **{c: val(r, c) for c in VALS}, "etl_time": "e1"})
    for i in range(dups):
        left.append(dict(left[i * 7], st="dup"))
        right.append(dict(right[i * 5], st="dup2"))
    r.shuffle(right)
    cols = [f.name for f in SCHEMA.fields]
    return [tuple(x[c] for c in cols) for x in left], [tuple(x[c] for c in cols) for x in right]


def sql_keyed(spark, l, r, key, compared):
    l.createOrReplaceTempView("sl")
    r.createOrReplaceTempView("sr")
    on = " AND ".join(f"l.`{k}` <=> r.`{k}`" for k in key)

    def same_sql(c):
        if c in ("d", "f"):  # NaN = NaN in Spark SQL; -0.0 = 0.0
            return f"(l.`{c}` <=> r.`{c}`)"
        return f"(l.`{c}` <=> r.`{c}`)"
    ch = "concat_ws(',', " + ", ".join(f"CASE WHEN NOT {same_sql(c)} THEN '{c}' END" for c in compared) + ")"
    kcols = ", ".join(f"coalesce(IF(r._m IS NULL, l.`{k}`, r.`{k}`)) AS `{k}`" for k in key)
    return spark.sql(f"""
      SELECT op, {', '.join('`' + k + '`' for k in key)}, ch FROM (
        SELECT CASE WHEN l._m IS NULL THEN 'I' WHEN r._m IS NULL THEN 'D' ELSE 'U' END AS op, {kcols},
               CASE WHEN l._m IS NOT NULL AND r._m IS NOT NULL THEN {ch} END AS ch
        FROM (SELECT *, 1 AS _m FROM sl) l FULL OUTER JOIN (SELECT *, 1 AS _m FROM sr) r ON {on})
      WHERE op <> 'U' OR ch <> ''""")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("jar")
    a = ap.parse_args()
    spark = (SparkSession.builder.master("local[4]").config("spark.jars", a.jar)
             .config("spark.sql.shuffle.partitions", "8").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    cols = [f.name for f in SCHEMA.fields]

    # ---- key mode
    for seed, parts, spill in [(1, 1, None), (2, 7, "/tmp/nkdelta-spill"), (3, 32, None)]:
        lr, rr = snapshots(seed, null_keys=3)
        l, r = spark.createDataFrame(lr, SCHEMA), spark.createDataFrame(rr, SCHEMA)
        key, excl = ["id", "k2"], ["etl_*"]
        got = delta(spark, l, r, key, excl, parts, spill).cache()
        compared = [c for c in cols if c not in key and c != "etl_time"]
        exp = sql_keyed(spark, l, r, key, compared)
        g = got.select(F.col("_op").alias("op"), "id", "k2", F.coalesce("_changed", F.lit("")).alias("ch"))
        e = exp.select("op", "id", "k2", F.coalesce("ch", F.lit("")).alias("ch"))
        check(f"key mode seed {seed}, {parts} partitions{', spill' if spill else ''}", same(g, e),
              f"got {g.count()} exp {e.count()}")
        dels = got.where("_op = 'D'")
        check(f"tombstones seed {seed}", dels.where("st IS NOT NULL OR etl_time IS NOT NULL").count() == 0, "values in D")
        # rebuild: old rows whose key is not in the delta, plus I and U rows
        keep = l.alias("l").join(got.alias("c"), (F.col("l.id").eqNullSafe(F.col("c.id"))) & (F.col("l.k2").eqNullSafe(F.col("c.k2"))), "left_anti")
        add = got.where("_op IN ('I', 'U')").select(*cols)
        check(f"rebuild seed {seed}", same(keep.unionByName(add).drop("etl_time"), r.drop("etl_time")), "")
        upd = got.where("_op = 'U'").select("etl_time").distinct().collect()
        check(f"carried values from the new side seed {seed}", [x[0] for x in upd] in ([], ["e1"]), upd)

    # ---- analyze vs SQL counts
    lr, rr = snapshots(4, null_keys=2)
    l, r = spark.createDataFrame(lr, SCHEMA), spark.createDataFrame(rr, SCHEMA)
    rep, md = analyze(spark, l, r, ["id", "k2"], ["etl_time"], 5, group="k2")
    exp = sql_keyed(spark, l, r, ["id", "k2"], [c for c in cols if c not in ("id", "k2", "etl_time")])
    cnt = {x["op"]: x["count"] for x in exp.groupBy("op").count().collect()}
    check("analyze counts", (rep["inserts"], rep["updates"], rep["deletes"]) == (cnt.get("I", 0), cnt.get("U", 0), cnt.get("D", 0)),
          (rep["inserts"], rep["updates"], rep["deletes"], cnt))
    per_col = {}
    for x in exp.where("op = 'U'").collect():
        for c in x["ch"].split(","):
            per_col[c] = per_col.get(c, 0) + 1
    check("analyze per column", {c["name"]: c["changed"] for c in rep["columns"] if c["changed"]} == per_col,
          (rep["columns"], per_col))
    check("analyze null keys", rep["key_quality"]["null_key_rows"] == {"left": 2, "right": 2}, rep["key_quality"])
    g = {x["value"]: x["rows_right"] for x in rep["groups"]}
    check("analyze groups", g == {x["k2"]: x["count"] for x in r.groupBy("k2").count().collect()}, g)
    check("analyze markdown", "## 行数" in md, md[:100])

    # ---- duplicates
    lr, rr = snapshots(5, dups=6)
    l, r = spark.createDataFrame(lr, SCHEMA), spark.createDataFrame(rr, SCHEMA)
    try:
        delta(spark, l, r, ["id", "k2"], ["etl_time"], 4).count()
        check("duplicates fail", False, "no error")
    except Exception as e:  # noqa: BLE001
        check("duplicates fail", "duplicate key" in str(e), str(e)[:200])
    sep = delta(spark, l, r, ["id", "k2"], ["etl_time"], 4, dup="separate")
    # every row of a key that is duplicated on either side, from both sides
    dk = l.groupBy("id", "k2").count().where("count > 1").select("id", "k2").union(
        r.groupBy("id", "k2").count().where("count > 1").select("id", "k2")).distinct()
    n_dup_rows = l.join(dk, ["id", "k2"]).count() + r.join(dk, ["id", "k2"]).count()
    xs = sep.where("_op IN ('XL', 'XR')").count()
    check("duplicates separate", xs == n_dup_rows, (xs, n_dup_rows))

    # ---- no key: all columns, and all columns minus excluded ones
    lr, rr = snapshots(6)
    l, r = spark.createDataFrame(lr + lr[:30], SCHEMA), spark.createDataFrame(rr + rr[:9], SCHEMA)
    for excl in [None, ["etl_time"]]:
        ident = [c for c in cols if not excl or c not in excl]
        got = delta(spark, l, r, None, excl, 6)
        check(f"no key {excl} has no updates", got.where("_op NOT IN ('I', 'D') OR _changed IS NOT NULL").count() == 0, "")
        exp_d = l.select(*ident).exceptAll(r.select(*ident))
        exp_i = r.select(*ident).exceptAll(l.select(*ident))
        def expand(df):
            return df.select(*ident, F.explode(F.sequence(F.lit(1), F.col("_count"))).alias("_n")).drop("_n")
        check(f"no key {excl} deletes", same(expand(got.where("_op = 'D'")), exp_d), "")
        check(f"no key {excl} inserts", same(expand(got.where("_op = 'I'")), exp_i), "")
        if excl:
            # carried values come from a row of the same side
            bad = got.where("_op = 'I'").select(*cols).exceptAll(r).count()
            check("no key carried values are real rows", bad == 0, bad)

    # ---- errors
    l, r = spark.createDataFrame(lr[:10], SCHEMA), spark.createDataFrame(rr[:10], SCHEMA)
    for args, msg in [((["nope"], None), "not in the input"), ((["id"], ["id"]), "also excluded"), ((None, ["*"]), "nothing left")]:
        try:
            delta(spark, l, r, args[0], args[1], 2).count()
            check(f"error {msg}", False, "no error")
        except Exception as e:  # noqa: BLE001
            check(f"error {msg}", msg in str(e), str(e)[:200])

    print("failures:", len(FAILS))
    spark.stop()
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
