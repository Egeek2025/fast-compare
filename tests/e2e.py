"""End-to-end tests for the fastcmp command-line tool.

Each case writes two small datasets, runs fastcmp, and checks the differing rows
row by row against DuckDB's EXCEPT ALL on the same inputs (cast to the types fastcmp
should unify to). Also checks exit codes, summary.json and the atomic output.

  python tests/e2e.py --bin build-app/fastcmp [--keep DIR] [-k name]
"""
import argparse
import datetime as dt
import decimal
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
from collections import Counter

import duckdb
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.orc as paorc
import pyarrow.parquet as pq

BIN = None
ROOT = None
FAILS = []
MARKERS = ["fc_op", "fc_side", "fc_count", "fc_changed"]
CASES = []


def case(fn):
    CASES.append(fn)
    return fn


# ---------------------------------------------------------------- helpers

def norm(v):
    """Value -> hashable, with float NaN/-0.0 and equal decimals/instants made equal."""
    if v is None:
        return None
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        return 0.0 if v == 0 else v
    if isinstance(v, decimal.Decimal):
        return ("dec", v.normalize() if v != 0 else decimal.Decimal(0))
    if isinstance(v, dt.datetime) and v.tzinfo is not None:
        return ("ts", v.astimezone(dt.timezone.utc).replace(tzinfo=None))
    if isinstance(v, (bytes, bytearray)):
        return ("bin", bytes(v))
    return v


def counter_of_rows(rows):
    return Counter(tuple(norm(x) for x in r) for r in rows)


def run(args, expect_exit=None):
    p = subprocess.run([BIN] + args, capture_output=True, text=True)
    if expect_exit is not None and p.returncode != expect_exit:
        raise AssertionError(f"exit {p.returncode}, expected {expect_exit}\nstdout: {p.stdout}\nstderr: {p.stderr}")
    return p


def read_output(out, naive_as_utc=()):
    """Rows of out/data (Parquet or ORC files). naive_as_utc: columns whose plain timestamps hold UTC wall clock."""
    files = sorted(os.path.join(out, "data", f) for f in os.listdir(os.path.join(out, "data")))
    left, right = Counter(), Counter()
    schema = None
    for f in files:
        t = paorc.read_table(f) if f.endswith(".orc") else pq.read_table(f)
        schema = t.schema
        cols = [c for c in t.column_names if c not in MARKERS]
        check("marker columns", t.column_names[-4:] == MARKERS, str(t.column_names))
        for r in t.to_pylist():
            if naive_as_utc:
                r = {k: v.replace(tzinfo=dt.timezone.utc) if k in naive_as_utc and isinstance(v, dt.datetime)
                     and v.tzinfo is None else v for k, v in r.items()}
            key = tuple(norm(r[c]) for c in cols)
            check("fc_op", r["fc_op"] == ("D" if r["fc_side"] == "left" else "I") and r["fc_changed"] is None, str(r))
            (left if r["fc_side"] == "left" else right)[key] += r["fc_count"]
    return left, right, schema


def oracle(left_sql, right_sql, tables):
    con = duckdb.connect()
    for name, t in tables.items():
        con.register(name, t)
    l = con.execute(f"({left_sql}) EXCEPT ALL ({right_sql})").fetchall()
    r = con.execute(f"({right_sql}) EXCEPT ALL ({left_sql})").fetchall()
    return counter_of_rows(l), counter_of_rows(r)


def check(name, cond, msg=""):
    if not cond:
        raise AssertionError(f"{name}: {msg}")


def compare_with_oracle(out, exp_l, exp_r, naive_as_utc=()):
    got_l, got_r = read_output(out, naive_as_utc)[:2]
    if got_l != exp_l or got_r != exp_r:
        def show(a, b):
            extra = list((a - b).items())[:5]
            missing = list((b - a).items())[:5]
            return f"unexpected {extra} missing {missing}"
        raise AssertionError(f"left side: {show(got_l, exp_l)}; right side: {show(got_r, exp_r)}")
    s = json.load(open(os.path.join(out, "summary.json")))
    check("summary", s["deletes"] == sum(exp_l.values()), f"left count {s['deletes']}")
    check("summary", s["inserts"] == sum(exp_r.values()), f"right count {s['inserts']}")
    check("summary", s["identical"] == (not exp_l and not exp_r), "identical flag")
    check("summary", os.path.exists(os.path.join(out, "_SUCCESS")), "_SUCCESS")
    return s


def CSV_CONVERT(schema):
    """fastcmp's default CSV reading: unquoted empty or \\N is NULL, quoted "" is ""."""
    return pacsv.ConvertOptions(column_types=schema, null_values=["", "\\N"], strings_can_be_null=True,
                                quoted_strings_can_be_null=False)


def write_parquet(t, d, parts=1, row_group=None):
    os.makedirs(d, exist_ok=True)
    n = t.num_rows
    step = max(1, (n + parts - 1) // parts)
    for i in range(parts):
        pq.write_table(t.slice(i * step, step), os.path.join(d, f"f{i}.parquet"), row_group_size=row_group)


def d(name):
    p = os.path.join(ROOT, name)
    shutil.rmtree(p, ignore_errors=True)
    os.makedirs(p)
    return p


# ---------------------------------------------------------------- data

def tricky_rows():
    """Rows with NULLs, empty strings, NaN, -0.0, unicode, duplicates."""
    utc = dt.timezone.utc
    base = [
        (1, decimal.Decimal("1.20"), 1.5, "a", dt.datetime(2024, 1, 1, 0, 0, 0, 123000, utc), dt.date(2024, 1, 1), True, b"x"),
        (2, None, float("nan"), "", dt.datetime(2024, 1, 2, tzinfo=utc), None, False, b""),
        (3, decimal.Decimal("-0.50"), -0.0, None, None, dt.date(1970, 1, 1), None, None),
        (4, decimal.Decimal("99999999.99"), 1e300, "数据比对 ✓", dt.datetime(1969, 12, 31, 23, 59, 59, tzinfo=utc), dt.date(1900, 2, 28), True, b"\x00\xff"),
        (5, decimal.Decimal("0.00"), 0.0, "tab\there, \"quoted\"", dt.datetime(2038, 1, 19, 3, 14, 8, tzinfo=utc), dt.date(2100, 12, 31), False, b"y"),
        (None, None, None, None, None, None, None, None),
    ]
    rows = []
    for r in base:
        rows.append(r)
    rows.append(base[0])  # duplicate
    rows.append(base[0])  # triplicate
    rows.append(base[5])  # duplicate all-NULL row
    return rows


@case
def types_parquet_vs_parquet():
    """int32 vs int64, decimal scales, timestamp units/zones, -0.0, NaN, NULL, '' and duplicates."""
    rows = tricky_rows()
    cols = list(zip(*rows))
    left = pa.table({
        "id": pa.array(cols[0], pa.int32()),
        "amount": pa.array(cols[1], pa.decimal128(10, 2)),
        "price": pa.array(cols[2], pa.float64()),
        "name": pa.array(cols[3], pa.string()),
        "ts": pa.array(cols[4], pa.timestamp("ms", tz="UTC")),
        "d": pa.array(cols[5], pa.date32()),
        "flag": pa.array(cols[6], pa.bool_()),
        "bin": pa.array(cols[7], pa.binary()),
    })
    # Right: same values in wider/other types, one copy of row 1 fewer, a few edits.
    b = rows[:6]
    rrows = [
        b[0], b[0],                                                     # left has 3 copies, right 2
        (2, None, float("nan"), "", b[1][4], None, False, b""),         # equal (NaN == NaN)
        (3, decimal.Decimal("-0.5000"), 0.0, None, None, dt.date(1970, 1, 1), None, None),  # equal (-0.0 == 0.0, scale)
        b[3][:3] + ("数据比对 ✗",) + b[3][4:],                            # changed string
        b[4], b[5], b[5],
        (7, decimal.Decimal("1.0001"), 2.0, "new", None, None, None, None),  # right only, scale 4
    ]
    rcols = list(zip(*rrows))
    tpe = dt.timezone(dt.timedelta(hours=8))
    right = pa.table({
        "id": pa.array(rcols[0], pa.int64()),
        "amount": pa.array(rcols[1], pa.decimal128(12, 4)),
        "price": pa.array(rcols[2], pa.float64()),
        "name": pa.array(rcols[3], pa.large_string()),
        "ts": pa.array([None if v is None else v.astimezone(tpe) for v in rcols[4]], pa.timestamp("us", tz="Asia/Taipei")),
        "d": pa.array(rcols[5], pa.date32()),
        "flag": pa.array(rcols[6], pa.bool_()),
        "bin": pa.array(rcols[7], pa.binary()),
    })
    root = d("types")
    write_parquet(left, f"{root}/l", parts=2, row_group=3)
    write_parquet(right, f"{root}/r", parts=3, row_group=2)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out", "-t", "3"], expect_exit=1)
    sel = "SELECT CAST(id AS BIGINT), CAST(amount AS DECIMAL(38,4)), price, CAST(name AS VARCHAR), CAST(ts AS TIMESTAMPTZ), d, flag, bin FROM {}"
    exp_l, exp_r = oracle(sel.format("l"), sel.format("r"), {"l": left, "r": right})
    check("oracle", sum(exp_l.values()) == 2 and sum(exp_r.values()) == 2, f"oracle itself: {exp_l} {exp_r}")
    compare_with_oracle(f"{root}/out", exp_l, exp_r)
    _, _, schema = read_output(f"{root}/out")
    check("schema", schema.field("id").type == pa.int64(), str(schema))
    check("schema", schema.field("amount").type == pa.decimal128(38, 4), str(schema))
    check("schema", schema.field("ts").type == pa.timestamp("us", tz="UTC"), str(schema))
    check("schema", schema.field("bin").type == pa.binary(), str(schema))


def random_table(n, seed, edit_frac=0.0, dup_frac=0.05):
    rnd = random.Random(seed)
    rows = []
    for i in range(n):
        r = (rnd.randrange(1, n // 3 + 2),                      # many repeats
             rnd.choice([None, rnd.randrange(-1000, 1000)]),
             rnd.choice([None, rnd.random() * 100, float("nan"), -0.0, 0.0]),
             rnd.choice([None, "", "a", "b", "longer text " + str(rnd.randrange(100))]),
             rnd.choice([None, True, False]),
             dt.date(2020, 1, 1) + dt.timedelta(days=rnd.randrange(1000)))
        rows.append(r)
        if rnd.random() < dup_frac:
            rows.append(r)
    return rows


def to_table(rows):
    c = list(zip(*rows))
    return pa.table({
        "k": pa.array(c[0], pa.int64()), "v": pa.array(c[1], pa.int32()), "f": pa.array(c[2], pa.float64()),
        "s": pa.array(c[3], pa.string()), "b": pa.array(c[4], pa.bool_()), "dt": pa.array(c[5], pa.date32()),
    })


def mutate(rows, seed, frac):
    rnd = random.Random(seed)
    out = []
    for r in rows:
        x = rnd.random()
        if x < frac / 3:
            continue                                           # deleted
        if x < 2 * frac / 3:
            r = (r[0], (r[1] or 0) + 1, r[2], r[3], r[4], r[5])   # changed
        out.append(r)
        if rnd.random() < frac / 3:
            out.append(r)                                      # extra copy
    rnd.shuffle(out)
    return out


@case
def random_many_partitions():
    """200k rows, heavy duplicates, 30% edits, forced partition counts and threads."""
    lrows = random_table(200_000, 1)
    rrows = mutate(lrows, 2, 0.3)
    lt, rt = to_table(lrows), to_table(rrows)
    root = d("random")
    write_parquet(lt, f"{root}/l", parts=4, row_group=20_000)
    write_parquet(rt, f"{root}/r", parts=3, row_group=33_333)
    sel = "SELECT k, v, f, s, b, dt FROM {}"
    exp_l, exp_r = oracle(sel.format("l"), sel.format("r"), {"l": lt, "r": rt})
    for parts, threads, spill in [(1, 1, "none"), (4, 2, "lz4"), (256, 4, "none"), (0, 4, "none"), (0, 3, "lz4")]:
        out = f"{root}/out{parts}_{threads}_{spill}"
        args = ["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out, "-t", str(threads),
                "--spill-compression", spill]
        if parts:
            args += ["--partitions", str(parts)]
        run(args, expect_exit=1)
        compare_with_oracle(out, exp_l, exp_r)


@case
def parquet_vs_csv():
    """CSV side parsed into the Parquet side's types; \\N is NULL, empty text stays empty."""
    rows = [
        (1, 1.5, "abc", dt.date(2024, 1, 2), True, dt.datetime(2024, 1, 2, 3, 4, 5), decimal.Decimal("1.10")),
        (2, None, "", None, False, None, None),
        (3, -0.0, None, dt.date(1999, 12, 31), None, dt.datetime(1999, 12, 31, 23, 59, 59, 500000), decimal.Decimal("-2.00")),
        (4, 2.25, "a,b \"q\"", dt.date(2000, 2, 29), True, dt.datetime(2000, 2, 29), decimal.Decimal("3.00")),
        (4, 2.25, "a,b \"q\"", dt.date(2000, 2, 29), True, dt.datetime(2000, 2, 29), decimal.Decimal("3.00")),
    ]
    c = list(zip(*rows))
    left = pa.table({"id": pa.array(c[0], pa.int64()), "price": pa.array(c[1], pa.float64()),
                     "name": pa.array(c[2], pa.string()), "d": pa.array(c[3], pa.date32()),
                     "ok": pa.array(c[4], pa.bool_()), "ts": pa.array(c[5], pa.timestamp("us")),
                     "amt": pa.array(c[6], pa.decimal128(9, 2))})
    root = d("pq_csv")
    write_parquet(left, f"{root}/l")
    os.makedirs(f"{root}/r")
    csv = ("id,price,name,d,ok,ts,amt\n"
           "1,1.5,abc,2024-01-02,true,2024-01-02 03:04:05,1.1\n"        # equal (1.1 == 1.10)
           "2,,\"\",,false,,\n"                                        # equal: "" stays "", empty number NULL
           "3,0.0,\\N,1999-12-31,,1999-12-31 23:59:59.5,-2\n"         # equal: \N NULL, 0.0 == -0.0
           "4,2.25,\"a,b \"\"q\"\"\",2000-02-29,true,2000-02-29 00:00:00,3.00\n"  # one of two copies
           "5,9.0,zzz,2001-01-01,false,2001-01-01 00:00:00,0\n")       # right only
    open(f"{root}/r/data.csv", "w").write(csv)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out"], expect_exit=1)
    right = pacsv.read_csv(f"{root}/r/data.csv", convert_options=CSV_CONVERT(left.schema))
    sel = "SELECT id, price, name, d, ok, ts, CAST(amt AS DECIMAL(38,2)) FROM {}"
    exp_l, exp_r = oracle(sel.format("l"), sel.format("r"), {"l": left, "r": right})
    check("oracle", sum(exp_l.values()) == 1 and sum(exp_r.values()) == 1, f"oracle itself: {exp_l} {exp_r}")
    compare_with_oracle(f"{root}/out", exp_l, exp_r)


@case
def csv_vs_csv_text():
    """Both sides CSV/DSV: compared as text, so 1.0 and 1 differ; '|' delimiter; header names."""
    root = d("csv_csv")
    os.makedirs(f"{root}/l")
    os.makedirs(f"{root}/r")
    open(f"{root}/l/a.dsv", "w").write("a|b|c\n1|x|1.0\n2||\\N\n3|y|z\n3|y|z\n")
    open(f"{root}/r/b.dsv", "w").write("a|b|c\n1|x|1\n2||\\N\n3|y|z\n")
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "--left-format", "csv", "--right-format", "csv",
         "--left-delimiter", "|", "--right-delimiter", "|", "-o", f"{root}/out"], expect_exit=1)
    exp_l = Counter({("1", "x", "1.0"): 1, ("3", "y", "z"): 1})
    exp_r = Counter({("1", "x", "1"): 1})
    compare_with_oracle(f"{root}/out", exp_l, exp_r)
    _, _, schema = read_output(f"{root}/out")
    check("schema", all(f.type == pa.string() for f in list(schema) if f.name not in MARKERS), str(schema))


@case
def orc_vs_parquet():
    lrows = random_table(30_000, 5)
    rrows = mutate(lrows, 6, 0.2)
    lt, rt = to_table(lrows), to_table(rrows)
    root = d("orc_pq")
    os.makedirs(f"{root}/l")
    paorc.write_table(lt, f"{root}/l/a.orc", stripe_size=64 * 1024)
    write_parquet(rt, f"{root}/r", parts=2)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out"], expect_exit=1)
    sel = "SELECT k, v, f, s, b, dt FROM {}"
    exp_l, exp_r = oracle(sel.format("l"), sel.format("r"), {"l": lt, "r": rt})
    compare_with_oracle(f"{root}/out", exp_l, exp_r)


@case
def identical_exit_0():
    """Same rows, different file split and row order -> exit 0, no data files."""
    rows = random_table(20_000, 9)
    t = to_table(rows)
    rnd = random.Random(3)
    shuffled = list(rows)
    rnd.shuffle(shuffled)
    root = d("identical")
    write_parquet(t, f"{root}/l", parts=1)
    write_parquet(to_table(shuffled), f"{root}/r", parts=5, row_group=1000)
    p = run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out"], expect_exit=0)
    s = compare_with_oracle(f"{root}/out", Counter(), Counter())
    check("identical", s["output"]["files"] == 0, str(s["output"]))
    check("identical", "identical" in p.stdout.lower(), p.stdout)


@case
def column_options():
    """--case-insensitive, --ignore, --rename, --compare and --by-position."""
    lrows = random_table(5_000, 11)
    rrows = mutate(lrows, 12, 0.2)
    lt, rt = to_table(lrows), to_table(rrows)
    root = d("options")
    # Right side: upper-case names, an extra load-time column, and v renamed.
    rt2 = rt.rename_columns(["K", "V_RENAMED", "F", "S", "B", "DT"]).append_column(
        "etl_time", pa.array(range(rt.num_rows), pa.int64()))
    write_parquet(lt, f"{root}/l")
    write_parquet(rt2, f"{root}/r")
    # Without options: one-sided columns are an error (exit 2), and no output is left.
    p = run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/err"], expect_exit=2)
    check("error", not os.path.exists(f"{root}/err"), "output left behind after an error")
    check("error", not any(x.startswith("err.tmp") for x in os.listdir(root)), f"temp dir left: {os.listdir(root)}")
    check("error", "etl_time" in p.stderr or "etl_time" in p.stdout, p.stderr)
    # Matching options.
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/o1", "--case-insensitive",
         "--ignore", "etl_time", "--rename", "right.V_RENAMED=v"], expect_exit=1)
    sel_l = "SELECT k, v, f, s, b, dt FROM l"
    sel_r = 'SELECT "K", "V_RENAMED", "F", "S", "B", "DT" FROM r'
    exp_l, exp_r = oracle(sel_l, sel_r, {"l": lt, "r": rt2})
    compare_with_oracle(f"{root}/o1", exp_l, exp_r)
    # --compare a subset: only k and s count.
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/o2", "--case-insensitive",
         "--compare", "k,s"], expect_exit=1)
    exp_l, exp_r = oracle("SELECT k, s FROM l", 'SELECT "K", "S" FROM r', {"l": lt, "r": rt2})
    compare_with_oracle(f"{root}/o2", exp_l, exp_r)
    # --by-position (left has 6 columns; ignore the 7th on the right).
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/o3", "--by-position",
         "--ignore", "etl_time"], expect_exit=1)
    exp_l, exp_r = oracle(sel_l, sel_r, {"l": lt, "r": rt2})
    compare_with_oracle(f"{root}/o3", exp_l, exp_r)


@case
def string_options():
    """--trim-strings and --empty-as-null."""
    left = pa.table({"id": [1, 2, 3, 4], "s": [" a ", "", None, "b"]})
    right = pa.table({"id": [1, 2, 3, 4], "s": ["a", None, "", "b "]})
    root = d("strings")
    write_parquet(left, f"{root}/l")
    write_parquet(right, f"{root}/r")
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/plain"], expect_exit=1)
    exp = oracle("SELECT id, s FROM l", "SELECT id, s FROM r", {"l": left, "r": right})
    compare_with_oracle(f"{root}/plain", *exp)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/both", "--trim-strings",
         "--empty-as-null"], expect_exit=0)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/trim", "--trim-strings"], expect_exit=1)
    exp = oracle("SELECT id, NULLIF(trim(s), '') FROM l WHERE id IN (1,4) UNION ALL SELECT id, s FROM l WHERE id IN (2,3)",
                 "SELECT id, NULLIF(trim(s), '') FROM r WHERE id IN (1,4) UNION ALL SELECT id, s FROM r WHERE id IN (2,3)",
                 {"l": left, "r": right})
    compare_with_oracle(f"{root}/trim", *exp)


@case
def nested_columns_skipped():
    left = pa.table({"id": [1, 2], "tags": [[1, 2], [3]], "m": [{"a": 1}, {"a": 2}]})
    right = pa.table({"id": [1, 3], "tags": [[9], [3]], "m": [{"a": 5}, {"a": 2}]})
    root = d("nested")
    write_parquet(left, f"{root}/l")
    write_parquet(right, f"{root}/r")
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out"], expect_exit=1)
    s = compare_with_oracle(f"{root}/out", Counter({(2,): 1}), Counter({(3,): 1}))
    check("skipped", len(s["columns_skipped"]) >= 2, str(s["columns_skipped"]))


@case
def output_overwrite():
    t = pa.table({"id": [1, 2]})
    root = d("overwrite")
    write_parquet(t, f"{root}/l")
    write_parquet(pa.table({"id": [1, 3]}), f"{root}/r")
    args = ["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out"]
    run(args, expect_exit=1)
    run(args, expect_exit=2)                       # exists, no --overwrite
    open(f"{root}/out/marker", "w").write("old")
    run(args + ["--overwrite"], expect_exit=1)
    check("overwrite", not os.path.exists(f"{root}/out/marker"), "old output not replaced")
    check("overwrite", sorted(os.listdir(root)) == ["l", "out", "r"], str(os.listdir(root)))


@case
def bad_inputs_exit_2():
    root = d("bad")
    os.makedirs(f"{root}/empty")
    write_parquet(pa.table({"id": [1]}), f"{root}/l")
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/missing", "-o", f"{root}/o1"], expect_exit=2)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/empty", "-o", f"{root}/o2"], expect_exit=2)
    write_parquet(pa.table({"id": ["x"]}), f"{root}/r")      # string vs int64: no common type
    p = run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/o3"])
    check("type clash", p.returncode == 2, f"exit {p.returncode}: {p.stdout} {p.stderr}")


@case
def yaml_config():
    lrows = random_table(3_000, 21)
    rrows = mutate(lrows, 22, 0.1)
    lt, rt = to_table(lrows), to_table(rrows)
    root = d("yaml")
    write_parquet(lt, f"{root}/l")
    os.makedirs(f"{root}/r")
    pacsv.write_csv(rt, f"{root}/r/data.csv")
    open(f"{root}/job.yaml", "w").write(f"""
left:
  uri: {root}/l
right:
  uri: {root}/r
  format: csv
columns:
  ignore: [f]
engine:
  threads: 2
output:
  path: {root}/out
  compression: snappy
""")
    run(["diff", "--config", f"{root}/job.yaml"], expect_exit=1)
    right = pacsv.read_csv(f"{root}/r/data.csv", convert_options=CSV_CONVERT(lt.schema))
    exp = oracle("SELECT k, v, s, b, dt FROM l", "SELECT k, v, s, b, dt FROM r",
                 {"l": lt, "r": right})
    compare_with_oracle(f"{root}/out", *exp)


@case
def csv_null_conventions():
    """Default: ,, is NULL and "" is empty. Hive-style (strings_can_be_null: false): only \\N is NULL."""
    left = pa.table({"id": [1, 2, 3], "s": [None, "", None]})
    root = d("csvnull")
    write_parquet(left, f"{root}/l")
    os.makedirs(f"{root}/r")
    os.makedirs(f"{root}/h")
    open(f"{root}/r/a.csv", "w").write('id,s\n1,\n2,""\n3,\\N\n')
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/o1"], expect_exit=0)
    open(f"{root}/h/a.txt", "w").write("1\x01\\N\n2\x01\n3\x01\\N\n")   # Hive text: \x01 delimiter, no header
    open(f"{root}/job.yaml", "w").write(f"""
left: {{uri: {root}/l}}
right:
  uri: {root}/h
  format: csv
  csv: {{delimiter: "\\x01", header: false, strings_can_be_null: false}}
columns: {{match_by: position}}
output: {{path: {root}/o2}}
""")
    run(["diff", "--config", f"{root}/job.yaml"], expect_exit=0)


@case
def output_dictionary_choice():
    """High-cardinality output columns are written without dictionary encoding; overrides win."""
    n = 20000
    left = pa.table({"uid": pa.array(range(n), pa.int64()),                    # all distinct
                     "grp": pa.array([f"g{i % 7}" for i in range(n)]),        # 7 values
                     "txt": pa.array([f"row {i}" for i in range(n)])})        # all distinct
    right = pa.table({"uid": pa.array(range(n, 2 * n), pa.int64()), "grp": left["grp"],
                      "txt": pa.array([f"row {i} r" for i in range(n)])})
    root = d("dict")
    write_parquet(left, f"{root}/l")
    write_parquet(right, f"{root}/r")

    def encodings(out):
        f = sorted(os.listdir(f"{out}/data"))[0]
        md = pq.ParquetFile(f"{out}/data/{f}").metadata.row_group(0)
        return {md.column(i).path_in_schema: ("RLE_DICTIONARY" in md.column(i).encodings) for i in range(md.num_columns)}

    base = ["diff", "--left", f"{root}/l", "--right", f"{root}/r", "--partitions", "1"]
    run(base + ["-o", f"{root}/auto"], expect_exit=1)
    s = json.load(open(f"{root}/auto/summary.json"))
    check("auto", s["output"]["dictionary_off"] == ["txt", "uid"], str(s["output"]))
    e = encodings(f"{root}/auto")
    check("auto", not e["uid"] and not e["txt"] and e["grp"], str(e))
    run(base + ["-o", f"{root}/manual", "--dictionary-on", "txt", "--dictionary-off", "grp"], expect_exit=1)
    e = encodings(f"{root}/manual")
    check("manual", e["txt"] and not e["grp"] and not e["uid"], str(e))
    run(base + ["-o", f"{root}/noauto", "--no-auto-dictionary"], expect_exit=1)
    e = encodings(f"{root}/noauto")
    check("noauto", e["uid"] and e["txt"] and e["grp"], str(e))
    run(base + ["-o", f"{root}/bad", "--dictionary-off", "nope"], expect_exit=2)
    exp = oracle("SELECT uid, grp, txt FROM l", "SELECT uid, grp, txt FROM r", {"l": left, "r": right})
    for o in ("auto", "manual", "noauto"):
        compare_with_oracle(f"{root}/{o}", *exp)


@case
def hive3_compat_output():
    """--compat hive3: snappy, INT96 timestamps, footer writer.time.zone=UTC; values unchanged."""
    n = 3000
    base = dt.datetime(2024, 1, 1, 1, 2, 3, 456000)
    left = pa.table({"id": pa.array(range(n), pa.int64()),
                     "ts": pa.array([base + dt.timedelta(seconds=i) for i in range(n)], pa.timestamp("us")),
                     "amt": pa.array([decimal.Decimal(i) / 100 for i in range(n)], pa.decimal128(10, 2))})
    right = left.set_column(0, "id", pa.array([i if i % 3 else i + n for i in range(n)], pa.int64()))
    root = d("hive3")
    write_parquet(left, f"{root}/l")
    write_parquet(right, f"{root}/r")
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/out", "--compat", "hive3"], expect_exit=1)
    for f in os.listdir(f"{root}/out/data"):
        pf = pq.ParquetFile(f"{root}/out/data/{f}")
        md = pf.metadata
        check("codec", all(md.row_group(0).column(i).compression == "SNAPPY" for i in range(md.num_columns)), f)
        check("int96", pf.schema.column(pf.schema.names.index("ts")).physical_type == "INT96", f)
        check("tz", (md.metadata or {}).get(b"writer.time.zone") == b"UTC", f)
    s = json.load(open(f"{root}/out/summary.json"))
    check("summary", s["options"]["compat"] == "hive3" and s["options"]["compression"] == "snappy", str(s["options"]))
    exp = oracle("SELECT id, ts, amt FROM l", "SELECT id, ts, amt FROM r", {"l": left, "r": right})
    compare_with_oracle(f"{root}/out", *exp)
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/bad", "--compat", "hive2"], expect_exit=2)


@case
def orc_output():
    """--format orc: same rows as the oracle; codec; --compat hive3 writes zoned timestamps as plain UTC."""
    n = 2000
    base = dt.datetime(2024, 3, 9, 22, 30, 0, 123456)
    def table(shift):
        ids = [i if i % 5 or not shift else i + n for i in range(n)]
        return pa.table({
            "id": pa.array(ids, pa.int64()),
            "q": pa.array([None if i % 17 == 0 else i % 300 for i in range(n)], pa.int32()),
            "amt": pa.array([decimal.Decimal(i) / 100 for i in range(n)], pa.decimal128(12, 2)),
            "x": pa.array([float("nan") if i % 31 == 0 else i / 7 for i in range(n)], pa.float64()),
            "s": pa.array([None if i % 13 == 0 else ("" if i % 11 == 0 else f"文本{i % 97}") for i in range(n)], pa.string()),
            "b": pa.array([bytes([i % 256, 0]) for i in range(n)], pa.binary()),
            "ts": pa.array([base + dt.timedelta(hours=i) for i in range(n)], pa.timestamp("us")),
            "tsz": pa.array([None if i % 19 == 0 else (base + dt.timedelta(minutes=i)).replace(tzinfo=dt.timezone.utc)
                             for i in range(n)], pa.timestamp("us", tz="UTC")),
            "day": pa.array([dt.date(2024, 1, 1) + dt.timedelta(days=i % 400) for i in range(n)], pa.date32()),
            "ok": pa.array([None if i % 23 == 0 else i % 2 == 0 for i in range(n)], pa.bool_()),
        })
    left, right = table(False), table(True)
    root = d("orc_out")
    write_parquet(left, f"{root}/l", parts=2)
    write_parquet(right, f"{root}/r", parts=3)
    cols = ", ".join(left.column_names)
    exp = oracle(f"SELECT {cols} FROM l", f"SELECT {cols} FROM r", {"l": left, "r": right})
    for name, extra, codec, hive in [("plain", [], "ZSTD", False), ("zlib", ["--compression", "zlib"], "ZLIB", False),
                                     ("hive", ["--compat", "hive3"], "SNAPPY", True)]:
        out = f"{root}/{name}"
        run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out, "--format", "orc", "-t", "3"] + extra,
            expect_exit=1)
        files = os.listdir(f"{out}/data")
        check("ext", files and all(f.endswith(".orc") for f in files), str(files))
        for f in files:
            o = paorc.ORCFile(f"{out}/data/{f}")
            check("codec", o.compression == codec, f"{name} {f} {o.compression}")
            tz = o.schema.field("tsz").type.tz
            check("tsz type", (tz is None) == hive, f"{name} {o.schema.field('tsz').type}")
        s = compare_with_oracle(out, *exp, naive_as_utc={"tsz"} if hive else ())
        check("summary", s["options"]["format"] == "orc", str(s["options"]))
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/bad", "--format", "avro"], expect_exit=2)


@case
def output_keeps_source_types():
    """Columns with the same type on both sides are written in that type; differing ones in the compared type."""
    n = 1500
    base = dt.datetime(2024, 6, 1, 8, 0, 0, 250000, tzinfo=dt.timezone.utc)
    def table(edit, wide_qty):
        return pa.table({
            "k": pa.array([i if i % 7 or not edit else i + n for i in range(n)], pa.int16()),
            "qty": pa.array([i % 100 for i in range(n)], pa.int64() if wide_qty else pa.int32()),
            "f": pa.array([i / 4 for i in range(n)], pa.float32()),
            "amt": pa.array([decimal.Decimal(i) / 100 for i in range(n)], pa.decimal128(10, 2)),
            "ts": pa.array([base + dt.timedelta(seconds=i) for i in range(n)], pa.timestamp("ms", tz="Asia/Taipei")),
            "nts": pa.array([(base + dt.timedelta(minutes=i)).replace(tzinfo=None) for i in range(n)], pa.timestamp("s")),
            "s": pa.array([f"v{i % 50}" for i in range(n)], pa.string()).dictionary_encode(),
            "ls": pa.array([None if i % 9 == 0 else f"w{i}" for i in range(n)], pa.large_string()),
            "day": pa.array([dt.date(2024, 1, 1) + dt.timedelta(days=i % 90) for i in range(n)], pa.date32()),
            "t": pa.array([i * 1000 for i in range(n)], pa.time32("ms")),
        })
    left, right = table(False, False), table(True, True)
    root = d("keep_types")
    write_parquet(left, f"{root}/l", parts=2)
    write_parquet(right, f"{root}/r", parts=2)
    cols = ", ".join(c for c in left.column_names if c != "s") + ", CAST(s AS VARCHAR)"
    exp = oracle(f"SELECT {cols} FROM l", f"SELECT {cols} FROM r", {"l": left, "r": right})
    for fmt in ["parquet", "orc"]:
        out = f"{root}/{fmt}"
        run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out, "--format", fmt], expect_exit=1)
        f0 = sorted(os.listdir(f"{out}/data"))[0]
        sch = (paorc.ORCFile(f"{out}/data/{f0}").schema if fmt == "orc" else pq.read_schema(f"{out}/data/{f0}"))
        want = {"k": pa.int16(), "qty": pa.int64(), "f": pa.float32(), "amt": pa.decimal128(10, 2),
                "ts": pa.timestamp("ms", tz="Asia/Taipei"), "nts": pa.timestamp("s"), "s": pa.string(),
                "ls": pa.large_string(), "day": pa.date32(), "t": pa.time32("ms")}
        if fmt == "parquet":  # Parquet has no second unit
            want.update(nts=pa.timestamp("ms"))
        if fmt == "orc":  # ORC itself has no other units, zone names or large strings
            want.update(ts=pa.timestamp("ns", tz="UTC"), nts=pa.timestamp("ns"), ls=pa.string(), t=pa.string())
        for c, ty in want.items():
            if ty is not None:
                check("type", sch.field(c).type == ty, f"{fmt} {c}: {sch.field(c).type}, want {ty}")
        if fmt == "parquet":
            got = read_output(out)
            exp_cols = [c for c in left.column_names if c != "s"] + ["s"]
            idx = [[n for n in got[2].names if n not in MARKERS].index(c) for c in exp_cols]
            reorder = lambda cnt: Counter({tuple(k[i] for i in idx): v for k, v in cnt.items()})
            check("rows", reorder(got[0]) == exp[0] and reorder(got[1]) == exp[1], "rows differ from the oracle")
        js = json.load(open(f"{out}/schema.json"))
        wa = {c["name"]: c["written_as"] for c in js["columns"]}
        check("schema.json", wa["amt"] == "decimal128(10, 2)" and wa["qty"] == "int64", str(wa))
        sql = open(f"{out}/create_table.sql").read()
        cols = dict(re.findall(r"^  `([^`]+)` ([A-Z]+(?:\(\d+,\d+\))?)", sql, re.M))
        data_sql = sql.split("CREATE EXTERNAL TABLE")[1]
        cols = dict(re.findall(r"^  `([^`]+)` ([A-Z]+(?:\(\d+,\d+\))?)", data_sql, re.M))
        check("create_table.sql", cols == {"k": "SMALLINT", "qty": "BIGINT", "f": "FLOAT", "amt": "DECIMAL(10,2)",
                                            "ts": "TIMESTAMP", "nts": "TIMESTAMP", "s": "STRING", "ls": "STRING",
                                            "day": "DATE", "t": "STRING", "fc_op": "STRING", "fc_side": "STRING",
                                            "fc_count": "BIGINT", "fc_changed": "STRING"}, str(cols))
        check("create_table.sql", f"STORED AS {fmt.upper()}" in sql and f"LOCATION '{out}/data';" in sql and f"LOCATION '{out}/stats';" in sql
              and "CREATE EXTERNAL TABLE IF NOT EXISTS " + fmt + "_stats (" in sql
              and "CREATE EXTERNAL TABLE IF NOT EXISTS " + fmt + " (" in sql, sql)


@case
def numeric_values_round_trip():
    """Every numeric type (zero, +-1, extremes, NULL) comes out with the value it went in with, from
    Parquet (decimals as fixed bytes and as INT32/INT64), ORC and CSV, into Parquet and ORC, with and
    without --compat hive3."""
    D = decimal.Decimal
    spec = [("i8", pa.int8(), (127, -128)), ("i16", pa.int16(), (32767, -32768)),
            ("i32", pa.int32(), (2**31 - 1, -2**31)), ("i64", pa.int64(), (2**63 - 1, -2**63)),
            ("u8", pa.uint8(), (255, 0)), ("u16", pa.uint16(), (65535, 0)),
            ("u32", pa.uint32(), (2**32 - 1, 0)), ("u64", pa.uint64(), (2**64 - 1, 0)),
            ("f32", pa.float32(), (3.5, -0.0)), ("f64", pa.float64(), (1e300, -1e-300)),
            ("d1_0", pa.decimal128(1, 0), (D(9), D(-9))), ("d5_0", pa.decimal128(5, 0), (D(99999), D(-99999))),
            ("d10_0", pa.decimal128(10, 0), (D("9999999999"), D("-9999999999"))),
            ("d18_0", pa.decimal128(18, 0), (D("9" * 18), D("-" + "9" * 18))),
            ("d10_2", pa.decimal128(10, 2), (D("99999999.99"), D("-0.01"))),
            ("d18_4", pa.decimal128(18, 4), (D("0.0001"), D("-0.0000"))),
            ("d20_0", pa.decimal128(20, 0), (D("9" * 20), D("-1"))),
            ("d38_0", pa.decimal128(38, 0), (D("9" * 38), D("-" + "9" * 38))),
            ("d38_10", pa.decimal128(38, 10), (D("0.0000000001"), D("-" + "9" * 28 + ".9999999999")))]
    def table(first_id):
        cols = {"id": pa.array(range(first_id, first_id + 9), pa.int64())}
        for name, ty, (hi, lo) in spec:
            if pa.types.is_decimal(ty):
                z, one = D(0), D(1)
            elif pa.types.is_floating(ty):
                z, one = 0.0, 1.0
            else:
                z, one = 0, 1
            neg = one if pa.types.is_unsigned_integer(ty) else -one
            cols[name] = pa.array([z, z, None, one, neg, hi, lo, z, z], ty)
        return pa.table(cols)
    left, right = table(0), table(100)
    src = {r["id"]: r for t in (left, right) for r in t.to_pylist()}
    root = d("numeric")
    no_unsigned = [n for n, ty, _ in spec if not pa.types.is_unsigned_integer(ty)]
    inputs = {
        "parquet": lambda side, t: write_parquet(t, f"{root}/parquet/{side}"),
        "intdec": lambda side, t: (os.makedirs(f"{root}/intdec/{side}", exist_ok=True),
                                   pq.write_table(t, f"{root}/intdec/{side}/a.parquet", store_decimal_as_integer=True)),
        "orc": lambda side, t: (os.makedirs(f"{root}/orc/{side}", exist_ok=True),
                                paorc.write_table(t.select(["id"] + no_unsigned), f"{root}/orc/{side}/a.orc")),
        "csv": lambda side, t: (os.makedirs(f"{root}/csv/{side}", exist_ok=True),
                                pacsv.write_csv(t, f"{root}/csv/{side}/a.csv") if side == "l"
                                else pq.write_table(t, f"{root}/csv/{side}/a.parquet")),
    }
    for kind, write in inputs.items():
        write("l", left)
        write("r", right)
        for fmt, extra in [("parquet", []), ("orc", ["--format", "orc"]), ("parquet", ["--compat", "hive3"]),
                           ("orc", ["--format", "orc", "--compat", "hive3"])]:
            out = f"{root}/{kind}/out_{fmt}{len(extra)}"
            run(["diff", "--left", f"{root}/{kind}/l", "--right", f"{root}/{kind}/r", "-o", out] + extra, expect_exit=1)
            n = 0
            for f in os.listdir(f"{out}/data"):
                t = paorc.read_table(f"{out}/data/{f}") if f.endswith(".orc") else pq.read_table(f"{out}/data/{f}")
                for r in t.to_pylist():
                    n += 1
                    for c, v in r.items():
                        if c in MARKERS:
                            continue
                        w = src[r["id"]][c]
                        same = v == w or (v is None and w is None)
                        check("value", same, f"{kind} -> {fmt} {extra}: id {r['id']} {c}: wrote {v!r}, source {w!r}")
            check("rows", n == 18, f"{kind} -> {fmt} {extra}: {n} rows")
            # A column chunk that is all NULL has no dictionary (Hive's vectorized reader fails on an empty one).
            for f in os.listdir(f"{out}/data"):
                if not f.endswith(".parquet"):
                    continue
                md = pq.ParquetFile(f"{out}/data/{f}").metadata
                for g in range(md.num_row_groups):
                    for i in range(md.num_columns):
                        c = md.row_group(g).column(i)
                        if c.statistics is not None and c.statistics.null_count == md.row_group(g).num_rows:
                            check("all-null column", not c.has_dictionary_page, f"{f} {c.path_in_schema}")


def main():
    global BIN, ROOT
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--keep")
    ap.add_argument("-k")
    a = ap.parse_args()
    BIN = os.path.abspath(a.bin)
    ROOT = a.keep or tempfile.mkdtemp(prefix="fastcmp-e2e-")
    os.makedirs(ROOT, exist_ok=True)
    for fn in CASES:
        if a.k and a.k not in fn.__name__:
            continue
        try:
            fn()
            print(f"ok    {fn.__name__}")
        except Exception as e:  # noqa: BLE001
            FAILS.append(fn.__name__)
            print(f"FAIL  {fn.__name__}: {e}")
    if not a.keep:
        shutil.rmtree(ROOT, ignore_errors=True)
    print(f"{len(FAILS)} failed" if FAILS else "all passed")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
