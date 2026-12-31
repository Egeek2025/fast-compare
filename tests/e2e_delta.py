"""End-to-end tests for `fastcmp delta` and `fastcmp analyze`.

Every case writes two snapshots, runs fastcmp and checks the result row by row against
DuckDB: a FULL OUTER JOIN on the key (IS NOT DISTINCT FROM, so NULL keys match like in
fastcmp) for key mode, EXCEPT ALL for the modes without a key. It also rebuilds the new
snapshot from the old one plus the delta in SQL and checks it equals the new snapshot.

  python tests/e2e_delta.py --bin build/fastcmp [--keep DIR] [-k name]
"""
import argparse
import datetime as dt
import decimal
import json
import math
import os
import random
import shutil
import subprocess
import sys
import tempfile
from collections import Counter

import duckdb
import pyarrow as pa
import pyarrow.orc as paorc
import pyarrow.parquet as pq
import yaml

BIN = None
ROOT = None
FAILS = []
CASES = []


def case(fn):
    CASES.append(fn)
    return fn


def norm(v):
    if v is None:
        return None
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        return 0.0 if v == 0 else v
    if isinstance(v, decimal.Decimal):
        return ("dec", v.normalize() if v != 0 else decimal.Decimal(0))
    if isinstance(v, (bytes, bytearray)):
        return ("bin", bytes(v))
    return v


def run(args, expect_exit=None):
    p = subprocess.run([BIN] + args, capture_output=True, text=True)
    if expect_exit is not None and p.returncode != expect_exit:
        raise AssertionError(f"exit {p.returncode}, expected {expect_exit}\nstdout: {p.stdout}\nstderr: {p.stderr}")
    return p


def check(name, cond, msg=""):
    if not cond:
        raise AssertionError(f"{name}: {msg}")


def d(name):
    p = os.path.join(ROOT, name)
    shutil.rmtree(p, ignore_errors=True)
    os.makedirs(p)
    return p


def write(t, path, fmt="parquet", parts=2):
    os.makedirs(path, exist_ok=True)
    n = t.num_rows
    step = max(1, (n + parts - 1) // parts)
    for i in range(parts):
        s = t.slice(i * step, step)
        if fmt == "orc":
            paorc.write_table(s, os.path.join(path, f"f{i}.orc"))
        else:
            pq.write_table(s, os.path.join(path, f"f{i}.parquet"), row_group_size=max(1, step // 3))


def read_delta(out, sub="data"):
    p = os.path.join(out, sub)
    files = sorted(os.path.join(p, f) for f in os.listdir(p))
    if not files:
        return None
    return pa.concat_tables([pq.read_table(f) for f in files])


# ---------------------------------------------------------------- data

SCHEMA = pa.schema([
    ("id", pa.int64()), ("k2", pa.string()), ("amount", pa.float64()), ("qty", pa.int32()),
    ("price", pa.decimal128(12, 2)), ("ts", pa.timestamp("us")), ("day", pa.date32()), ("flag", pa.bool_()),
    ("note", pa.string()), ("etl_time", pa.string()), ("plat_dt", pa.string()),
])


def rnd_row(rng, key, side):
    def maybe(v):
        return None if rng.random() < 0.08 else v
    a = rng.choice([0.0, -0.0, float("nan"), 1.5, 2.25, 3.0])
    return {
        "id": key[0], "k2": key[1],
        "amount": maybe(a), "qty": maybe(rng.randint(0, 3)),
        "price": maybe(decimal.Decimal(rng.randint(0, 400)) / 100),
        "ts": maybe(dt.datetime(2026, 1, 1) + dt.timedelta(days=rng.randint(0, 90), seconds=rng.randint(0, 5))),
        "day": maybe(dt.date(2025, 1, 1) + dt.timedelta(days=rng.randint(0, 500))),
        "flag": maybe(rng.random() < 0.5), "note": maybe(rng.choice(["", "x", "y", "NULL", "z" * 30])),
        "etl_time": f"2026-12-{18 + side} 01:00:{rng.randint(0, 59):02d}", "plat_dt": f"2026121{8 + side}",
    }


def mutate(rng, row, side):
    r = dict(row)
    for c in rng.sample(["amount", "qty", "price", "ts", "day", "flag", "note"], rng.randint(1, 3)):
        r[c] = rnd_row(rng, (row["id"], row["k2"]), side)[c]
    r["etl_time"] = rnd_row(rng, (0, ""), side)["etl_time"]
    r["plat_dt"] = f"2026121{8 + side}"
    return r


def snapshots(seed, n=600, change=0.4, dup_keys=0, null_keys=0):
    rng = random.Random(seed)
    keys = [(i, rng.choice(["a", "b"])) for i in range(n)]
    keys = list(dict.fromkeys(keys))
    left = [rnd_row(rng, k, 0) for k in keys]
    for i in range(null_keys):
        left.append(rnd_row(rng, (None, f"n{i}"), 0))
    right = []
    for r in left:
        x = rng.random()
        if x < 0.1:
            continue  # deleted
        if x < 0.1 + change:
            right.append(mutate(rng, r, 1))
        else:
            r2 = dict(r)
            r2["etl_time"] = rnd_row(rng, (0, ""), 1)["etl_time"]  # only the excluded columns move
            r2["plat_dt"] = "20261219"
            right.append(r2)
    for i in range(n // 10):
        right.append(rnd_row(rng, (n + i, "a"), 1))
    for i in range(dup_keys):
        right.append(mutate(rng, right[i], 1))
        left.append(mutate(rng, left[i + 5], 0))
    rng.shuffle(right)
    return pa.Table.from_pylist(left, SCHEMA), pa.Table.from_pylist(right, SCHEMA)


# ---------------------------------------------------------------- oracles

def keyed_oracle(lt, rt, key, compared):
    con = duckdb.connect()
    con.register("l", lt)
    con.register("r", rt)
    on = " AND ".join(f"l.{k} IS NOT DISTINCT FROM r.{k}" for k in key)
    # equality with NaN == NaN and -0.0 == 0.0, NULL == NULL
    def same(c):
        if c == "amount":
            return f"((isnan(l.{c}) AND isnan(r.{c})) OR l.{c} IS NOT DISTINCT FROM r.{c})"
        return f"l.{c} IS NOT DISTINCT FROM r.{c}"
    lk = " AND ".join(f"l.{k} IS NULL" for k in key[:1])
    flags = ", ".join(f"CASE WHEN {same(c)} THEN 0 ELSE 1 END AS ch_{c}" for c in compared)
    # FULL OUTER JOIN with a marker per side tells absent rows from NULL keys
    rows = con.execute(f"""
        SELECT l._m AS lm, r._m AS rm, {', '.join('r.' + k + ' AS rk_' + k for k in key)},
               {', '.join('l.' + k + ' AS lk_' + k for k in key)}, {flags}
        FROM (SELECT *, 1 AS _m FROM l) l FULL OUTER JOIN (SELECT *, 1 AS _m FROM r) r ON {on}""").fetchall()
    cols = [x[0] for x in con.description] if False else None
    out = Counter()
    nk = len(key)
    for row in rows:
        lm, rm = row[0], row[1]
        rk = tuple(norm(v) for v in row[2:2 + nk])
        lk_ = tuple(norm(v) for v in row[2 + nk:2 + 2 * nk])
        ch = row[2 + 2 * nk:]
        if lm is None:
            out[("I", rk, None)] += 1
        elif rm is None:
            out[("D", lk_, None)] += 1
        elif any(ch):
            out[("U", rk, ",".join(c for c, f in zip(compared, ch) if f))] += 1
    return out


def got_keyed(out, key):
    t = read_delta(out)
    res = Counter()
    if t is None:
        return res
    for r in t.to_pylist():
        res[(r["fc_op"], tuple(norm(r[k]) for k in key), r["fc_changed"])] += r["fc_count"]
    return res


def multiset(t, cols):
    return Counter(tuple(norm(r[c]) for c in cols) for r in t.select(cols).to_pylist())


def rebuild_keyed(lt, delta, key):
    """Old snapshot + delta -> new snapshot, the way the storage plan's view does it."""
    con = duckdb.connect()
    con.register("l", lt)
    con.register("c", delta)
    cols = lt.column_names
    on = " AND ".join(f"l.{k} IS NOT DISTINCT FROM c.{k}" for k in key)
    keep = con.execute(f"SELECT l.* FROM l ANTI JOIN c ON {on}").to_arrow_table()
    add = con.execute(f"SELECT {', '.join(cols)} FROM c WHERE fc_op IN ('I', 'U')").to_arrow_table()
    return pa.concat_tables([keep, add.cast(keep.schema)])


def rebuild_multiset(lt, delta, ident):
    """Without a key: count copies per identity, add inserts, subtract deletes."""
    base = multiset(lt, ident)
    for r in delta.to_pylist():
        k = tuple(norm(r[c]) for c in ident)
        if r["fc_op"] == "I":
            base[k] += r["fc_count"]
        else:
            base[k] -= r["fc_count"]
    return +base


# ---------------------------------------------------------------- cases

ALL = [f.name for f in SCHEMA]
EXCL = ["etl_time", "plat_dt"]
CMP = [c for c in ALL if c not in ("id", "k2") + tuple(EXCL)]


@case
def key_mode_matches_full_outer_join():
    for seed, fmt in [(1, "parquet"), (2, "orc"), (3, "parquet")]:
        lt, rt = snapshots(seed, null_keys=3)
        root = d(f"km{seed}")
        write(lt, f"{root}/l", fmt)
        write(rt, f"{root}/r", fmt, parts=3)
        out = f"{root}/out"
        args = ["delta", "--left", f"{root}/l", "--right", f"{root}/r", "--key", "id,k2", "--exclude", "etl_*,plat_*", "-o", out]
        if seed == 3:  # and D rows with the old values (the default)
            args += ["--partitions", "4", "--spill-compression", "lz4", "-t", "2"]
        else:
            args += ["--key-only-deletes"]
        run(args, 1)
        exp = keyed_oracle(lt, rt, ["id", "k2"], CMP)
        got = got_keyed(out, ["id", "k2"])
        check("rows", got == exp, f"unexpected {list((got - exp).items())[:3]} missing {list((exp - got).items())[:3]}")
        delta = read_delta(out)
        dels = delta.filter(pa.compute.equal(delta["fc_op"], "D")).to_pylist()
        check("fc_side", all(r["fc_side"] == ("left" if r["fc_op"] == "D" else "right") for r in delta.to_pylist()), "fc_side")
        if seed == 3:  # D rows carry the old row
            olds = multiset(lt, ["id", "k2"] + CMP)
            check("old values", all(olds[tuple(norm(r[c]) for c in ["id", "k2"] + CMP)] > 0 for r in dels), "D row not in old")
        else:  # tombstones: deletes carry only the key
            check("tombstone", all(r["note"] is None and r["etl_time"] is None for r in dels), "delete has values")
        # rebuild the new snapshot
        rb = rebuild_keyed(lt, delta, ["id", "k2"])
        check("rebuild", multiset(rb, ["id", "k2"] + CMP) == multiset(rt, ["id", "k2"] + CMP), "rebuilt != new")
        rep = json.load(open(f"{out}/report.json"))
        check("report", rep["inserts"] == sum(v for k, v in exp.items() if k[0] == "I"), "inserts")
        check("report", rep["updates"] == sum(v for k, v in exp.items() if k[0] == "U"), "updates")
        check("report", rep["key_quality"]["null_key_rows"]["left"] == 3, "null keys")
        per_col = Counter()
        for (op, _, ch), v in exp.items():
            if op == "U":
                for c in ch.split(","):
                    per_col[c] += v
        check("columns", {c["name"]: c["changed"] for c in rep["columns"] if c["changed"]} == dict(per_col), "per column")
        check("carried", rep["carried_columns"] == EXCL, rep["carried_columns"])


@case
def delete_values_keeps_old_rows():
    lt, rt = snapshots(4)
    root = d("dv")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r")
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "--key", "id,k2", "--delete-values", "-o", f"{root}/out"], 1)
    delta = read_delta(f"{root}/out")
    dels = Counter(tuple(norm(r[c]) for c in ALL) for r in delta.to_pylist() if r["fc_op"] == "D")
    con = duckdb.connect()
    con.register("l", lt)
    con.register("r", rt)
    exp = con.execute("SELECT * FROM l ANTI JOIN r ON l.id IS NOT DISTINCT FROM r.id AND l.k2 IS NOT DISTINCT FROM r.k2").fetchall()
    check("deletes", dels == Counter(tuple(norm(v) for v in r) for r in exp), "old values")


@case
def no_key_all_columns_is_except_all():
    lt, rt = snapshots(5)
    # whole-row duplicates on both sides
    lt = pa.concat_tables([lt, lt.slice(0, 20), lt.slice(0, 5)])
    rt = pa.concat_tables([rt, rt.slice(0, 7)])
    root = d("nk")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r", "orc")
    out = f"{root}/out"
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out], 1)
    con = duckdb.connect()
    con.register("l", lt)
    con.register("r", rt)
    exp_d = Counter(tuple(norm(v) for v in r) for r in con.execute("SELECT * FROM l EXCEPT ALL SELECT * FROM r").fetchall())
    exp_i = Counter(tuple(norm(v) for v in r) for r in con.execute("SELECT * FROM r EXCEPT ALL SELECT * FROM l").fetchall())
    delta = read_delta(out)
    got = {"D": Counter(), "I": Counter()}
    for r in delta.to_pylist():
        check("no updates", r["fc_op"] in ("I", "D") and r["fc_changed"] is None, r["fc_op"])
        got[r["fc_op"]][tuple(norm(r[c]) for c in ALL)] += r["fc_count"]
    check("deletes", got["D"] == exp_d, "D")
    check("inserts", got["I"] == exp_i, "I")
    check("rebuild", rebuild_multiset(lt, delta, ALL) == multiset(rt, ALL), "rebuilt != new")
    rep = json.load(open(f"{out}/report.json"))
    check("mode", rep["mode"] == "identity" and rep["updates"] == 0, rep["mode"])
    # without a key the multiset engine runs, which does not count repeated rows
    check("dups", rep["key_quality"]["duplicate_keys"] is None, rep["key_quality"])
    s = json.load(open(f"{out}/summary.json"))
    check("engine", s["engine"] == "multiset" and s["duplicate_rows"] is None, s["engine"])


@case
def no_key_with_excluded_columns():
    # identity = every column but etl_time/plat_dt; those are carried in the output
    lt, rt = snapshots(6)
    lt = pa.concat_tables([lt, lt.slice(0, 10)])
    root = d("nkx")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r")
    out = f"{root}/out"
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "--exclude", "etl_time,plat_*", "-o", out], 1)
    ident = [c for c in ALL if c not in EXCL]
    sel = ", ".join(ident)
    con = duckdb.connect()
    con.register("l", lt)
    con.register("r", rt)
    exp_d = Counter(tuple(norm(v) for v in r) for r in con.execute(f"SELECT {sel} FROM l EXCEPT ALL SELECT {sel} FROM r").fetchall())
    exp_i = Counter(tuple(norm(v) for v in r) for r in con.execute(f"SELECT {sel} FROM r EXCEPT ALL SELECT {sel} FROM l").fetchall())
    delta = read_delta(out)
    got = {"D": Counter(), "I": Counter()}
    rows_r = {tuple(norm(r[c]) for c in ALL) for r in rt.to_pylist()}
    rows_l = {tuple(norm(r[c]) for c in ALL) for r in lt.to_pylist()}
    for r in delta.to_pylist():
        got[r["fc_op"]][tuple(norm(r[c]) for c in ident)] += r["fc_count"]
        full = tuple(norm(r[c]) for c in ALL)
        # carried values come from a real row of that side
        check("carried", full in (rows_r if r["fc_op"] == "I" else rows_l), f"{r['fc_op']} row with made-up carried values")
    check("deletes", got["D"] == exp_d, "D")
    check("inserts", got["I"] == exp_i, "I")
    check("rebuild", rebuild_multiset(lt, delta, ident) == multiset(rt, ident), "rebuilt != new")


@case
def duplicate_key_policies():
    lt, rt = snapshots(7, dup_keys=4)
    root = d("dup")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r")
    base = ["delta", "--left", f"{root}/l", "--right", f"{root}/r", "--key", "id,k2", "--exclude", "etl_time,plat_dt"]
    p = run(base + ["-o", f"{root}/o1"], 2)
    check("fail", "duplicate key" in p.stderr and not os.path.exists(f"{root}/o1"), p.stderr)
    run(base + ["-o", f"{root}/o2", "--on-duplicate", "separate"], 1)
    dups = read_delta(f"{root}/o2", "duplicates")
    rep = json.load(open(f"{root}/o2/report.json"))
    kq = rep["key_quality"]
    check("separate", dups.num_rows == kq["separated_rows"] and kq["unique"] is False, kq)
    dupkeys = {(r["id"], r["k2"]) for r in dups.to_pylist()}
    delta = read_delta(f"{root}/o2")
    check("separate", not any((r["id"], r["k2"]) in dupkeys for r in delta.to_pylist()), "dup key in delta")
    con = duckdb.connect()
    con.register("l", lt)
    con.register("r", rt)
    nd = con.execute("SELECT count(*) FROM (SELECT id, k2 FROM l GROUP BY 1, 2 HAVING count(*) > 1)").fetchone()[0]
    check("dup count", kq["duplicate_keys"]["left"] == nd, f"{kq} vs {nd}")
    run(base + ["-o", f"{root}/o3", "--on-duplicate", "multiset"], 1)
    rep3 = json.load(open(f"{root}/o3/report.json"))
    check("multiset", rep3["rows"]["left"] == rep3["unchanged"] + rep3["updates"] + rep3["deletes"], "left balance")
    check("multiset", rep3["rows"]["right"] == rep3["unchanged"] + rep3["updates"] + rep3["inserts"], "right balance")


@case
def group_by_month_and_glob_ignore():
    lt, rt = snapshots(8)
    root = d("grp")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r")
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "--key", "id,k2", "--ignore", "plat_*",
         "--exclude", "etl_time", "--group-by", "ts:month", "-o", f"{root}/out"], 1)
    rep = json.load(open(f"{root}/out/report.json"))
    check("ignored", "plat_dt" not in rep["carried_columns"] + rep["compared_columns"], rep["carried_columns"])
    delta = read_delta(f"{root}/out")
    check("ignored", "plat_dt" not in delta.column_names and "__group" not in delta.column_names, delta.column_names)
    con = duckdb.connect()
    con.register("r", rt)
    exp = dict(con.execute("SELECT coalesce(strftime(ts, '%Y-%m'), 'NULL'), count(*) FROM r GROUP BY 1").fetchall())
    got = {g["value"]: g["rows_right"] for g in rep["groups"] if g["rows_right"]}
    check("groups", got == exp, f"{got} vs {exp}")
    ins = sum(g["inserts"] for g in rep["groups"])
    check("groups", ins == rep["inserts"], "insert total")


@case
def identical_exit_0_and_analyze_multi_table():
    lt, rt = snapshots(9)
    root = d("an")
    write(lt, f"{root}/a1")
    write(rt, f"{root}/a2")
    lt2, rt2 = snapshots(10, change=0.05)
    write(lt2, f"{root}/b1")
    write(rt2, f"{root}/b2")
    run(["delta", "--left", f"{root}/a1", "--right", f"{root}/a1", "--key", "id,k2", "-o", f"{root}/same"], 0)
    job = {
        "columns": {"exclude": ["etl_time", "plat_*"]},
        "tables": [
            {"name": "ods.a", "key": ["id", "k2"], "pairs": [{"left": f"{root}/a1", "right": f"{root}/a2"},
                                                         {"left": f"{root}/a2", "right": f"{root}/a2"}]},
            {"name": "ods.b", "pairs": [{"left": f"{root}/b1", "right": f"{root}/b2"}]},
        ],
    }
    with open(f"{root}/job.yaml", "w") as f:
        yaml.safe_dump(job, f)
    run(["analyze", "-c", f"{root}/job.yaml", "-o", f"{root}/rep"], 0)
    s = json.load(open(f"{root}/rep/summary.json"))
    check("summary", [t["table"] for t in s] and {t["table"] for t in s} == {"ods.a", "ods.b"}, s)
    a = json.load(open(f"{root}/rep/ods.a/report.json"))
    check("pairs", len(a["pairs"]) == 2 and a["pairs"][1]["inserts"] == 0, "second pair identical")
    check("merged", a["rows"]["right"] == 2 * rt.num_rows, a["rows"])
    check("md", "多表汇总" in open(f"{root}/rep/summary.md").read(), "summary.md")
    p = run(["analyze", "--left", f"{root}/a1", "--right", f"{root}/a2", "--key", "id,k2"], 0)
    check("stdout", "## 行数" in p.stdout, p.stdout[:200])


@case
def bad_options_exit_2():
    lt, rt = snapshots(11, n=50)
    root = d("bad")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r")
    for extra, msg in [(["--key", "nope"], "not a compared column"), (["--key", "id", "--exclude", "id"], "also excluded"),
                       (["--exclude", "*"], "nothing left"), (["--on-duplicate", "x", "--key", "id"], "on_duplicate"),
                       (["--group-by", "note:week"], "unit")]:
        p = run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/o"] + extra, 2)
        check("message", msg in p.stderr, p.stderr)


@case
def hive3_compat_output():
    """delta --compat hive3: snappy, INT96 timestamps, footer writer.time.zone=UTC; same rows as the default."""
    lt, rt = snapshots(13, n=400)
    root = d("hive3")
    write(lt, f"{root}/l")
    write(rt, f"{root}/r")
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/hive", "--key", "id",
         "--compat", "hive3", "--delete-values"], 1)
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/plain2", "--key", "id",
         "--delete-values"], 1)
    files = sorted(os.listdir(f"{root}/hive/data"))
    check("files", len(files) > 0)
    for f in files:
        pf = pq.ParquetFile(f"{root}/hive/data/{f}")
        md = pf.metadata
        check("codec", all(md.row_group(0).column(i).compression == "SNAPPY" for i in range(md.num_columns)), f)
        check("int96", pf.schema.column(pf.schema.names.index("ts")).physical_type == "INT96", f)
        check("tz", (md.metadata or {}).get(b"writer.time.zone") == b"UTC", f)
    def rows(sub):
        p = f"{root}/{sub}/data"
        t = pa.concat_tables([pq.read_table(os.path.join(p, f), coerce_int96_timestamp_unit="us")
                              for f in sorted(os.listdir(p))])
        t = t.replace_schema_metadata(None)
        return Counter(tuple(norm(v) for v in r.values()) for r in t.to_pylist())
    check("same rows", rows("hive") == rows("plain2"))
    s = json.load(open(f"{root}/hive/summary.json"))
    check("summary", s["options"]["compat"] == "hive3" and s["options"]["compression"] == "snappy", str(s["options"]))
    sql = open(f"{root}/hive/create_table.sql").read()
    check("create_table.sql", "CREATE EXTERNAL TABLE IF NOT EXISTS hive (\n  `id` BIGINT," in sql
          and "  `fc_op` STRING,\n  `fc_side` STRING,\n  `fc_count` BIGINT,\n  `fc_changed` STRING\n)" in sql and "`price` DECIMAL(12,2)" in sql and "`ts` TIMESTAMP" in sql
          and f"LOCATION '{root}/hive/data';" in sql and "Hive 3" not in sql, sql)


@case
def result_table_stats_and_hive():
    """The example of the docs: source columns + fc_* markers, with and without a key; the stats
    table; create_table.sql with a partition; --beeline runs it (a stand-in beeline here)."""
    D = decimal.Decimal
    root = d("unified")
    old = pa.table({"id": pa.array([1, 2, 3, 3], pa.int64()), "name": ["张三", "李四", "王五", "王五"],
                    "amount": pa.array([D("100.00"), D("200.00"), D("300.00"), D("300.00")], pa.decimal128(10, 2))})
    new = pa.table({"id": pa.array([1, 2, 4], pa.int64()), "name": ["张三", "李四", "赵六"],
                    "amount": pa.array([D("100.00"), D("250.00"), D("400.00")], pa.decimal128(10, 2))})
    write(old, f"{root}/l", parts=1)
    write(new, f"{root}/r", parts=1)
    rows = lambda out: sorted((r["id"], r["name"], str(r["amount"]), r["fc_op"], r["fc_side"], r["fc_count"], r["fc_changed"])
                              for r in read_delta(out).to_pylist())
    out = f"{root}/rows"
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out], 1)
    check("columns", read_delta(out).column_names == ["id", "name", "amount", "fc_op", "fc_side", "fc_count", "fc_changed"],
          str(read_delta(out).column_names))
    check("no key", rows(out) == [(2, "李四", "200.00", "D", "left", 1, None), (2, "李四", "250.00", "I", "right", 1, None),
                                  (3, "王五", "300.00", "D", "left", 2, None), (4, "赵六", "400.00", "I", "right", 1, None)],
          str(rows(out)))
    out = f"{root}/key"
    run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out, "--key", "id", "--on-duplicate", "multiset"], 1)
    check("key", rows(out) == [(2, "李四", "250.00", "U", "right", 1, "amount"), (3, "王五", "300.00", "D", "left", 1, None),
                               (3, "王五", "300.00", "D", "left", 1, None), (4, "赵六", "400.00", "I", "right", 1, None)],
          str(rows(out)))
    st = pq.read_table(f"{out}/stats").to_pylist()
    check("stats", len(st) == 1, str(st))
    st = st[0]
    check("stats", (st["match_by"], st["key_columns"], st["left_rows"], st["right_rows"], st["inserts"], st["updates"],
                    st["deletes"], st["unchanged"], st["changed_columns"], st["exit_code"])
          == ("key", "id", 4, 3, 1, 1, 2, 1, "amount=1", 1), str(st))
    # the same through the old command name
    run(["delta", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/alias", "--key", "id",
         "--on-duplicate", "multiset"], 1)
    check("alias", rows(f"{root}/alias") == rows(out), "delta differs from diff")
    # partitioned tables and beeline
    bindir = d("unified_bin")
    fake = os.path.join(bindir, "beeline")
    with open(fake, "w") as f:
        f.write('#!/bin/sh\necho "$@" > "$0.args"\nwhile [ $# -gt 0 ]; do [ "$1" = -f ] && cp "$2" "$0.sql"; shift; done\n'
                'exit ${FAKE_EXIT:-0}\n')
    os.chmod(fake, 0o755)
    out = f"{root}/orders_diff/dt=20261231"
    base = ["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", out, "--key", "id", "--on-duplicate", "multiset",
            "--hive-partition", "dt=20261231", "--beeline", "jdbc:hive2://hs2:10000/audit", "--beeline-bin", fake,
            "--beeline-user", "etl"]
    run(base, 1)
    args = open(fake + ".args").read().split()
    check("beeline args", args[:4] == ["-u", "jdbc:hive2://hs2:10000/audit", "-n", "etl"] and args[4] == "-f", str(args))
    sql = open(fake + ".sql").read()
    check("beeline sql", sql == open(f"{out}/create_table.sql").read(), "beeline got other statements")
    for t, sub in [("orders_diff", "data"), ("orders_diff_stats", "stats")]:
        check("ddl", f"CREATE EXTERNAL TABLE IF NOT EXISTS {t} (" in sql
              and f"ALTER TABLE {t} DROP IF EXISTS PARTITION (`dt`='20261231');" in sql
              and f"ALTER TABLE {t} ADD PARTITION (`dt`='20261231') LOCATION '{out}/{sub}';" in sql, sql)
    check("ddl", sql.count("PARTITIONED BY (`dt` STRING)") == 2, sql)
    env = dict(os.environ, FAKE_EXIT="3")
    p = subprocess.run([BIN] + base + ["--overwrite"], capture_output=True, text=True, env=env)
    check("beeline fails", p.returncode == 2 and "by hand" in p.stderr and os.path.exists(f"{out}/_SUCCESS"), p.stderr)
    # names that clash
    p = run(["diff", "--left", f"{root}/l", "--right", f"{root}/r", "-o", f"{root}/bad", "--hive-partition", "id=1"], 2)
    check("partition clash", "partition column" in p.stderr, p.stderr)
    clash = old.rename_columns(["id", "fc_op", "amount"])
    write(clash, f"{root}/cl", parts=1)
    p = run(["diff", "--left", f"{root}/cl", "--right", f"{root}/cl", "-o", f"{root}/bad2"], 2)
    check("reserved name", "fc_op" in p.stderr and "--rename" in p.stderr, p.stderr)


def main():
    global BIN, ROOT
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--keep")
    ap.add_argument("-k")
    a = ap.parse_args()
    BIN = os.path.abspath(a.bin)
    ROOT = a.keep or tempfile.mkdtemp(prefix="fastcmp-delta-e2e-")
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
