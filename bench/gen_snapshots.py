"""Generates two daily snapshots of a keyed table for benchmarking `fastcmp delta`.

  python gen_snapshots.py OUT_DIR --rows 20000000 --cols 40 [--update 0.4] [--delete 0.02] [--insert 0.02]

Writes OUT_DIR/left and OUT_DIR/right as Parquet (zstd, 1M-row row groups, one file
per 2M rows). Columns: id (BIGINT, the key), value columns in a fixed mix of BIGINT,
DOUBLE, DECIMAL(18,2), STRING, DATE and TIMESTAMP, then etl_time (TIMESTAMP, different
on every row of the right side) and plat_dt (STRING). The right side: `delete` of the
ids are gone, `update` of the rest change 1 to 3 value columns, `insert` new ids.
Everything is derived from a fixed seed, so expected counts are known (expected.json).
"""
import argparse
import json
import os

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

KINDS = ["i64", "f64", "dec", "str", "str", "i64", "date", "ts", "f64", "str"]


def col_kind(j):
    return KINDS[j % len(KINDS)]


def values(kind, rng, n, j):
    if kind == "i64":
        return pa.array(rng.integers(0, 1 << 40, n, dtype=np.int64))
    if kind == "f64":
        return pa.array(np.round(rng.random(n) * 1e6, 2))
    if kind == "dec":  # decimal128 from unscaled int64 values: low word, then the sign-extended high word
        lo = rng.integers(0, 10**12, n, dtype=np.int64)
        words = np.stack([lo, np.zeros(n, dtype=np.int64)], axis=1)
        return pa.Array.from_buffers(pa.decimal128(18, 2), n, [None, pa.py_buffer(words.tobytes())])
    if kind == "str":
        vocab = VOCAB[j % len(VOCAB)]
        return pa.DictionaryArray.from_arrays(pa.array(rng.integers(0, len(vocab), n, dtype=np.int32)), vocab).cast(pa.string())
    if kind == "date":
        return pa.array(rng.integers(17000, 20800, n, dtype=np.int32)).cast(pa.date32())
    if kind == "ts":
        return pa.array(rng.integers(1.5e15, 1.8e15, n, dtype=np.int64)).cast(pa.timestamp("us"))
    raise ValueError(kind)


VOCAB = []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--rows", type=int, default=20_000_000)
    ap.add_argument("--cols", type=int, default=40, help="value columns")
    ap.add_argument("--update", type=float, default=0.4)
    ap.add_argument("--delete", type=float, default=0.02)
    ap.add_argument("--insert", type=float, default=0.02)
    ap.add_argument("--chunk", type=int, default=2_000_000)
    a = ap.parse_args()
    rng0 = np.random.default_rng(7)
    for size in (50, 2000, 100000):
        words = [f"v{size}_{i:06d}_" + "x" * int(rng0.integers(0, 16)) for i in range(size)]
        VOCAB.append(pa.array(words))
    names = [f"c{j:03d}_{col_kind(j)}" for j in range(a.cols)]
    os.makedirs(f"{a.out}/left", exist_ok=True)
    os.makedirs(f"{a.out}/right", exist_ok=True)
    exp = {"rows_left": 0, "rows_right": 0, "updates": 0, "deletes": 0, "inserts": 0, "col_changed": [0] * a.cols}
    n_chunks = (a.rows + a.chunk - 1) // a.chunk
    for ci in range(n_chunks):
        lo, hi = ci * a.chunk, min(a.rows, (ci + 1) * a.chunk)
        n = hi - lo
        rng = np.random.default_rng(1000 + ci)
        ids = np.arange(lo, hi, dtype=np.int64)
        cols = [values(col_kind(j), rng, n, j) for j in range(a.cols)]
        left = pa.table([pa.array(ids)] + cols + [
            pa.array(np.full(n, 1_765_000_000_000_000, dtype=np.int64)).cast(pa.timestamp("us")),
            pa.array(["20261218"] * n)], names=["id"] + names + ["etl_time", "plat_dt"])
        pq.write_table(left, f"{a.out}/left/part-{ci:04d}.parquet", compression="zstd", row_group_size=1 << 20)
        # right side
        r2 = np.random.default_rng(5000 + ci)
        u = r2.random(n)
        keep = u >= a.delete
        upd = (u >= a.delete) & (u < a.delete + a.update * (1 - a.delete))
        new_cols = []
        nch = r2.integers(1, 4, n)
        changed = np.zeros((a.cols, n), dtype=bool)
        for k in range(3):
            pick = r2.integers(0, a.cols, n)
            m = upd & (nch > k)
            changed[pick[m], np.nonzero(m)[0]] = True
        for j in range(a.cols):
            m = changed[j]
            if not m.any():
                new_cols.append(cols[j])
                continue
            fresh = values(col_kind(j), r2, n, j)
            # a fresh value can equal the old one by chance (small vocabularies); count real changes only
            same = pa.compute.equal(fresh, cols[j]).to_numpy(zero_copy_only=False)
            m = m & ~same
            changed[j] = m
            new_cols.append(pa.compute.if_else(pa.array(m), fresh, cols[j]))
        really = changed.any(axis=0) & keep
        exp["updates"] += int(really.sum())
        for j in range(a.cols):
            exp["col_changed"][j] += int((changed[j] & keep).sum())
        exp["deletes"] += int((~keep).sum())
        right = pa.table([pa.array(ids)] + new_cols + [
            pa.array(1_765_086_400_000_000 + r2.integers(0, 86_400_000_000, n)).cast(pa.timestamp("us")),
            pa.array(["20261219"] * n)], names=left.column_names).filter(pa.array(keep))
        n_ins = int(n * a.insert)
        ins_ids = np.arange(a.rows + lo, a.rows + lo + n_ins, dtype=np.int64)
        ins = pa.table([pa.array(ins_ids)] + [values(col_kind(j), r2, n_ins, j) for j in range(a.cols)] + [
            pa.array(np.full(n_ins, 1_765_086_400_000_000, dtype=np.int64)).cast(pa.timestamp("us")),
            pa.array(["20261219"] * n_ins)], names=left.column_names)
        exp["inserts"] += n_ins
        right = pa.concat_tables([right, ins])
        pq.write_table(right, f"{a.out}/right/part-{ci:04d}.parquet", compression="zstd", row_group_size=1 << 20)
        exp["rows_left"] += n
        exp["rows_right"] += right.num_rows
        print(f"chunk {ci + 1}/{n_chunks}", flush=True)
    exp["columns"] = names
    with open(f"{a.out}/expected.json", "w") as f:
        json.dump(exp, f, indent=1)
    print(json.dumps({k: v for k, v in exp.items() if k not in ("col_changed", "columns")}))


if __name__ == "__main__":
    main()
