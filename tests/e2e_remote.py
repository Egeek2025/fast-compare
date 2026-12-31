"""End-to-end tests of fastcmp on S3 and HDFS.

Uses the helpers of e2e.py: every result is checked row by row against DuckDB's
EXCEPT ALL. Needs a running S3-compatible server and/or HDFS; a group is skipped
when its settings are missing.

  S3:   FASTCMP_S3_ENDPOINT=http://127.0.0.1:8333 FASTCMP_S3_BUCKET=bench
        AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
  HDFS: FASTCMP_HDFS=hdfs://localhost:9000  HADOOP_HOME=...  JAVA_HOME=...
        HADOOP_CONF_DIR=... (client settings of that cluster)

  python tests/e2e_remote.py --bin build/fastcmp [-k name]
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import uuid

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.fs as pafs
import pyarrow.orc as paorc
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import e2e  # noqa: E402
from e2e import CSV_CONVERT, check, compare_with_oracle, mutate, oracle, random_table, to_table  # noqa: E402

S3_ENDPOINT = os.environ.get("FASTCMP_S3_ENDPOINT")
S3_BUCKET = os.environ.get("FASTCMP_S3_BUCKET")
HDFS = os.environ.get("FASTCMP_HDFS")
RUN = uuid.uuid4().hex[:8]
CASES = []


def case(group):
    def deco(fn):
        CASES.append((group, fn))
        return fn
    return deco


_fs = {}


def s3():
    if "s3" not in _fs:
        scheme, host = S3_ENDPOINT.split("://", 1)
        _fs["s3"] = pafs.S3FileSystem(endpoint_override=host, scheme=scheme, region="us-east-1")
    return _fs["s3"]


def hdfs():
    if "hdfs" not in _fs:
        if "hadoop" not in os.environ.get("CLASSPATH", ""):
            jars = subprocess.run([os.path.join(os.environ["HADOOP_HOME"], "bin", "hadoop"), "classpath", "--glob"],
                                  capture_output=True, text=True, check=True).stdout.strip()
            os.environ["CLASSPATH"] = os.environ.get("HADOOP_CONF_DIR", "") + ":" + jars
        host, port = HDFS.split("://", 1)[1].split(":")
        _fs["hdfs"] = pafs.HadoopFileSystem(host, int(port))
    return _fs["hdfs"]


def s3_uri(name):
    return f"s3://{S3_BUCKET}/fastcmp-e2e-{RUN}/{name}"


def hdfs_uri(name):
    return f"{HDFS}/fastcmp-e2e-{RUN}/{name}"


def split(uri):
    """URI -> (pyarrow filesystem, path)."""
    if uri.startswith("s3://"):
        return s3(), uri[5:]
    rest = uri.split("://", 1)[1]
    return hdfs(), "/" + rest.split("/", 1)[1]


def put_parquet(t, uri, parts=1, row_group=None):
    fs, path = split(uri)
    fs.create_dir(path)
    step = max(1, (t.num_rows + parts - 1) // parts)
    for i in range(parts):
        pq.write_table(t.slice(i * step, step), f"{path}/f{i}.parquet", filesystem=fs, row_group_size=row_group)


def put_bytes(uri, data):
    fs, path = split(uri)
    with fs.open_output_stream(path, compression=None) as f:   # no automatic gzip for .gz names
        f.write(data)


def listing(uri):
    fs, path = split(uri)
    info = fs.get_file_info(path)
    if info.type == pafs.FileType.NotFound:
        return []
    return sorted(f.path[len(path) + 1:] for f in fs.get_file_info(pafs.FileSelector(path, recursive=True)))


def fetch(uri, local):
    """Copies an output directory down so the local checks of e2e.py apply."""
    fs, path = split(uri)
    shutil.rmtree(local, ignore_errors=True)
    pafs.copy_files(path, local, source_filesystem=fs, destination_filesystem=pafs.LocalFileSystem())
    return local


def run(args, expect_exit=None, env=None):
    p = subprocess.run([e2e.BIN] + args, capture_output=True, text=True, env=env)
    if expect_exit is not None and p.returncode != expect_exit:
        raise AssertionError(f"exit {p.returncode}, expected {expect_exit}\nstdout: {p.stdout}\nstderr: {p.stderr[-3000:]}")
    return p


def s3_args():
    return ["--s3-endpoint", S3_ENDPOINT, "--s3-region", "us-east-1"]


def tables(seed, n=20_000, frac=0.2):
    lrows = random_table(n, seed)
    return to_table(lrows), to_table(mutate(lrows, seed + 1, frac))


ALL = "SELECT k, v, f, s, b, dt FROM {}"


# ---------------------------------------------------------------- S3

@case("s3")
def s3_parquet_to_s3():
    lt, rt = tables(101)
    put_parquet(lt, s3_uri("p/l"), parts=3, row_group=3000)
    put_parquet(rt, s3_uri("p/r"), parts=2)
    run(["diff", "--left", s3_uri("p/l"), "--right", s3_uri("p/r"), "-o", s3_uri("p/out"), "-t", "3",
         "--partitions", "8"] + s3_args(), expect_exit=1)
    out = fetch(s3_uri("p/out"), os.path.join(e2e.ROOT, "s3p"))
    s = compare_with_oracle(out, *oracle(ALL.format("l"), ALL.format("r"), {"l": lt, "r": rt}))
    check("uris", s["left"]["files"][0]["path"].startswith(s3_uri("p/l/")), s["left"]["files"][0]["path"])
    check("uris", s["output"]["uri"] == s3_uri("p/out"), s["output"]["uri"])
    files = listing(s3_uri("p/out"))
    check("files", {"_SUCCESS", "schema.json", "summary.json"} <= set(files), str(files))


@case("s3")
def s3_orc_vs_csv_gz_endpoint_from_env():
    lt, rt = tables(111, frac=0.1)
    fs, path = split(s3_uri("oc/l"))
    fs.create_dir(path)
    with fs.open_output_stream(f"{path}/a.orc") as f:
        paorc.write_table(lt, f)
    buf = pa.BufferOutputStream()
    pacsv.write_csv(rt, buf)
    import gzip
    put_bytes(s3_uri("oc/r/part-0.csv.gz"), gzip.compress(buf.getvalue().to_pybytes()))
    env = dict(os.environ, AWS_ENDPOINT_URL=S3_ENDPOINT, AWS_REGION="us-east-1")
    run(["diff", "--left", s3_uri("oc/l"), "--right", s3_uri("oc/r"), "-o", s3_uri("oc/out")], expect_exit=1, env=env)
    out = fetch(s3_uri("oc/out"), os.path.join(e2e.ROOT, "s3oc"))
    right = pacsv.read_csv(pa.BufferReader(buf.getvalue()), convert_options=CSV_CONVERT(lt.schema))
    compare_with_oracle(out, *oracle(ALL.format("l"), ALL.format("r"), {"l": lt, "r": right}))


@case("s3")
def s3_skips_hidden_and_marker_files():
    lt, rt = tables(121, n=3000)
    put_parquet(lt, s3_uri("h/l"))
    put_parquet(rt, s3_uri("h/r"))
    put_bytes(s3_uri("h/l/_SUCCESS"), b"")
    put_bytes(s3_uri("h/l/.f0.parquet.crc"), b"junk")
    put_parquet(rt, s3_uri("h/l/_temporary/0"))
    run(["diff", "--left", s3_uri("h/l"), "--right", s3_uri("h/r"), "-o", s3_uri("h/out")] + s3_args(), expect_exit=1)
    out = fetch(s3_uri("h/out"), os.path.join(e2e.ROOT, "s3h"))
    s = compare_with_oracle(out, *oracle(ALL.format("l"), ALL.format("r"), {"l": lt, "r": rt}))
    check("hidden", len(s["left"]["files"]) == 1, str(s["left"]["files"]))


@case("s3")
def s3_overwrite_and_failed_runs():
    put_parquet(pa.table({"id": [1, 2]}), s3_uri("o/l"))
    put_parquet(pa.table({"id": [1, 3]}), s3_uri("o/r"))
    args = ["diff", "--left", s3_uri("o/l"), "--right", s3_uri("o/r"), "-o", s3_uri("o/out")] + s3_args()
    run(args, expect_exit=1)
    first = listing(s3_uri("o/out"))
    check("layout", "_SUCCESS" in first and any(f.startswith("data/part-") for f in first), str(first))
    run(args, expect_exit=2)                                    # exists, no --overwrite
    check("untouched", listing(s3_uri("o/out")) == first, str(listing(s3_uri("o/out"))))
    put_bytes(s3_uri("o/out/marker"), b"old")
    run(args + ["--overwrite"], expect_exit=1)
    check("overwrite", "marker" not in listing(s3_uri("o/out")), str(listing(s3_uri("o/out"))))
    # A run that fails after the output was opened leaves nothing behind.
    put_parquet(pa.table({"id": ["x"]}), s3_uri("o/bad"))      # string vs int64: no common type
    run(["diff", "--left", s3_uri("o/l"), "--right", s3_uri("o/bad"), "-o", s3_uri("o/out2")] + s3_args(), expect_exit=2)
    check("no partial output", listing(s3_uri("o/out2")) == [], str(listing(s3_uri("o/out2"))))
    run(["diff", "--left", s3_uri("o/l"), "--right", s3_uri("o/missing"), "-o", s3_uri("o/out3")] + s3_args(),
        expect_exit=2)
    check("no partial output", listing(s3_uri("o/out3")) == [], str(listing(s3_uri("o/out3"))))


@case("s3")
def s3_keys_not_read_from_job_file():
    root = e2e.d("s3yaml")
    open(f"{root}/job.yaml", "w").write(f"""
left: {{uri: {s3_uri('o/l')}}}
right: {{uri: {s3_uri('o/r')}}}
storage: {{s3: {{endpoint: "{S3_ENDPOINT}", access_key: AKIA}}}}
output: {{path: {root}/out}}
""")
    p = run(["diff", "--config", f"{root}/job.yaml"], expect_exit=2)
    check("message", "AWS_ACCESS_KEY_ID" in p.stderr, p.stderr)
    open(f"{root}/job.yaml", "w").write(f"""
left: {{uri: {s3_uri('o/l')}}}
right: {{uri: {s3_uri('o/r')}}}
storage: {{s3: {{endpoint: "{S3_ENDPOINT}", region: us-east-1}}}}
output: {{path: {root}/out}}
""")
    run(["diff", "--config", f"{root}/job.yaml"], expect_exit=1)


# ---------------------------------------------------------------- HDFS

@case("hdfs")
def hdfs_parquet_to_hdfs_atomic():
    lt, rt = tables(201)
    put_parquet(lt, hdfs_uri("p/l"), parts=2, row_group=4000)
    put_parquet(rt, hdfs_uri("p/r"), parts=3)
    args = ["diff", "--left", hdfs_uri("p/l"), "--right", hdfs_uri("p/r"), "-o", hdfs_uri("p/out"), "-t", "3"]
    run(args, expect_exit=1)
    out = fetch(hdfs_uri("p/out"), os.path.join(e2e.ROOT, "hdfsp"))
    exp = oracle(ALL.format("l"), ALL.format("r"), {"l": lt, "r": rt})
    s = compare_with_oracle(out, *exp)
    check("uris", s["right"]["files"][0]["path"].startswith(hdfs_uri("p/r/")), s["right"]["files"][0]["path"])
    run(args, expect_exit=2)                                    # exists, no --overwrite
    put_bytes(hdfs_uri("p/out/marker"), b"old")
    run(args + ["--overwrite"], expect_exit=1)
    check("overwrite", "marker" not in listing(hdfs_uri("p/out")), str(listing(hdfs_uri("p/out"))))
    siblings = [x for x in listing(hdfs_uri("p")) if "/" not in x]
    check("no temp dirs left", siblings == ["l", "out", "r"], str(siblings))
    fs, path = split(hdfs_uri("p/out/summary.json"))
    with fs.open_input_stream(path) as f:
        j = json.loads(f.read())
        check("summary", (j["inserts"], j["deletes"]) == (s["inserts"], s["deletes"]), "")


@case("hdfs")
def hdfs_vs_s3_to_local():
    if not S3_ENDPOINT:
        raise AssertionError("needs S3 too")
    lt, rt = tables(211, frac=0.05)
    put_parquet(lt, hdfs_uri("m/l"))
    put_parquet(rt, s3_uri("m/r"))
    root = e2e.d("mixed")
    run(["diff", "--left", hdfs_uri("m/l"), "--right", s3_uri("m/r"), "-o", f"{root}/out"] + s3_args(), expect_exit=1)
    compare_with_oracle(f"{root}/out", *oracle(ALL.format("l"), ALL.format("r"), {"l": lt, "r": rt}))


@case("hdfs")
def hdfs_nameservice_failover():
    """hdfs://<nameservice>/path with two NameNodes configured, the first one down:
    the Hadoop client's HA failover finds the live one."""
    host_port = HDFS.split("://", 1)[1]
    conf = e2e.d("haconf")
    shutil.copy(os.path.join(os.environ["HADOOP_CONF_DIR"], "core-site.xml"), conf)
    open(f"{conf}/hdfs-site.xml", "w").write(f"""<configuration>
 <property><name>dfs.nameservices</name><value>ns1</value></property>
 <property><name>dfs.ha.namenodes.ns1</name><value>nn1,nn2</value></property>
 <property><name>dfs.namenode.rpc-address.ns1.nn1</name><value>127.0.0.1:1</value></property>
 <property><name>dfs.namenode.rpc-address.ns1.nn2</name><value>{host_port}</value></property>
 <property><name>dfs.client.failover.proxy.provider.ns1</name>
   <value>org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider</value></property>
</configuration>""")
    lt, rt = tables(221, n=5000)
    put_parquet(lt, hdfs_uri("ha/l"))
    put_parquet(rt, hdfs_uri("ha/r"))
    env = {k: v for k, v in os.environ.items() if k != "CLASSPATH"}
    env["HADOOP_CONF_DIR"] = conf
    path = f"/fastcmp-e2e-{RUN}/ha"
    run(["diff", "--left", f"hdfs://ns1{path}/l", "--right", f"hdfs://ns1{path}/r", "-o", f"hdfs://ns1{path}/out"],
        expect_exit=1, env=env)
    out = fetch(hdfs_uri("ha/out"), os.path.join(e2e.ROOT, "hdfsha"))
    s = compare_with_oracle(out, *oracle(ALL.format("l"), ALL.format("r"), {"l": lt, "r": rt}))
    check("uri", s["output"]["uri"] == f"hdfs://ns1{path}/out", s["output"]["uri"])


@case("hdfs")
def hdfs_failed_run_leaves_nothing():
    put_parquet(pa.table({"id": [1, 2]}), hdfs_uri("f/l"))
    put_parquet(pa.table({"id": ["x"]}), hdfs_uri("f/bad"))
    run(["diff", "--left", hdfs_uri("f/l"), "--right", hdfs_uri("f/bad"), "-o", hdfs_uri("f/out")], expect_exit=2)
    check("clean", sorted(listing(hdfs_uri("f"))) == ["bad", "bad/f0.parquet", "l", "l/f0.parquet"],
          str(listing(hdfs_uri("f"))))


# ---------------------------------------------------------------- either

@case("any")
def unsupported_scheme():
    p = run(["diff", "--left", "gs://b/x", "--right", "gs://b/y", "-o", "/tmp/x"], expect_exit=2)
    check("message", "unsupported location" in p.stderr, p.stderr)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("-k")
    a = ap.parse_args()
    e2e.BIN = os.path.abspath(a.bin)
    e2e.ROOT = tempfile.mkdtemp(prefix="fastcmp-e2e-remote-")
    groups = {"any": True, "s3": bool(S3_ENDPOINT and S3_BUCKET), "hdfs": bool(HDFS)}
    fails, ran = [], 0
    for group, fn in CASES:
        if a.k and a.k not in fn.__name__:
            continue
        if not groups[group]:
            print(f"skip  {fn.__name__} ({group} not configured)")
            continue
        ran += 1
        try:
            fn()
            print(f"ok    {fn.__name__}")
        except Exception as e:  # noqa: BLE001
            fails.append(fn.__name__)
            print(f"FAIL  {fn.__name__}: {e}")
    for g, uri in (("s3", s3_uri("")), ("hdfs", hdfs_uri(""))):
        if groups[g]:
            try:
                fs, path = split(uri)
                fs.delete_dir(path.rstrip("/"))
            except Exception:  # noqa: BLE001
                pass
    shutil.rmtree(e2e.ROOT, ignore_errors=True)
    print(f"{len(fails)} failed" if fails else f"all passed ({ran} cases)")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
