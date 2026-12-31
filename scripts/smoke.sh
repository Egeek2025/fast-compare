#!/usr/bin/env bash
# Quick end-to-end check of a fastcmp binary that needs nothing but the binary itself
# (no Python): CSV in, Parquet out, diff without and with a key. Used by the build and on each
# packaged binary in plain el7/el8/el9 containers.
# Usage: scripts/smoke.sh path/to/fastcmp
set -euo pipefail
bin="$1"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/l" "$work/r"
printf 'id,name,amount\n1,a,1.5\n2,b,2.5\n3,c,3.5\n3,c,3.5\n4,,\n' > "$work/l/part-0.csv"
printf 'id,name,amount\n1,a,1.5\n2,b,9.5\n3,c,3.5\n5,e,5.5\n4,,\n' > "$work/r/part-0.csv"

fail() { echo "smoke: $*" >&2; exit 1; }

"$bin" version | grep -q '^fastcmp ' || fail "version"

# Same input on both sides: exit 0.
set +e; "$bin" diff --left "$work/l" --right "$work/l" -o "$work/same" > "$work/log" 2>&1; rc=$?; set -e
[[ $rc == 0 ]] || { cat "$work/log"; fail "identical inputs: exit $rc, expected 0"; }

# Left has (2,b,2.5) and one extra (3,c,3.5); right has (2,b,9.5) and (5,e,5.5): exit 1.
set +e; "$bin" diff --left "$work/l" --right "$work/r" -o "$work/diff" -t 2 > "$work/log" 2>&1; rc=$?; set -e
[[ $rc == 1 ]] || { cat "$work/log"; fail "diff: exit $rc, expected 1"; }
[[ -f "$work/diff/_SUCCESS" ]] || fail "diff: no _SUCCESS"
ls "$work/diff/data/"*.parquet > /dev/null || fail "diff: no Parquet output"
ls "$work/diff/stats/"*.parquet > /dev/null || fail "diff: no stats table"
grep -q 'CREATE EXTERNAL TABLE IF NOT EXISTS diff ' "$work/diff/create_table.sql" || fail "diff: no create_table.sql"
summary="$(tr -d ' \n' < "$work/diff/summary.json")"
[[ $summary == *'"deletes":2,'* && $summary == *'"inserts":2,'* ]] || fail "diff: unexpected counts in summary.json"

# Keyed (delta is the old name of diff): id 5 inserted, id 2 updated, nothing deleted (id 3 is duplicated on the left).
set +e; "$bin" delta --left "$work/l" --right "$work/r" --key id --on-duplicate separate -o "$work/delta" > "$work/log" 2>&1; rc=$?; set -e
[[ $rc == 1 ]] || { cat "$work/log"; fail "delta: exit $rc, expected 1"; }
tr -d ' \n' < "$work/delta/report.json" | grep -q '"inserts":1,"updates":1,"deletes":0' \
  || fail "delta: unexpected counts in report.json"
echo "smoke: ok ($("$bin" version))"
