#!/bin/sh
# Reads fastcmp output with Hive 3.1.3's own Parquet and ORC readers (hive-exec 3.1.3: parquet-mr 1.10.0, ORC 1.5),
# the way a Hive table over the output directory would.
#   tests/hive3/run.sh <diff dir> <columns> <hive types> [time zone]
#   tests/hive3/run.sh out/diff _side,_count,id,ts string:bigint:bigint:timestamp Asia/Taipei
# Needs Java and Maven; the first run downloads hive-exec and hadoop-client 3.1.0.
# VEC=1: read with Hive's vectorized readers instead (the default for Hive 3 queries), printing every
# row; needs Java 8, given as JAVA8=/path/to/java8/bin/java.
# Check that an output's create_table.sql parses with Hive's own parser:
#   java -cp 'tests/hive3/target/hiveread-1.jar:tests/hive3/target/lib/*' HiveParse out/create_table.sql
set -e
here=$(cd "$(dirname "$0")" && pwd)
[ -f "$here/target/hiveread-1.jar" ] || (cd "$here" && mvn -q -B package dependency:copy-dependencies -DoutputDirectory=target/lib)
opens="--add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED"
tz=${4:-UTC}
for f in "$1"/*.parquet "$1"/*.orc; do
  [ -f "$f" ] || continue
  if [ -n "$VEC" ]; then
    JAVA_TOOL_OPTIONS= ${JAVA8:-java} -Duser.timezone="$tz" -Dd64=true -cp "$here/target/hiveread-1.jar:$here/target/lib/*" HiveVecRead "$f" "$2" "$3" 2>/dev/null | grep -aE "^ROW|^OK|^FAIL|Exception" || echo "FAIL no output for $f"
  else
    java $opens -Duser.timezone="$tz" -cp "$here/target/hiveread-1.jar:$here/target/lib/*" HiveRead "$f" "$2" "$3" 2>/dev/null | grep -aE "^OK|^FAIL|cause" || echo "FAIL no output for $f"
  fi
done
