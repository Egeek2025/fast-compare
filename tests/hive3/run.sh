#!/bin/sh
# Reads fastcmp output with Hive 3.1.3's own Parquet and ORC readers (hive-exec 3.1.3: parquet-mr 1.10.0, ORC 1.5),
# the way a Hive table over the output directory would.
#   tests/hive3/run.sh <diff dir> <columns> <hive types> [time zone]
#   tests/hive3/run.sh out/diff _side,_count,id,ts string:bigint:bigint:timestamp Asia/Taipei
# Needs Java and Maven; the first run downloads hive-exec and hadoop-client 3.1.0.
set -e
here=$(cd "$(dirname "$0")" && pwd)
[ -f "$here/target/hiveread-1.jar" ] || (cd "$here" && mvn -q -B package dependency:copy-dependencies -DoutputDirectory=target/lib)
opens="--add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED"
tz=${4:-UTC}
for f in "$1"/*.parquet "$1"/*.orc; do
  [ -f "$f" ] || continue
  java $opens -Duser.timezone="$tz" -cp "$here/target/hiveread-1.jar:$here/target/lib/*" HiveRead "$f" "$2" "$3" 2>/dev/null | grep -aE "^OK|^FAIL|cause" || echo "FAIL no output for $f"
done
