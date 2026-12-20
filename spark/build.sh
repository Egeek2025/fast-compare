#!/usr/bin/env bash
# Builds libnkdiff_spark.so (nkdiff core + JNI bridge) and nkdiff-spark.jar.
# Usage: SPARK_JARS=/path/to/spark/jars [JAVA_HOME=...] [OUT=build-spark] ./build.sh
# The .so is also packed into the jar under native/linux-<arch>/, so the jar alone is
# enough on executors of the same architecture. Build once per architecture
# (x86_64, aarch64) and merge the native/ folders to ship one jar for both.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/.." && pwd)"
out="${OUT:-$here/build}"
: "${SPARK_JARS:?set SPARK_JARS to the jars directory of the Spark you build against}"
JAVA_HOME="${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")}"
case "$(uname -m)" in aarch64|arm64) arch=linux-aarch64 ;; *) arch=linux-x86_64 ;; esac
mkdir -p "$out/classes/native/$arch"
"${CC:-gcc}" -O3 -fPIC -c "$root/third_party/lz4/lz4.c" -o "$out/lz4.o"
"${CXX:-g++}" -std=c++17 -O3 -fPIC -shared -DNDEBUG \
  -I"$root/include" -I"$root/third_party/lz4" -I"$JAVA_HOME/include" -I"$JAVA_HOME/include/linux" \
  "$root"/src/*.cpp "$here/jni/nkdiff_jni.cpp" "$out/lz4.o" \
  -static-libstdc++ -static-libgcc -Wl,--no-undefined -pthread \
  -o "$out/libnkdiff_spark.so"
cp "$out/libnkdiff_spark.so" "$out/classes/native/$arch/"
"$JAVA_HOME/bin/javac" --release 17 -proc:none -cp "$SPARK_JARS/*" -d "$out/classes" \
  $(find "$here/java/src" -name '*.java')
(cd "$out/classes" && "$JAVA_HOME/bin/jar" cf "$out/nkdiff-spark.jar" .)
echo "built $out/nkdiff-spark.jar and $out/libnkdiff_spark.so ($arch)"
