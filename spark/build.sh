#!/usr/bin/env bash
# Builds libnkdiff_spark.so (nkdiff core + JNI bridge) and nkdiff-spark.jar.
# Usage: SPARK_JARS=/path/to/spark/jars [JAVA_HOME=...] [OUT=build-spark] ./build.sh
# The .so is also packed into the jar under native/linux-<arch>/, so the jar alone is
# enough on executors of the same architecture. Build once per architecture
# (x86_64, aarch64) and merge the native/ folders to ship one jar for both.
#
# Two modes for building the architectures on different machines (the release does this):
#   NATIVE_ONLY=1 ./build.sh     only the .so (needs JAVA_HOME for jni.h, not SPARK_JARS),
#                                written to $OUT/native/linux-<arch>/libnkdiff_spark.so
#   NATIVE_DIR=dir ./build.sh    no compiler: pack every dir/linux-*/libnkdiff_spark.so
#                                into the jar instead of building one
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/.." && pwd)"
out="${OUT:-$here/build}"
JAVA_HOME="${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")}"
case "$(uname -m)" in aarch64|arm64) arch=linux-aarch64 ;; *) arch=linux-x86_64 ;; esac
build_native() {
  mkdir -p "$1"
  "${CC:-gcc}" -O3 -fPIC -c "$root/third_party/lz4/lz4.c" -o "$out/lz4.o"
  "${CXX:-g++}" -std=c++17 -O3 -fPIC -shared -DNDEBUG \
    -I"$root/include" -I"$root/third_party/lz4" -I"$JAVA_HOME/include" -I"$JAVA_HOME/include/linux" \
    "$root"/src/*.cpp "$here/jni/nkdiff_jni.cpp" "$out/lz4.o" \
    -static-libstdc++ -static-libgcc -Wl,--no-undefined -pthread \
    -o "$1/libnkdiff_spark.so"
}
mkdir -p "$out"
out="$(cd "$out" && pwd)"  # the jar step runs from inside $out/classes
if [[ "${NATIVE_ONLY:-0}" == 1 ]]; then
  build_native "$out/native/$arch"
  echo "built $out/native/$arch/libnkdiff_spark.so"
  exit 0
fi
: "${SPARK_JARS:?set SPARK_JARS to the jars directory of the Spark you build against}"
rm -rf "$out/classes"
if [[ -n "${NATIVE_DIR:-}" ]]; then
  found=0
  for so in "$NATIVE_DIR"/linux-*/libnkdiff_spark.so; do
    [[ -f "$so" ]] || continue
    d="$out/classes/native/$(basename "$(dirname "$so")")"
    mkdir -p "$d" && cp "$so" "$d/" && found=1
  done
  [[ $found == 1 ]] || { echo "no linux-*/libnkdiff_spark.so under $NATIVE_DIR" >&2; exit 1; }
  arch="$(cd "$out/classes/native" && echo linux-* | tr ' ' ',')"
else
  build_native "$out"
  mkdir -p "$out/classes/native/$arch"
  cp "$out/libnkdiff_spark.so" "$out/classes/native/$arch/"
fi
"$JAVA_HOME/bin/javac" --release 17 -proc:none -cp "$SPARK_JARS/*" -d "$out/classes" \
  $(find "$here/java/src" -name '*.java')
(cd "$out/classes" && "$JAVA_HOME/bin/jar" cf "$out/nkdiff-spark.jar" .)
echo "built $out/nkdiff-spark.jar ($arch)"
