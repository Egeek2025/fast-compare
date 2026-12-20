#!/usr/bin/env bash
# Configure, build and test fast-compare.
#
# Usage: scripts/build.sh [options]
#   --deps DIR       prefix made by scripts/deps.sh (reads DIR/deps.env); without it CMake
#                    looks for an installed Arrow, yaml-cpp, CLI11 and nlohmann-json
#   --build DIR      build directory (default: build)
#   --version X      version string for `fastcmp version` (default: the CMake project version)
#   --core-only      only the nkdiff library, its tests and bench (no Arrow needed)
#   --native         -march=native (not for binaries you copy to other machines)
#   --sanitize       ASan + UBSan
#   --no-tests       skip ctest and the fastcmp smoke test
#   --bundle         install the Arrow libraries next to fastcmp (for scripts/package.sh)
# Environment: CC, CXX, JOBS, CMAKE_ARGS (extra arguments for cmake).
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
deps="" build="build" version="" app=ON native=OFF sanitize=OFF tests=1 bundle=OFF
while [[ $# -gt 0 ]]; do
  case "$1" in
    --deps) deps="$2"; shift 2 ;;
    --build) build="$2"; shift 2 ;;
    --version) version="$2"; shift 2 ;;
    --core-only) app=OFF; shift ;;
    --native) native=ON; shift ;;
    --sanitize) sanitize=ON; shift ;;
    --no-tests) tests=0; shift ;;
    --bundle) bundle=ON; shift ;;
    -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
jobs="${JOBS:-$(nproc)}"
args=(-DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_LIBDIR=lib -DFASTCMP_BUILD_APP=$app
      -DNKDIFF_NATIVE=$native -DNKDIFF_SANITIZE=$sanitize -DFASTCMP_BUNDLE_ARROW=$bundle)
[[ -n "$version" ]] && args+=("-DFASTCMP_VERSION=$version")
if [[ -n "$deps" ]]; then
  # shellcheck disable=SC1091
  source "$deps/deps.env"
  args+=("-DARROW_INCLUDE_DIR=$ARROW_INCLUDE_DIR" "-DARROW_LIB_DIR=$ARROW_LIB_DIR"
         "-DCMAKE_PREFIX_PATH=$DEPS_PREFIX" "-DCMAKE_CXX_FLAGS=-D_GLIBCXX_USE_CXX11_ABI=$CXX11_ABI")
fi
# shellcheck disable=SC2206
args+=(${CMAKE_ARGS:-})

echo ">> $("${CXX:-c++}" --version | head -1)"
cmake -S "$root" -B "$build" "${args[@]}"
cmake --build "$build" -j "$jobs"
if [[ $tests == 1 ]]; then
  (cd "$build" && ctest --output-on-failure)
  if [[ $app == ON ]]; then
    "$build/fastcmp" version
    "$root/scripts/smoke.sh" "$build/fastcmp"
  fi
fi
