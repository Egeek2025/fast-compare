#!/usr/bin/env bash
# Fetch and build the third-party pieces fastcmp needs into one prefix:
#   - Arrow C++ (with Parquet, ORC, compute, S3, HDFS) taken from a pyarrow wheel,
#     which is self-contained and already built for old glibc;
#   - yaml-cpp (static), CLI11 and nlohmann-json (header-only), built from pinned git tags.
#
# Usage: scripts/deps.sh --prefix DIR [--pyarrow VERSION] [--platform TAG]
#   --pyarrow   pyarrow (= Arrow C++) version, default 26.0.1
#   --platform  wheel platform without the arch: manylinux_2_28 (default, glibc >= 2.28,
#               el8/el9) or manylinux2014 (glibc >= 2.17, el7; last offered by pyarrow 20.0.0)
# Needs: git, python3 (3.6+), cmake >= 3.16 (4.x works too), a C++20 compiler (CXX), nm.
# Writes DIR/deps.env, which scripts/build.sh reads.
set -euo pipefail

prefix=""
pyarrow_version="26.0.1"
platform="manylinux_2_28"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --prefix) prefix="$2"; shift 2 ;;
    --pyarrow) pyarrow_version="$2"; shift 2 ;;
    --platform) platform="$2"; shift 2 ;;
    -h|--help) sed -n '2,13p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$prefix" ]] || { echo "--prefix is required" >&2; exit 2; }
mkdir -p "$prefix"
prefix="$(cd "$prefix" && pwd)"
arch="$(uname -m)"
case "$arch" in x86_64|aarch64) ;; *) echo "unsupported architecture: $arch" >&2; exit 2 ;; esac
python="${PYTHON:-python3}"
jobs="${JOBS:-$(nproc)}"
src="$prefix/src"
mkdir -p "$src"

# name  git URL  tag  commit (checked after the clone)
deps=(
  "yaml-cpp https://github.com/jbeder/yaml-cpp.git 0.8.0 f7320141120f720aecc4c32be25586e7da9eb978"
  "CLI11 https://github.com/CLIUtils/CLI11.git v2.5.0 4160d259d961cd393fd8d67590a8c7d210207348"
  "nlohmann_json https://github.com/nlohmann/json.git v3.12.0 55f93686c01528224f448c19128836e7df245f72"
)

# 1. Arrow C++ from the pyarrow wheel. The wheel's checksum comes from PyPI's JSON API.
arrow_root="$prefix/pyarrow-$pyarrow_version-$platform-$arch"
if [[ ! -f "$arrow_root/pyarrow/include/arrow/api.h" ]]; then
  echo ">> pyarrow $pyarrow_version ($platform, $arch)"
  rm -rf "$arrow_root"
  "$python" - "$pyarrow_version" "$platform" "$arch" "$arrow_root" <<'PY'
import hashlib, json, os, sys, urllib.request, zipfile
version, platform, arch, dest = sys.argv[1:]
with urllib.request.urlopen("https://pypi.org/pypi/pyarrow/%s/json" % version) as r:
    info = json.load(r)
tag = "%s_%s" % (platform, arch)
# Any CPython build carries the same C++ libraries; take the newest matching one.
cands = sorted((f for f in info["urls"]
                if f["filename"].endswith(".whl") and tag in f["filename"]
                and "-cp3" in f["filename"] and not f["filename"].split("-")[3].endswith("t")),
               key=lambda f: int(f["filename"].split("-")[2][3:]))
if not cands:
    sys.exit("no pyarrow %s wheel for %s" % (version, tag))
f = cands[-1]
os.makedirs(dest)
path = os.path.join(dest, f["filename"])
print("   " + f["filename"])
h = hashlib.sha256()
with urllib.request.urlopen(f["url"]) as r, open(path, "wb") as out:
    for chunk in iter(lambda: r.read(1 << 20), b""):
        h.update(chunk); out.write(chunk)
if h.hexdigest() != f["digests"]["sha256"]:
    sys.exit("sha256 mismatch for " + f["filename"])
with zipfile.ZipFile(path) as z:
    z.extractall(dest, [n for n in z.namelist() if n.startswith("pyarrow/include/")
                        or (n.startswith("pyarrow/lib") and ".so" in n)])
os.remove(path)
PY
fi
arrow_lib="$arrow_root/pyarrow"
arrow_inc="$arrow_root/pyarrow/include"
# Unversioned names some tools expect (the wheel ships only libarrow.so.NNNN).
for f in "$arrow_lib"/lib*.so.[0-9]*; do
  base="${f%%.so.*}.so"; [[ -e "$base" ]] || ln -s "$(basename "$f")" "$base"
done
# Wheels for manylinux2014 use the pre-C++11 std::string ABI, newer ones the C++11 ABI;
# everything linked with Arrow must match it.
# (grep -c reads to the end: with grep -q, nm can die of SIGPIPE and pipefail hides the match.)
if [[ "$(nm -D --defined-only "$arrow_lib"/libarrow.so.[0-9]* | grep -c '__cxx11' || true)" != 0 ]]; then abi=1; else abi=0; fi
echo ">> Arrow libraries use _GLIBCXX_USE_CXX11_ABI=$abi"
cxxflags="-D_GLIBCXX_USE_CXX11_ABI=$abi"

# 2. yaml-cpp, CLI11, nlohmann-json.
for d in "${deps[@]}"; do
  read -r name url tag commit <<<"$d"
  if [[ -f "$prefix/.done-$name-$tag-abi$abi" ]]; then continue; fi
  echo ">> $name $tag"
  rm -rf "$src/$name"
  git -c advice.detachedHead=false clone -q --depth 1 --branch "$tag" "$url" "$src/$name"
  got="$(git -C "$src/$name" rev-parse HEAD)"
  [[ "$got" == "$commit" ]] || { echo "$name $tag is $got, expected $commit" >&2; exit 1; }
  case "$name" in
    yaml-cpp) opts=(-DYAML_CPP_BUILD_TESTS=OFF -DYAML_CPP_BUILD_TOOLS=OFF -DYAML_CPP_BUILD_CONTRIB=OFF
                    -DYAML_BUILD_SHARED_LIBS=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON)
              # yaml-cpp 0.8.0 misses <cstdint> for GCC 13+.
              extra="-include cstdint" ;;
    CLI11) opts=(-DCLI11_BUILD_TESTS=OFF -DCLI11_BUILD_EXAMPLES=OFF -DCLI11_BUILD_DOCS=OFF -DCLI11_PRECOMPILED=OFF); extra="" ;;
    nlohmann_json) opts=(-DJSON_BuildTests=OFF -DJSON_Install=ON); extra="" ;;
  esac
  cmake -S "$src/$name" -B "$src/$name/build" -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
    -DCMAKE_CXX_FLAGS="$cxxflags $extra" "${opts[@]}" > "$src/$name.configure.log"
  cmake --build "$src/$name/build" -j "$jobs" > "$src/$name.build.log"
  cmake --install "$src/$name/build" > /dev/null
  touch "$prefix/.done-$name-$tag-abi$abi"
done

cat > "$prefix/deps.env" <<ENV
ARROW_INCLUDE_DIR=$arrow_inc
ARROW_LIB_DIR=$arrow_lib
ARROW_VERSION=$pyarrow_version
CXX11_ABI=$abi
DEPS_PREFIX=$prefix
ENV
echo ">> wrote $prefix/deps.env"
