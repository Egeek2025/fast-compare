#!/usr/bin/env bash
# Pack a build made with `scripts/build.sh --deps DIR --bundle` into a self-contained
# tarball: bin/fastcmp, the Arrow libraries it loads in lib/ (found through
# RPATH=$ORIGIN/../lib), README, build guide and example job file.
#
# Usage: scripts/package.sh --build DIR --platform el7|el8|el9 --version X [--out DIR] [--max-glibc 2.17]
#   --max-glibc   fail if fastcmp or a bundled library needs a newer glibc symbol version
# Produces OUT/fastcmp-X-<platform>-<arch>.tar.gz and a .sha256 file next to it.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
build="" platform="" version="" out="dist" max_glibc=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --build) build="$2"; shift 2 ;;
    --platform) platform="$2"; shift 2 ;;
    --version) version="$2"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --max-glibc) max_glibc="$2"; shift 2 ;;
    -h|--help) sed -n '2,9p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$build" && -n "$platform" && -n "$version" ]] || { echo "--build, --platform and --version are required" >&2; exit 2; }
arch="$(uname -m)"
name="fastcmp-$version-$platform-$arch"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
dest="$stage/$name"

cmake --install "$build" --prefix "$dest" > /dev/null
[[ -x "$dest/bin/fastcmp" ]] || { echo "no bin/fastcmp after install" >&2; exit 1; }
ls "$dest"/lib/libarrow.so.* > /dev/null 2>&1 || {
  echo "no Arrow libraries in the package: configure with scripts/build.sh --bundle" >&2; exit 1; }
cp "$root/README.md" "$dest/README.md"
[[ -f "$root/docs/build.md" ]] && cp "$root/docs/build.md" "$dest/BUILD.md"
cp "$root/app/example.yaml" "$dest/example.yaml"
arrow_version="$("$dest/bin/fastcmp" version | sed -n 's/.*(Arrow \(.*\)).*/\1/p')"
cat > "$dest/BUILDINFO" <<INFO
fastcmp $version
platform: $platform ($arch)
arrow: $arrow_version (bundled in lib/)
compiler: $("${CXX:-c++}" --version | head -1)
built on: $( (cat /etc/redhat-release 2>/dev/null || grep PRETTY_NAME /etc/os-release) | head -1), glibc $(ldd --version | head -1 | awk '{print $NF}')
commit: ${FASTCMP_COMMIT:-$(git -C "$root" rev-parse HEAD 2>/dev/null || echo unknown)}
INFO

# The binary must resolve every library from the package or the base system.
missing="$(env -u LD_LIBRARY_PATH ldd "$dest/bin/fastcmp" | grep 'not found' || true)"
[[ -z "$missing" ]] || { echo "unresolved libraries:"; echo "$missing"; exit 1; } >&2
readelf -d "$dest/bin/fastcmp" | grep -E 'RPATH|RUNPATH'
# Highest glibc symbol version needed by anything in the package.
need="$(for f in "$dest/bin/fastcmp" "$dest"/lib/*.so*; do objdump -T "$f"; done \
        | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -uV | tail -1)"
echo "needs glibc >= $need" | tee -a "$dest/BUILDINFO"
if [[ -n "$max_glibc" && "$(printf '%s\n%s\n' "$need" "$max_glibc" | sort -V | tail -1)" != "$max_glibc" ]]; then
  echo "package needs glibc $need, more than --max-glibc $max_glibc" >&2; exit 1
fi

tar -C "$stage" --owner=0 --group=0 -czf "$out/$name.tar.gz" "$name"
(cd "$out" && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
echo ">> $out/$name.tar.gz"
cat "$out/$name.tar.gz.sha256"
