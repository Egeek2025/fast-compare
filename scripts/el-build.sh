#!/usr/bin/env bash
# Build, test and package fastcmp for el7, el8 or el9 inside a container, on the
# machine's own architecture (x86_64 or aarch64). The same script runs in GitHub Actions.
#
# Usage: scripts/el-build.sh el7|el8|el9 [--version X] [--out DIR] [--no-verify] [--spark]
#   --version    version string (default: the CMake project version)
#   --out        where the tarball goes (default: dist/)
#   --no-verify  skip running the package in a plain el image afterwards
#   --spark      also build the Spark JNI library into OUT/spark-native/linux-<arch>/
#                (needs JAVA_HOME on the host for jni.h; use el7 so it loads on every release)
# Environment: BUILD_IMAGE / VERIFY_IMAGE override the images below, DOCKER (default docker).
#
# platform  build image (compiler)                         Arrow (pyarrow wheel)       verify image
# el7       manylinux2014 = CentOS 7, devtoolset-10 GCC 10  20.0.0, manylinux2014      centos:7
# el8       manylinux_2_28 = AlmaLinux 8, gcc-toolset-14    26.0.1, manylinux_2_28      rockylinux:8
# el9       manylinux_2_34 = AlmaLinux 9, gcc-toolset-14    26.0.1, manylinux_2_28      rockylinux:9
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
platform="${1:-}"; shift || true
version="" out="$root/dist" verify=1 inside=0 spark=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) version="$2"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --no-verify) verify=0; shift ;;
    --spark) spark=1; shift ;;
    --inside) inside=1; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
arch="$(uname -m)"
case "$arch" in x86_64|aarch64) ;; arm64) arch=aarch64 ;; *) echo "unsupported architecture $arch" >&2; exit 2 ;; esac
case "$platform" in
  el7) image="quay.io/pypa/manylinux2014_$arch"; pyarrow=20.0.0; wheel=manylinux2014; glibc=2.17; vimage=centos:7 ;;
  el8) image="quay.io/pypa/manylinux_2_28_$arch"; pyarrow=26.0.1; wheel=manylinux_2_28; glibc=2.28; vimage=rockylinux:8 ;;
  el9) image="quay.io/pypa/manylinux_2_34_$arch"; pyarrow=26.0.1; wheel=manylinux_2_28; glibc=2.34; vimage=rockylinux:9 ;;
  *) echo "usage: $0 el7|el8|el9 [--version X] [--out DIR] [--no-verify]" >&2; exit 2 ;;
esac
[[ -n "$version" ]] || version="$(sed -n 's/^project(fast_compare VERSION \([0-9.]*\).*/\1/p' "$root/CMakeLists.txt")"

if [[ $inside == 1 ]]; then
  # Running in the build container; the repository is mounted at /src, output at /out.
  export PYTHON="${PYTHON:-/opt/python/cp312-cp312/bin/python3}"
  work="/src/.el-build/$platform-$arch"
  /src/scripts/deps.sh --prefix "$work/deps" --pyarrow "$pyarrow" --platform "$wheel"
  /src/scripts/build.sh --deps "$work/deps" --build "$work/build" --version "$version" --bundle
  /src/scripts/package.sh --build "$work/build" --platform "$platform" --version "$version" \
    --out /out --max-glibc "$glibc"
  if [[ $spark == 1 ]]; then
    OUT="$work/spark" NATIVE_ONLY=1 JAVA_HOME=/jdk /src/spark/build.sh
    mkdir -p /out/spark-native && cp -r "$work/spark/native/." /out/spark-native/
  fi
  exit 0
fi

docker="${DOCKER:-docker}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
env_args=()
for v in HTTPS_PROXY https_proxy HTTP_PROXY http_proxy NO_PROXY no_proxy SSL_CERT_FILE GIT_SSL_CAINFO JOBS; do
  [[ -n "${!v:-}" ]] && env_args+=(-e "$v")
done
extra=()
# A CA bundle given by path on the host is mounted at the same path.
[[ -n "${SSL_CERT_FILE:-}" && -f "$SSL_CERT_FILE" ]] && extra+=(-v "$SSL_CERT_FILE:$SSL_CERT_FILE:ro")
# The commit for BUILDINFO (a git worktree's metadata is not inside the mounted directory).
commit="$(git -C "$root" rev-parse HEAD 2>/dev/null || echo unknown)"
env_args+=(-e "FASTCMP_COMMIT=$commit")
inside_args=()
if [[ $spark == 1 ]]; then
  [[ -f "${JAVA_HOME:-}/include/jni.h" ]] || { echo "--spark needs JAVA_HOME with include/jni.h" >&2; exit 2; }
  extra+=(-v "$JAVA_HOME:/jdk:ro"); inside_args+=(--spark)
fi
echo ">> building $platform-$arch in ${BUILD_IMAGE:-$image}"
"$docker" run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp \
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*' \
  ${env_args[@]+"${env_args[@]}"} ${extra[@]+"${extra[@]}"} -v "$root:/src" -v "$out:/out" --entrypoint bash \
  "${BUILD_IMAGE:-$image}" /src/scripts/el-build.sh "$platform" --version "$version" --inside ${inside_args[@]+"${inside_args[@]}"}

pkg="fastcmp-$version-$platform-$arch.tar.gz"
if [[ $verify == 1 ]]; then
  # The package alone, in a plain image of the target release with no network.
  echo ">> checking $pkg in ${VERIFY_IMAGE:-$vimage}"
  "$docker" run --rm --network none -v "$out:/dist:ro" -v "$root/scripts/smoke.sh:/smoke.sh:ro" \
    "${VERIFY_IMAGE:-$vimage}" bash -c "set -e; cat /etc/redhat-release; mkdir /opt/fc; cd /dist; \
      sha256sum -c $pkg.sha256; tar -C /opt/fc -xzf $pkg; /smoke.sh /opt/fc/${pkg%.tar.gz}/bin/fastcmp"
fi
