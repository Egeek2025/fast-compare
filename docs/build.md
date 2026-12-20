# 构建指南

这份文档说明 fast-compare 怎样构建、测试、打包和发布：`fastcmp` 命令行、核心库 `nkdiff`、Spark 用的 JNI 库和 jar。

## 目录

1. [发布包](#发布包)
2. [在容器里构建发布包（推荐）](#在容器里构建发布包推荐)
3. [在本机直接构建](#在本机直接构建)
4. [脚本说明](#脚本说明)
5. [ARM64](#arm64)
6. [可移植性](#可移植性)
7. [Spark JNI 库和 jar](#spark-jni-库和-jar)
8. [测试](#测试)
9. [CI 和发布流程](#ci-和发布流程)
10. [常见问题](#常见问题)

## 发布包

每个版本在 GitHub Release 上有 6 个 `fastcmp` 包、一个 Spark jar 和 `SHA256SUMS`：

| 文件 | 适用系统 | 构建环境 | Arrow |
|---|---|---|---|
| `fastcmp-<版本>-el7-x86_64.tar.gz`、`-el7-aarch64` | CentOS/RHEL 7 及以后（glibc ≥ 2.17） | CentOS 7，GCC 10（devtoolset-10） | 20.0.0 |
| `fastcmp-<版本>-el8-x86_64.tar.gz`、`-el8-aarch64` | RHEL/Rocky/Alma 8 及以后（glibc ≥ 2.28） | AlmaLinux 8，GCC 14（gcc-toolset-14） | 26.0.1 |
| `fastcmp-<版本>-el9-x86_64.tar.gz`、`-el9-aarch64` | RHEL/Rocky/Alma 9 及以后（glibc ≥ 2.34） | AlmaLinux 9，GCC 14（gcc-toolset-14） | 26.0.1 |
| `nkdiff-spark-<版本>.jar` | Spark 3.5，x86_64 和 aarch64 执行器 | JNI 库在 CentOS 7 上构建 | 不需要 |

包是自包含的，不需要在机器上装 Arrow 或其他库：

```
fastcmp-0.2.0-el8-x86_64/
  bin/fastcmp            # RPATH = $ORIGIN/../lib
  lib/libarrow.so.2600   # 以及 libparquet、libarrow_compute、libarrow_s3（Arrow 21 以后才有后两个）
  README.md  BUILD.md  example.yaml
  BUILDINFO              # 版本、编译器、构建系统、commit、需要的最低 glibc
```

```
sha256sum -c SHA256SUMS --ignore-missing
tar -xzf fastcmp-0.2.0-el8-x86_64.tar.gz -C /opt
/opt/fastcmp-0.2.0-el8-x86_64/bin/fastcmp version      # fastcmp 0.2.0 (Arrow 26.0.1)
ln -s /opt/fastcmp-0.2.0-el8-x86_64/bin/fastcmp /usr/local/bin/fastcmp   # 可选；链接也能找到 lib/
```

- 包可以解压到任意目录，`bin/fastcmp` 通过 `$ORIGIN/../lib` 找到自带的库，不用设 `LD_LIBRARY_PATH`。
- el7 包在 el8、el9 上也能运行（发布前在 CentOS 7、Rocky 8、Rocky 9 里都跑过），只是 Arrow 版本老一些；有 el8/el9 包时用对应的包。
- 读写 S3 不需要额外的东西。读写 HDFS 需要机器上有 JDK/JRE 和 Hadoop 客户端（设 `HADOOP_HOME`、`JAVA_HOME`），Arrow 运行时加载 `libhdfs.so`，见 README 的“读写 S3 和 HDFS”。

## 在容器里构建发布包（推荐）

只需要 Docker（或兼容的 `DOCKER=podman`），在哪种机器上跑就出哪种架构的包：

```
scripts/el-build.sh el7          # 或 el8、el9；输出 dist/fastcmp-<版本>-el7-<架构>.tar.gz 和 .sha256
scripts/el-build.sh el9 --version 0.2.0 --out /tmp/dist
JAVA_HOME=/usr/lib/jvm/java-17 scripts/el-build.sh el7 --spark   # 顺带编 Spark JNI 库
```

它做的事和 CI 完全相同：

1. 在构建镜像里（el7：`quay.io/pypa/manylinux2014_<架构>`，el8：`manylinux_2_28`，el9：`manylinux_2_34`）运行 `scripts/deps.sh` → `scripts/build.sh --bundle`（编译、单元测试、冒烟测试）→ `scripts/package.sh`（打包、检查依赖库都能找到、检查需要的 glibc 不超过目标系统）。
2. 在不联网的纯净目标镜像里（`centos:7`、`rockylinux:8`、`rockylinux:9`）校验 sha256、解压，用 `scripts/smoke.sh` 跑一遍 `diff` 和 `delta`。

中间文件在 `.el-build/<平台>-<架构>/`（依赖装在其中的 `deps/`，再次构建时复用），已在 `.gitignore` 里。

需要代理时设 `HTTPS_PROXY`；自签 CA 用 `SSL_CERT_FILE`、`GIT_SSL_CAINFO` 指向 CA 文件，脚本会把它们带进容器。`BUILD_IMAGE`、`VERIFY_IMAGE` 可以换成自己的镜像（比如内网镜像仓库里的同名镜像）。

为什么用 manylinux 镜像而不是 `centos:7` 加 devtoolset：CentOS 7 已停止维护，软件源只剩 vault，aarch64 上的 SCL 编译器也不全；manylinux 镜像是 Python 社区持续维护的 CentOS 7 / AlmaLinux 8 / AlmaLinux 9 环境，x86_64 和 aarch64 都有，编译器已装好，glibc 和对应发行版相同，正是为“在老系统上能跑的二进制”准备的。

## 在本机直接构建

### 需要什么

- C++20 编译器：GCC 10+ 或 Clang 14+。
- CMake ≥ 3.16（`scripts/build.sh` 用到的都在 3.16 里）。
- 只编核心库 `nkdiff`：不需要别的。
- 编 `fastcmp`：Arrow C++（含 Parquet、ORC、compute；要读写 S3、HDFS 时还要 `ARROW_S3`、`ARROW_HDFS`）、yaml-cpp、CLI11、nlohmann-json。
- `scripts/deps.sh` 另外需要 git、python3（3.6 即可）和 `nm`（binutils）。

最省事的是用 `scripts/deps.sh` 把这些装进一个目录：Arrow 取自 pyarrow 的 wheel（PyPI 上的官方构建，自带所有依赖，已经按老 glibc 编好），其余三个从固定的 git 标签编译（会核对 commit）。

### el7（CentOS/RHEL 7）

```
# CentOS 7 已停止维护：先把 /etc/yum.repos.d 指到 vault.centos.org（或公司内部镜像）
yum install -y centos-release-scl
yum install -y devtoolset-10-gcc-c++ git python3 make
python3 -m pip install --user --upgrade pip && python3 -m pip install --user cmake   # 系统的 cmake 是 2.8
export PATH=~/.local/bin:$PATH
source /opt/rh/devtoolset-10/enable          # GCC 10；有 devtoolset-11 也可以
scripts/deps.sh --prefix ~/fc-deps --pyarrow 20.0.0 --platform manylinux2014
scripts/build.sh --deps ~/fc-deps
```

- pyarrow 20.0.0 是最后一个提供 manylinux2014（glibc 2.17）wheel 的版本，所以 el7 上的 Arrow 是 20。代码同时支持 Arrow 20 和 21 以后的版本（Arrow 21 把 compute 拆成单独的 `libarrow_compute`，CMake 和代码都已按版本处理）。
- 也可以用 EPEL 的 `cmake3`（3.17），它的命令名是 `cmake3`，脚本调用的是 `cmake`，要建一个名为 `cmake` 的链接。

### el8（RHEL/Rocky/Alma 8）

```
dnf install -y gcc-toolset-13-gcc-c++ cmake git python3 make
source /opt/rh/gcc-toolset-13/enable         # 系统自带的 GCC 8 太老
scripts/deps.sh --prefix ~/fc-deps           # 默认 pyarrow 26.0.1、manylinux_2_28
scripts/build.sh --deps ~/fc-deps
```

### el9（RHEL/Rocky/Alma 9）

```
dnf install -y gcc-c++ cmake git python3 make    # 系统 GCC 11 就够；要新的用 gcc-toolset-14
scripts/deps.sh --prefix ~/fc-deps
scripts/build.sh --deps ~/fc-deps
```

### Ubuntu / Debian

```
sudo apt install -y build-essential cmake git python3
scripts/deps.sh --prefix ~/fc-deps
scripts/build.sh --deps ~/fc-deps
```

### 用系统里装好的 Arrow

装了 Apache 官方的 Arrow 包（[apache.org/install](https://arrow.apache.org/install/) 提供 Debian/Ubuntu 和 AlmaLinux/RHEL 8、9 的源：`arrow-devel`、`parquet-devel`，Ubuntu 上 `libarrow-dev`、`libparquet-dev`）以及 yaml-cpp、CLI11、nlohmann-json 的开发包时，不用 `deps.sh`：

```
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j && (cd build && ctest --output-on-failure)
```

依赖装在非标准位置时加 `-DCMAKE_PREFIX_PATH=<目录>`。也可以直接指向任意一个 Arrow 的头文件和库目录（比如自己装的 pyarrow）：`-DARROW_INCLUDE_DIR=<pyarrow>/include -DARROW_LIB_DIR=<pyarrow>`，这时要保证 `_GLIBCXX_USE_CXX11_ABI` 和那份 Arrow 一致（见[常见问题](#常见问题)）。

### 只编核心库

```
scripts/build.sh --core-only                 # = cmake -DFASTCMP_BUILD_APP=OFF，不需要 Arrow
./build/nkdiff_bench 10000000 4 100 --baseline
```

## 脚本说明

| 脚本 | 作用 |
|---|---|
| `scripts/deps.sh --prefix DIR [--pyarrow V] [--platform P]` | 下载 pyarrow wheel（按 PyPI 给的 sha256 校验）取出 Arrow 头文件和库；编译 yaml-cpp（静态）、安装 CLI11、nlohmann-json；判断 Arrow 用的 libstdc++ ABI；写 `DIR/deps.env`。重复运行会跳过已完成的部分。 |
| `scripts/build.sh [--deps DIR] [--build DIR] [--version X] [--core-only] [--native] [--sanitize] [--bundle] [--no-tests]` | CMake 配置和编译，跑 `ctest`（`nkdiff_tests`、`nkdiff_keyed_tests`）和冒烟测试。`CMAKE_ARGS` 可传额外参数，`JOBS` 控制并行数。 |
| `scripts/package.sh --build DIR --platform el7 --version X [--out DIR] [--max-glibc 2.17]` | `cmake --install` 到临时目录，带上 Arrow 库、README、本文和样例配置，检查 `ldd` 没有缺失的库、需要的 glibc 不超过 `--max-glibc`，生成 `.tar.gz` 和 `.sha256`。需要用 `build.sh --bundle` 配置过的构建目录。 |
| `scripts/smoke.sh BIN` | 只用 `fastcmp` 本身（不需要 Python）跑 CSV → Parquet 的 `diff`（含两边相同时退出码 0）和按主键的 `delta`，核对行数。 |
| `scripts/el-build.sh el7\|el8\|el9 [--version X] [--out DIR] [--spark] [--no-verify]` | 在容器里完成以上全部，再在纯净目标镜像里验证。CI 就是调用它。 |

CMake 选项：

| 选项 | 默认 | 含义 |
|---|---|---|
| `FASTCMP_BUILD_APP` | ON | 编 `fastcmp`（需要 Arrow 等依赖） |
| `NKDIFF_NATIVE` | OFF | `-march=native`；只用于在本机运行的构建 |
| `NKDIFF_SANITIZE` | OFF | ASan + UBSan |
| `FASTCMP_BUNDLE_ARROW` | OFF | `install` 时把 `ARROW_LIB_DIR` 里的 Arrow 库装到 `lib/`，RPATH 设为 `$ORIGIN/../lib` |
| `FASTCMP_VERSION` | 项目版本 | `fastcmp version` 和 `summary.json` 里的版本号 |
| `ARROW_INCLUDE_DIR`、`ARROW_LIB_DIR` | 空 | 指定 Arrow 目录；不设时用 `find_package(Arrow)` |

## ARM64

**在 ARM 机器上原生构建**：和 x86-64 完全一样，`scripts/el-build.sh el8` 在 aarch64 机器上就出 `el8-aarch64` 包，`scripts/deps.sh` 会自动取 aarch64 的 pyarrow wheel。CI 用的就是 GitHub 的 ARM 运行器。

**在 x86-64 上交叉编译**（开发时用，发布包不走这条路）：

```
sudo apt install g++-14-aarch64-linux-gnu qemu-user
cmake -S . -B build-arm64 -DCMAKE_TOOLCHAIN_FILE=cmake/aarch64-linux-gnu.cmake \
  -DCMAKE_FIND_ROOT_PATH=<ARM64 版 yaml-cpp、CLI11、nlohmann-json 的安装目录> \
  -DARROW_INCLUDE_DIR=<ARM64 pyarrow>/include -DARROW_LIB_DIR=<ARM64 pyarrow>
cmake --build build-arm64 && ctest --test-dir build-arm64      # ctest 自动经 qemu 运行
```

## 可移植性

- 默认不按本机 CPU 编译（`NKDIFF_NATIVE=OFF`）。x86-64 上哈希循环有 AVX-512、AVX2 和基础三份，启动时按 CPU 选一份，所以通用构建不比 `-march=native` 慢（数字见 `results/portable_build.txt`）。GCC 11+ 和 Clang 按 `x86-64-v4/v3` 指令集级别分派；GCC 10（el7）没有这两个名字，按 `avx512f`/`avx2` 特性分派。结果逐位相同，单元测试 `golden_hashes_are_stable_across_platforms` 在每个包的构建里都会核对。
- ARM64 的基础指令集里已有 NEON，只有一份代码。
- devtoolset / gcc-toolset 编出的程序只依赖系统自带的 libstdc++ 里的老符号，新符号静态链进程序，所以 el7 的包不需要在目标机器上装新 GCC。
- `scripts/package.sh` 会打印并记录包需要的最低 glibc，超过目标系统时直接失败。

## Spark JNI 库和 jar

```
SPARK_JARS=$SPARK_HOME/jars spark/build.sh        # 本机架构：build/nkdiff-spark.jar 和 libnkdiff_spark.so
```

一个 jar 同时带 x86_64 和 aarch64 的库（发布的 jar 就是这样做的）：

```
# 在每种架构的机器上（或 scripts/el-build.sh el7 --spark，它在 CentOS 7 镜像里编，glibc 2.17）：
NATIVE_ONLY=1 JAVA_HOME=/usr/lib/jvm/java-17 OUT=out spark/build.sh
#   -> out/native/linux-<架构>/libnkdiff_spark.so ；把两台机器的 native/ 目录合到一起，然后：
SPARK_JARS=$SPARK_HOME/jars NATIVE_DIR=out/native OUT=out spark/build.sh   # 不编译，只打包
```

JNI 库只依赖 glibc（libstdc++ 静态链接）。用法和部署见 [spark/README.md](../spark/README.md)。

## 测试

| 测试 | 命令 | 需要 |
|---|---|---|
| 核心库单元测试 | `(cd build && ctest --output-on-failure)` | 无 |
| 冒烟测试 | `scripts/smoke.sh build/fastcmp` | 无 |
| 端到端（diff） | `python tests/e2e.py --bin build/fastcmp` | `pip install duckdb pyarrow` |
| 端到端（delta、analyze） | `python tests/e2e_delta.py --bin build/fastcmp` | 再加 `pyyaml` |
| S3 / HDFS | `python tests/e2e_remote.py --bin build/fastcmp` | S3 兼容服务、HDFS，见 README |
| Spark | `python spark/tests/test_spark.py JAR`、`test_spark_delta.py JAR` | `pip install pyspark==3.5.2`、JDK 17 |

`--bin` 可以直接指向解压后的发布包里的 `bin/fastcmp`，CI 就是这样测发布包本身的。

## CI 和发布流程

`.github/workflows/ci.yml`：推送到 main、每个 PR、手动触发时运行。

- `core`：核心库在 ASan + UBSan 下编译和测试。
- `el7/el8/el9 × x86_64/aarch64` 六个任务：各自运行 `scripts/el-build.sh`（构建、单元测试、冒烟测试、打包、在纯净 `centos:7` / `rockylinux:8` / `rockylinux:9` 里验证），再在运行器上用发布包跑 `tests/e2e.py` 和 `tests/e2e_delta.py`。包作为 artifact 保留，版本号是 `<项目版本>-<commit>`。x86_64 用 `ubuntu-24.04`，aarch64 用 GitHub 的原生 ARM 运行器 `ubuntu-24.04-arm`（公开仓库免费），不用 QEMU：QEMU 模拟慢几倍到十几倍，e2e 测试也要在模拟里跑，而原生运行器上测出来的就是真实的 ARM 机器。
- `spark`：取两个 el7 任务编出的 JNI 库，打成一个 jar，在 Spark 3.5.2 上跑两套 Spark 测试。

`.github/workflows/release.yml`：推送 `v*` 标签时运行，先跑一遍完整的 ci.yml（版本号取标签去掉 `v`），全部通过后把 6 个包、jar 和合并的 `SHA256SUMS` 发布为该标签的 GitHub Release。

发一个版本：

```
# 1. 改 CMakeLists.txt 里的 project(fast_compare VERSION x.y.z)（main 上 CI 包的版本号来自这里）
# 2. 合并到 main 后打标签并推送
git tag -a v0.2.0 -m "fastcmp 0.2.0"
git push origin v0.2.0
```

依赖版本都固定在脚本里：Arrow 在 `scripts/el-build.sh` 的平台表里（el7 只能用 20.0.0），yaml-cpp、CLI11、nlohmann-json 在 `scripts/deps.sh` 的 `deps` 列表里（标签加 commit）。升级时改这两处，CI 的依赖缓存会自动失效。

## 常见问题

**链接时报大量 `undefined reference to arrow::Status::ToString[abi:cxx11]()` 或不带 `abi:cxx11` 的同名符号。** 编译器用的 libstdc++ ABI 和 Arrow 库不一致。manylinux2014（el7）的 pyarrow 用老 ABI（`_GLIBCXX_USE_CXX11_ABI=0`），manylinux_2_28 的用新 ABI。`scripts/deps.sh` 会自动判断并写进 `deps.env`，`scripts/build.sh` 会照着设；自己调 cmake 时要加同样的 `-DCMAKE_CXX_FLAGS=-D_GLIBCXX_USE_CXX11_ABI=0|1`，yaml-cpp 也要用同一个 ABI 编。

**运行时报 `version GLIBC_2.28 not found`。** 用了比目标系统新的包，比如在 el7 上运行 el8 包。换成对应的包；el7 包在所有 el 版本上都能运行。

**`error while loading shared libraries: libarrow.so...`。** 构建目录里的 `fastcmp` 的 RPATH 指向构建时的 Arrow 目录，换了机器或删了依赖目录就找不到；发给别人用的请用 `scripts/package.sh` 打的包。

**el7 上 `yum` 找不到包。** CentOS 7 的官方源已下线，`/etc/yum.repos.d/*.repo` 要改成 `baseurl=https://vault.centos.org/7.9.2009/...` 或公司镜像；用 `scripts/el-build.sh el7` 则不需要 yum。
