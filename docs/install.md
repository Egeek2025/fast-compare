# 安装

## 选哪个包

每个版本在 [GitHub Releases](https://github.com/Egeek2025/fast-compare/releases) 上有 6 个 `fastcmp` 包、一个 Spark jar 和校验文件 `SHA256SUMS`。

| 文件 | 适用系统 | 自带的 Arrow |
|---|---|---|
| `fastcmp-<版本>-el7-x86_64.tar.gz`、`fastcmp-<版本>-el7-aarch64.tar.gz` | CentOS/RHEL 7 及以后（glibc 2.17+） | 20.0.0 |
| `fastcmp-<版本>-el8-x86_64.tar.gz`、`fastcmp-<版本>-el8-aarch64.tar.gz` | RHEL/Rocky/Alma 8 及以后（glibc 2.28+） | 26.0.1 |
| `fastcmp-<版本>-el9-x86_64.tar.gz`、`fastcmp-<版本>-el9-aarch64.tar.gz` | RHEL/Rocky/Alma 9 及以后（glibc 2.34+） | 26.0.1 |
| `nkdiff-spark-<版本>.jar` | Spark 3.5，x86_64 和 aarch64 执行器 | 不需要 |

- 架构看 `uname -m`：`x86_64` 或 `aarch64`。
- 系统版本看 `cat /etc/redhat-release`，或者 `ldd --version` 里的 glibc 版本。
- el7 包在 el8、el9 上也能运行，只是 Arrow 版本老一些。有对应系统的包时用对应的包。
- 其他 Linux 发行版（Ubuntu、Debian 等）按 glibc 版本选：glibc 2.28 以上用 el8 包，2.34 以上用 el9 包，否则用 el7 包。

## 下载、校验、解压

以 0.1.0、el8、x86_64 为例：

```bash
V=0.1.0; P=el8-x86_64
curl -LO https://github.com/Egeek2025/fast-compare/releases/download/v$V/fastcmp-$V-$P.tar.gz
curl -LO https://github.com/Egeek2025/fast-compare/releases/download/v$V/SHA256SUMS
sha256sum -c SHA256SUMS --ignore-missing          # 应显示 fastcmp-0.1.0-el8-x86_64.tar.gz: OK

sudo tar -xzf fastcmp-$V-$P.tar.gz -C /opt
/opt/fastcmp-$V-$P/bin/fastcmp version            # fastcmp 0.1.0 (Arrow 26.0.1)
sudo ln -s /opt/fastcmp-$V-$P/bin/fastcmp /usr/local/bin/fastcmp   # 可选
```

机器不能上外网时，在能上网的机器下载后拷过去即可，包不需要再联网。

包的内容：

```
fastcmp-0.1.0-el8-x86_64/
  bin/fastcmp            # RPATH = $ORIGIN/../lib，找自带的库
  lib/                   # Arrow、Parquet 等库
  README.md  BUILD.md  example.yaml
  BUILDINFO              # 版本、编译器、构建系统、commit、需要的最低 glibc
```

- 包可以解压到任意目录，不用设 `LD_LIBRARY_PATH`，也不用在机器上装 Arrow。
- 符号链接到 `/usr/local/bin` 后照样能找到 `lib/`。
- 升级就是解压新版本、改链接；旧目录删掉即可，没有别的文件。

## 读写 S3 和 HDFS 需要什么

- **本地文件、S3**：不需要额外的东西。S3 的密钥从环境变量、`~/.aws/credentials` 或实例角色读取，见[读写 S3 和 HDFS](storage.md)。
- **HDFS**：机器上要有 JDK/JRE 和 Hadoop 客户端。设好 `JAVA_HOME`、`HADOOP_HOME`（或让 `hadoop` 命令在 PATH 里）和 `HADOOP_CONF_DIR`。fastcmp 运行时才加载 `libhdfs.so` 和 JVM，不用 HDFS 时不需要 Java。

## Spark jar

```bash
spark-submit --jars nkdiff-spark-0.1.0.jar ...
# 或在 spark-defaults.conf 里：spark.jars  /path/nkdiff-spark-0.1.0.jar
```

- jar 里同时带 x86_64 和 aarch64 的 JNI 库，每个执行器按自己的架构加载，混合集群也只发这一个 jar。
- JNI 库只依赖 glibc 2.17 以上，在 CentOS 7 上编译。
- 按 Spark 3.5 编译和测试。其他 Spark 大版本需要自己按[构建指南](build.md#spark-jni-库和-jar)重新编译。
- 用法见 [Spark 接口](spark.md)。

## 从源码构建

需要 C++20 编译器、CMake 和 Arrow 等依赖。最快的办法：

```bash
scripts/deps.sh --prefix ~/fc-deps      # Arrow 取自 pyarrow wheel，其余从固定版本编译
scripts/build.sh --deps ~/fc-deps       # 编译、单元测试、冒烟测试
scripts/el-build.sh el8                 # 或者：在容器里构建并打出 el8 发布包
```

详见[构建指南](build.md)。
