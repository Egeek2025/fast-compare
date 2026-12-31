# fast-compare 使用手册

fast-compare 比对两份大表数据，告诉你哪些行不一样。它不要求表有主键，允许完全重复的行，数据可以在本地、S3 或 HDFS 上，格式可以是 Parquet、ORC 或 CSV；结果写成 Parquet 或 ORC，列的类型和源表相同。

它包括：

- **`fastcmp` 命令行工具**：单机运行，读一遍数据就出结果。el7、el8、el9 的 x86_64 和 aarch64 都有现成的发布包。
- **`nkdiff-spark` jar**：同样的比对算法，经 JNI 在 Spark 上分布式运行。
- **核心库 `nkdiff`**：只需 C++17、不依赖第三方库，可以嵌入其他引擎。

## 能做什么

| 子命令 | 回答的问题 | 结果 |
|---|---|---|
| [`fastcmp diff`](cli.md#fastcmp-diff) | 两边的行是否完全一样，不一样的是哪些 | 每个差异行一行：哪一边多（`_side`）、多几份（`_count`） |
| [`fastcmp delta`](cli.md#fastcmp-delta) | 两天的快照之间新增、修改、删除了哪些行 | 变更行：`_op` 为 I / U / D，U 行列出改了哪些列，另附分析报告 |
| [`fastcmp analyze`](cli.md#fastcmp-analyze) | 一张表每天变化多大，改存“检查点 + 每日变更”能省多少 | 中文报告 `report.md` 和 `report.json`，可以一次评估多张表 |
| [`fastcmp schema`](cli.md#fastcmp-schema) | 两边的列是怎样配对、按什么类型比的 | 打印 JSON，不读数据 |

## 从哪里开始

1. [安装](install.md)：下载对应系统的发布包，解压即可运行。
2. [快速上手](quickstart.md)：几分钟跑通 `diff`、`delta`、`analyze`。
3. 用到具体参数时查[命令行参考](cli.md)和[作业文件（YAML）参考](config.md)。
4. 读结果时查[输出格式](output.md)。

## 手册目录

| 页面 | 内容 |
|---|---|
| [安装](install.md) | 发布包怎么选、校验、解压，运行 HDFS 需要什么，Spark jar 的部署 |
| [快速上手](quickstart.md) | 从两个小 CSV 开始，跑一遍三个子命令 |
| [命令行参考](cli.md) | 每个子命令的全部参数、默认值和退出码 |
| [作业文件（YAML）参考](config.md) | 作业文件的每个字段、多表 `tables:`、和命令行参数的优先级 |
| [比对规则](rules.md) | 列怎样配对，类型怎样统一，NULL、浮点、CSV 怎样处理 |
| [输出格式](output.md) | 输出目录里每个文件和每一列的含义，结果怎样提交 |
| [读写 S3 和 HDFS](storage.md) | 地址写法、认证、Kerberos、HA，落盘文件放在哪 |
| [Spark 接口](spark.md) | `NkDiff.diff`、`NkDelta.delta`、`NkDelta.analyze` 的参数和部署 |
| [按主键比对和分析报告](delta_and_report.md) | 删除怎样表示、怎样用变更重建某一天、报告各项的含义、速度 |
| [构建指南](build.md) | 从源码构建、打包、CI 和发布流程 |
| [存储接入的设计说明](storage_and_iceberg.md) | HDFS 为什么用 Arrow 的 JNI 客户端，Iceberg C++ 库的评估 |

源码在 [github.com/Egeek2025/fast-compare](https://github.com/Egeek2025/fast-compare)，发布包在 [Releases](https://github.com/Egeek2025/fast-compare/releases)。
