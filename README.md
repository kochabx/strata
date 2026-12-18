# Strata

[![Go Version](https://img.shields.io/badge/Go-1.27.0+-00ADD8?style=flat&logo=go)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Strata 用于检索在线日志、将文件归档到 S3 兼容存储，并通过 CLI 恢复归档。归档元数据存放在 PostgreSQL，查询可通过 CLI、HTTP 或 MCP 执行。

| 模式 | 用途 | 依赖 |
| --- | --- | --- |
| `online`（默认） | 读取本机或远程 Agent 的在线文件 | 本地来源或 Agent |
| `archive` | 归档、检索已归档文件和恢复 | PostgreSQL、S3 |
| `hybrid` | 在线查询与归档 | PostgreSQL、S3，可选 Agent |

## 快速开始

需要 Linux 和 Go 1.27.0 或更新版本。从仓库根目录构建并试读一条本地日志。

```bash
make build
export STRATA_EXAMPLE_DIR="$(mktemp -d)"
mkdir -p "$STRATA_EXAMPLE_DIR/logs"
printf 'INFO service started\nERROR request timed out\n' > "$STRATA_EXAMPLE_DIR/logs/app.log"
./bin/strata -c examples/local/online.yaml check
./bin/strata -c examples/local/online.yaml search 'timed out' --source logs
```

[本地运行示例](examples/local/README.md)提供 Agent/Server、带 PostgreSQL 与 S3 的归档、混合检索及恢复流程。启用归档时，先创建数据库和桶，再运行 `strata admin migrate`。

## 文档

详见[文档导航](docs/README.md)，涵盖配置、CLI、HTTP、MCP、部署、运维与开发。

根目录的 [config.yaml](config.yaml) 是最小在线配置。各模式和角色的详细配置见 [本地示例](examples/local/README.md)，部署与测试示例见 [examples/](examples/)。

Helm 部署见 [charts](charts/README.md)。
