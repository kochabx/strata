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

| 文档 | 内容 |
| --- | --- |
| [配置参考](docs/configuration.md) | 配置查找、环境变量、默认值、调度、压缩与限速 |
| [来源与路径映射](docs/sources.md) | 目录与单文件、display/store、对象 key、多来源预览 |
| [命令使用](docs/usage.md) | 上传、查询、在线与归档检索、远程模式、恢复、合并、冷存储解冻 |
| [保留与存储管理](docs/storage.md) | 本地清理、审计重试、生命周期、分片清理与核对 |
| [部署指南](docs/deployment.md) | run / agent / server 角色、Kubernetes、Docker |
| [运维与故障处理](docs/operations.md) | IAM 权限、数据库、监控、故障排查与恢复演练 |
| [MCP 日志查询](docs/mcp.md) | 配置 MCP 客户端，用 `search_content` 只读检索在线文件和归档 |
| [HTTP API 与监控](docs/api.md) | 鉴权、查询与检索接口、指标和上传性能日志 |
| [开发与架构](docs/development.md) | 项目结构、构建、检查与集成测试 |

根目录的 [config.yaml](config.yaml) 是最小在线配置。各模式和角色的详细配置见 [本地示例](examples/local/README.md)，部署与测试示例见 [examples/](examples/)。

Helm 部署见 [charts](charts/README.md)。
