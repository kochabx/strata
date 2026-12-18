# Strata 文档

[项目首页](../README.md) · [完整配置](../config.yaml)

| 文档 | 适用场景与示例 |
| --- | --- |
| [配置参考](configuration.md) | 配置查找与覆盖、默认值、鉴权、查询缓存与脱敏、集群、调度、zstd、限速、兼容 S3 与恢复配置 |
| [来源与路径映射](sources.md) | 目录、单文件、默认路径对照、保留目录层级、重命名、轮转日志归组与预览 |
| [命令使用](usage.md) | 预览上传、精确查询、在线与归档检索（search / cat）、远程模式、恢复、合并与解冻 |
| [保留与存储管理](storage.md) | 本地清理、任务审计、回收重试、生命周期、分片上传和对象核对 |
| [部署指南](deployment.md) | run / agent / server 角色、Kubernetes DaemonSet + Deployment、Docker |
| [运维与故障处理](operations.md) | IAM 策略、数据库检查、监控、常见错误与集成验证 |
| [HTTP API 与监控](api.md) | 鉴权、curl 查询与检索、翻页、任务状态、健康检查、指标与性能日志 |
| [MCP 日志查询](mcp.md) | HTTP / stdio 接入、`search_content`、令牌与来源权限 |
| [开发与架构](development.md) | 构建、格式化、依赖装配、项目结构、数据库初始化与测试 |

首次使用可运行[本地示例](../examples/local/README.md)，体验热读、节点发现、归档和恢复。调整来源规则前，参考[来源示例](sources.md#按场景配置)，用 `push --dry-run` 检查名称映射和清理决策。
