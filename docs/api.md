# HTTP API 与监控

[文档导航](README.md) · [项目首页](../README.md)

## HTTP API

`strata run` 与 `strata server` 提供（`strata agent` 的 `:8080` 只提供 `/health`、`/ready`、`/metrics`）：

| 地址 | 用途 |
|---|---|
| `http://localhost:8080/openapi/` | OpenAPI UI，可通过配置关闭 |
| `GET /health` | 进程存活检查 |
| `GET /ready` | 按角色和模式检查数据库结构或本地来源 |
| `GET /metrics` | Prometheus 指标 |
| `GET /v1/files` | 统一列出在线文件与归档（支持范围筛选、去重和分页） |
| `POST /v1/files/search` | 跨在线文件与归档检索正文，支持 `fields` 投影、上下文与续扫游标 |
| `POST /v1/files/aggregate` | 跨在线文件与归档做服务端分组统计、Top-N 与时间分桶聚合 |
| `GET /v1/files/read` | 读取一个文件的行区间或末尾若干行 |
| `GET /v1/nodes` | 在线 Agent、服务的来源与剩余租约 |
| `GET /v1/status` | 任务进度（`job_id`）或归档可用性与解冻状态（`archive_id`） |
| `POST /mcp` | MCP Streamable HTTP，见 [MCP 日志查询](api.md#mcp-日志查询) |

## 鉴权

`server.auth.enabled: true` 时，`/v1/*` 需提供请求头 `Authorization: Bearer <令牌>`；`/health`、`/ready`、`/metrics` 与 OpenAPI 始终公开。令牌在 `server.auth.tokens` 中配置，比较采用常量时间：

```yaml
server:
  auth:
    enabled: true
    tokens:
      - name: ops
        value: ${OPS_TOKEN}
      - name: team-a
        value: ${TEAM_A_TOKEN}
        allowedSources: [api]
        scopes: [api]        # 只用于 /v1/*；为空仅允许 api
```

`/v1/*` 只接受 scope 含 `api` 的令牌，`/mcp` 只接受 scope 含 `mcp` 的令牌。缺失或错误的令牌返回 401 及 `WWW-Authenticate`；访问 `allowedSources` 之外的来源返回 403，受限令牌查询文件时须指定允许的来源。关闭 HTTP API 鉴权时，`/v1/*` 免令牌，`/mcp` 仍要求令牌。

活跃任务及最近 24 小时、最多 1000 个终态仍保留内存快照；任务摘要同时写入 PostgreSQL，缓存淘汰或服务重启后从数据库查询。执行中每 30 秒更新心跳；历史未结束任务超过 2 分钟无心跳标记 `stale`，不自动判定失败。使用 `admin jobs list/show` 查询，`admin jobs prune --older-than 720h` 清理历史审计，待重试归档回收记录不会被删除。

带 `allowedSources` 的令牌仅能看到有可见来源的节点，响应中的节点来源也按允许列表过滤。携带 `job_id` 的状态查询需要全局令牌，受限令牌收到 403。仅按 `archive_id` 查询时，令牌必须有权访问该归档来源。

## 在线文件与归档统一查询

| 模式 | 默认 `scope` | `scope=all` | 参数限制 |
| --- | --- | --- | --- |
| `online` | `live` | 在线文件 | `scope=archived`、`archive_id` 和 `job_id` 返回 400 |
| `archive` | `archived` | 归档文件 | `scope=live` 和 `location=live` 返回 400，`/v1/nodes` 返回空数组 |
| `hybrid` | `all` | 在线文件和归档文件 | 检索归档需给出时间窗起点或文件名正则 |

```bash
H="Authorization: Bearer $AI_TOKEN"

# 列出 api 来源最近 1 小时的在线文件与归档
curl --fail -H "$H" --get http://localhost:8080/v1/files \
  --data-urlencode 'source=api' --data-urlencode 'range=1h'

# 检索正文，前后各 2 行上下文
curl --fail -H "$H" http://localhost:8080/v1/files/search \
  -H 'Content-Type: application/json' \
  -d '{"regex":"^ERROR","source":"api","range":"1h","before_lines":2,"after_lines":2}'

# 读取在线文件末尾 100 行；按归档 ID 读取第 1000 行起 200 行
curl --fail -H "$H" --get http://localhost:8080/v1/files/read \
  --data-urlencode 'source=api' --data-urlencode 'name=app.log' --data-urlencode 'tail=100'
curl --fail -H "$H" 'http://localhost:8080/v1/files/read?archive_id=42&from=1000&count=200'

curl --fail -H "$H" http://localhost:8080/v1/nodes
curl --fail -H "$H" 'http://localhost:8080/v1/status?archive_id=42'
```

| 操作 | 筛选与返回值 |
| --- | --- |
| 列表 | 支持 `scope`、`machine_id`、`source`、`group`、`name`、`fingerprint`、`contains`、`pattern`、`range` 或 `start`/`end`。默认每页 1000 条，上限 1000 |
| 检索 | 沿用列表筛选项，`text` 与 `regex` 二选一。检索归档需要时间窗起点或文件名正则。每页最多 1000 个匹配，`before_lines` 和 `after_lines` 各为 0–5 |
| 读取 | 按 `archive_id` 或 `source` + `name` 读取，同一来源存在于多个节点时指定 `machine_id`。用 `from` + `count` 读取行区间，或用 `tail` 读取末尾 |

`range` 与 `start`、`end`、`start_unix`、`end_unix` 互斥。`pattern` 对应 CLI 的 `--match`，仅匹配归档文件名。时间条件匹配创建到最后写入的区间与查询窗口相交的文件。响应含 `data.next_cursor` 时保留原有查询条件并继续翻页。检索游标固定首页时间窗，列表分页可能看到后续写入。已发现但调用失败的 Agent 会出现在查询的 `data.warnings` 中。

HTTP 检索与读取按 `query.redact` 脱敏。标记为 `searchable` 的规则允许用完整原值做字面检索。正则匹配脱敏后的文本。

在线文件列表和正文搜索的续页游标依赖对应来源的快照。快照过期或 Agent 重启后，请求会报告游标失效。HTTP 客户端会收到 400，MCP 会返回工具错误。移除游标并使用相同筛选条件从首页重查。升级前签发的游标也需要重查。

## 上传性能日志

搜索 `Archive file transfer statistics`。成功归档为 INFO，失败为 WARN，查重跳过为 DEBUG；通过 `task_id/file/object_key` 关联。逐文件传输耗时和字节统计只写日志；任务摘要与回收审计持久化到数据库。

| 字段 | 含义 |
|---|---|
| `dedup_ms` | 数据库查重与领取租约，必要时含远端对象存在性检查 |
| `compress_upload_ms` | 读取、限速、压缩、上传及源文件检查；启用时含对象可见性等待 |
| `metadata_ms` | 元数据写入尝试耗时，含失败 |
| `total_ms` | 上传 worker 总耗时；不含扫描、指纹计算或排队 |
| `source_bytes` / `read_bytes` | 处理时原始大小 / 本次实际消费的源字节数 |
| `upload_bytes` | 存储客户端读取的上传流字节数；zstd 开启时为压缩后大小 |
| `read_bytes_per_second` / `upload_bytes_per_second` | 对应字节数除以压缩上传阶段的秒数 |
| `zstd_level` / `compression_ratio` | 压缩级别 / 上传流大小与原始大小之比；比例仅在上传完成且原始大小大于零时输出 |
| `upload_attempted` / `upload_completed` / `metadata_attempted` | 阶段执行情况 |
| `outcome` | `uploaded`、`skipped`、`failed` |

压缩与上传重叠执行，合并计时。字节数不是网卡流量，不含 SDK 重试和 HTTP 开销；失败时仅为部分读取量快照，不代表服务端已有可用对象。元数据写入失败后，已完成上传的统计仍保留。

## 采集与查询期限

运行依赖指标由后台任务启动后立即采集，此后每 15 秒刷新一次，`/metrics` 仅读取内存快照。采集失败保留上次成功值，对应分组的 `strata_runtime_disk_collection_success` 或 `strata_runtime_database_collection_success` 为 0；各分组的 `collection_timestamp_seconds` 和 `last_success_timestamp_seconds` 分别表示最近完成采集和最近成功采集的时间，首次完成前为 0。文件系统调用阻塞时不会阻塞指标抓取，可通过成功时间判断数据是否陈旧。

HTTP `/v1/` 查询由 `server.http.queryTimeout` 限时，默认 60 秒，0 使用默认值；超时返回 504，无效正则返回 400。磁盘与数据库运行指标独立刷新，提供各自的状态和时间，单一依赖故障不阻塞其他依赖采集。

## 运行依赖指标

采集状态分别按依赖发布，不再输出无分组的汇总状态指标：

| 依赖 | 最近采集成功 | 最近完成采集时间 | 最近成功采集时间 |
| --- | --- | --- | --- |
| 磁盘 | `strata_runtime_disk_collection_success` | `strata_runtime_disk_collection_timestamp_seconds` | `strata_runtime_disk_last_success_timestamp_seconds` |
| 数据库 | `strata_runtime_database_collection_success` | `strata_runtime_database_collection_timestamp_seconds` | `strata_runtime_database_last_success_timestamp_seconds` |

例如在 Prometheus 中分别查看采集失败和超过一分钟没有成功采集的实例：

```promql
strata_runtime_disk_collection_success == 0
```

```promql
time() - strata_runtime_database_last_success_timestamp_seconds > 60
```

首次成功采集前，最近成功时间为 `0`；采集失败时业务指标保留最后一次成功值，使用时应同时观察采集状态和时间。

## 查询与集群指标

| 指标 | 含义 |
| --- | --- |
| `strata_query_cache_hits_total` / `strata_query_cache_misses_total` | 内存帧缓存命中 / 未命中次数 |
| `strata_query_cache_bytes` | 当前缓存占用字节 |
| `strata_query_cache_loads_total` | 实际发起的缓存块读取次数 |
| `strata_query_cache_waiters_total` | 加入同块在途读取的次数 |
| `strata_query_cache_evictions_total` | 因容量或过期从缓存移除的块数 |
| `strata_query_cache_inflight_bytes` | 当前读取已预留的缓冲区字节 |
| `strata_query_scanned_files_total` | 内容搜索实际读到数据的候选文件数，同页同文件跨块只计一次 |
| `strata_query_scanned_bytes_total` | 内容搜索扫描的未压缩字节，包含已完成的预扫描和重扫 |
| `strata_archive_range_reads_total` | 对象存储范围读取调用次数 |
| `strata_ingest_disk_checks_total` | 归档磁盘压力检测次数 |
| `strata_mcp_tool_duration_seconds` | 按工具统计的耗时直方图 |
| `strata_mcp_response_bytes` | 按工具统计的结构化结果大小分布 |
| `strata_mcp_page_stops_total` | 按匹配数、字节、截止时间、分块或完成统计搜索停页 |
| `strata_mcp_response_trims_total` | 按工具统计进入响应裁剪的次数 |
| `strata_cluster_rpc_calls_total` / `strata_cluster_rpc_failures_total` | Server 调用 Agent 的 RPC 次数 / 失败次数（不含未找到、参数错误） |
| `strata_cluster_rpc_duration_seconds_total` | RPC 累计耗时，可与调用次数相除得平均延迟 |

```promql
rate(strata_cluster_rpc_failures_total[5m]) / rate(strata_cluster_rpc_calls_total[5m]) > 0.1
```

## MCP 日志查询

用 MCP 只读工具查询在线文件和归档，实际范围由部署模式与凭证决定。

### 通过 HTTP 连接

在 `strata run` 或 `strata server` 的配置中启用：

```yaml
server:
  auth:
    enabled: true
    tokens:
      - name: ops
        value: ${OPS_TOKEN}          # 至少 32 字符
      - name: ai-readonly
        value: ${AI_TOKEN}
        allowedSources: [api, worker] # 该令牌只能读取这些来源
        scopes: [mcp]                 # 只用于 /mcp；为空仅允许 api
```

- 命名令牌只在 `server.auth.tokens` 中配置，`scopes` 决定用于 `/v1/*`（`api`）、`/mcp`（`mcp`）或两者（显式写出两个 scope）。只有显式包含 `mcp` scope 的令牌才会启用 HTTP `/mcp`。该端点始终要求令牌，与 `server.auth.enabled` 无关。
- 客户端选择 **Streamable HTTP**，连接 `https://<服务地址>/mcp`，请求头 `Authorization: Bearer <令牌>`。本地测试使用 `http://127.0.0.1:8080/mcp`；Strata 自身只提供 HTTP，远程访问在网关或反向代理上终止 TLS 并转发 Authorization 头。`/mcp` 启用跨源请求保护。

Strata 的 HTTP 和 stdio 接入均要求支持 MCP `2026-07-28` 的客户端。客户端可以用 `server/discover` 发现能力，后续请求携带 `MCP-Protocol-Version` 和 `Mcp-Method`，请求体的 `params._meta` 包含协议版本、客户端信息和能力。调用工具时还需设置 `Mcp-Name`。

```bash
curl -sS http://127.0.0.1:8080/mcp \
  -H "Authorization: Bearer $AI_TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2026-07-28' \
  -H 'Mcp-Method: server/discover' \
  -d '{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"probe","version":"1"}}}}'
```

### 通过 stdio 连接

```json
{
  "mcpServers": {
    "strata": {
      "command": "/path/to/strata/bin/strata",
      "args": ["-c", "/path/to/config.yaml", "server", "--stdio", "--allow-source", "api"]
    }
  }
}
```

`strata server --stdio` 由客户端直接启动，通过标准输入输出交换 JSON-RPC 消息，无需启动 HTTP 监听。该进程以本地配置运行：可读取本机来源的在线文件与共享数据库中的归档；启用 `cluster.enabled` 时会经内网 RPC 读取其他 Agent。用可重复的 `--allow-source` 限制可访问来源，省略时允许全部来源。

### 工具

| 工具 | 用法 |
| --- | --- |
| `list_sources` | 获取凭证允许访问的来源及其在线节点。受限凭证在其他工具中须显式传入允许的 `source` |
| `list_files` | 按来源、文件名或时间查找文件，包括空文件。默认每页最多 200 条 |
| `read_file` | 用来源、完整相对路径和机器 ID 读取在线文件，或用归档 ID 读取指定版本。用 `from` / `count` 正向读取，或用 `tail` 读取末尾。正向默认 200 行，尾读省略行号 |
| `search_content` | 用区分大小写的 `text` 或逐行 RE2 `regex` 搜索正文。宽范围排查可设 `output_mode: "files_only"`（不受 `max_matches` 截断）；JSON 日志可传 `fields` 只返回指定字段 |
| `aggregate_content` | 在服务端对匹配行做分组统计、Top-N 与时间分桶聚合（Map-Reduce）。支持 JSON 字段路径（`group_by`，含 `$source`/`$machine`/`$file`）或文本正则命名捕获（`extract_regex`），`text`/`regex` 过滤条件可选 |

`aggregate_content` 遇到扫描截止时间时返回当前页统计和续扫游标。使用相同参数和返回的 `cursor` 继续调用，直到 `cursor` 为 null。总匹配数可将各页的 `total_matched` 相加。分组排名和文件数是每页统计。

`strata://sources` 提供来源概览，`investigate-logs` 提供排查提示。用 `tools/list` 查看完整参数。完整模式下默认范围为 `scope: "all"`，也可指定 `live` 或 `archived`；纯在线模式会隐藏 `scope`、`location` 与归档过滤参数，且可省略 `since`。归档和混合模式的正文搜索需提供起始时间，支持 `24h` 等相对时间或带时区的时间戳。

```json
{
  "source": "api",
  "text": "request timed out",
  "scope": "all",
  "since": "24h",
  "output_mode": "files_only"
}
```

正文模式可设置 `before_lines` / `after_lines`，各为 0–5 行。`max_matches` 每页 1–1000，默认 1000。搜索结果遵循 `query.redact`。冷存储对象需先执行 `strata storage thaw`。

### 分页与响应预算

- `list_files` 和 `search_content` 返回非空 `cursor` 时，保持其他参数一致并继续查询。游标固定首个请求的时间窗。正向 `read_file` 用 `next_from` 继续。
- `coverage: "partial"` 表示当前页或此前某页有覆盖缺口，详情见 `issues`。所有页均无命中且末页为 `cursor: null`、`coverage: "complete"` 时，才可确认该范围内无匹配。
- 结构化结果默认最多 128 KiB，由 `query.mcp.maxResultBytes` 配置。超长单行可能标记为 `truncated`。每进程默认同时执行 4 个工具调用。
- HTTP 使用无状态 Streamable HTTP，长请求可用 SSE 保活。搜索请求携带 `_meta.progressToken` 时可接收进度通知。网关应允许响应实时转发。
