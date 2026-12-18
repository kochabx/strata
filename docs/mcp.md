# MCP 日志查询

[文档导航](README.md) · [项目首页](../README.md)

Strata 的 MCP 服务让 AI 客户端统一查询**在线文件**和 **S3 归档**。搜索优先保证覆盖，如果在线文件与归档包含相同记录，可能同时返回两条。

## 通过 HTTP 连接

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

HTTP 令牌及其来源权限在 `server.auth.tokens` 中设置。

## 通过 stdio 连接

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

## Agent 如何选择 Strata

在宿主中配置 Strata 后，宿主可通过 `tools/list` 获取三个工具的描述和参数，并将工具提供给模型。`server/discover` 用于读取已连接服务的能力和使用说明。排查事故、查找请求 ID 或 trace ID、定位报错和超时、获取日志上下文都适合调用 `search_content`。

如果宿主接入了多个日志工具，并希望 Agent 优先查询 Strata 托管的应用日志，可以在宿主的 Agent 指令中写入「查询 Strata 托管的应用日志、请求 ID 或事故线索时，优先使用 Strata 的 `search_content`」。

## 工具与示例

| 工具 | 用法 |
| --- | --- |
| `list_files` | 按来源、文件名或时间查找文件，包括空文件。默认查询部署支持的在线和归档范围。查看 `warnings`，用 `next_cursor` 翻页 |
| `read_file` | 用列表返回的来源、完整相对路径和机器 ID 读取在线文件，也可用归档 ID 读取指定版本。使用 `from` / `count` 读指定行，或用 `tail` 读末尾 |
| `search_content` | 按关键词或正则查找正文并获取上下文 |

例如先调用 `list_files`，传入 `{"source":"files","filename_contains":"access_2026_12_10_16.log"}`。
找到文件后，用 `read_file` 传入对应的文件标识和 `tail: 10`。受限凭证需要显式传入允许的来源，包括按归档 ID 读取时。

`search_content` 接受区分大小写的 `text` 或逐行 RE2 `regex`，两者选一。可用 `strata://sources` 查看当前凭证可用的来源和节点，用 `investigate-logs` 生成排查提示。受限凭证须在查询中明确指定允许的 `source`。

纯在线模式下可直接按文本检索来源的现有文件。

```json
{
  "source": "api",
  "text": "request timed out",
  "scope": "local"
}
```

混合模式可同时检索在线和归档日志，并返回上下文。

```json
{
  "source": "api",
  "regex": "^(ERROR|WARN)\\b",
  "scope": "all",
  "since": "24h",
  "before_lines": 2,
  "after_lines": 2,
  "max_matches": 100
}
```

| 参数 | 规则 |
| --- | --- |
| `scope` | `all`（默认）、`local` 或 `archived`，实际范围取决于服务模式 |
| `since` / `until` | 起点和终点，支持 `30m`、`24h` 或带时区的时间。归档和混合模式要求 `since`，终点可省略 |
| `filename_contains` / `filename_pattern` | 按文件名子串或归档文件名正则筛选。`filename_pattern` 会将查询限制在归档。查询在线和归档文件时可用 `filename_contains`。正文查询使用 `text` 或 `regex` |
| `before_lines` / `after_lines` | 每条匹配的上下文，分别为 0–5 |
| `max_matches` | 每页的匹配总数，1–1000，默认 1000 |

### 续扫与覆盖

`has_more: true` 时，将返回的 `cursor` 放入原请求参数继续查询。保持来源、文件筛选、范围和查询词一致。游标会固定首页的时间窗。每页最多返回 256 KiB 的结构化结果，超出时从可返回的最后一条完整匹配续扫。

| `coverage` | 含义 |
| --- | --- |
| `pending` | 还有待扫描的页 |
| `partial` | 已发现缺口，详情见 `issues` |
| `complete` | 本轮已查完，未发现缺口 |

例如归档处于冷存储、目录部分不可读或 Agent 调用失败时，应查看 `issues`。只有所有页均无命中且最终覆盖完整，才能确认本次范围内无匹配。

## 限制

- 每个 MCP 进程最多同时执行 4 个工具调用，超出时排队直至调用期限到期。
- 搜索结果遵循 `query.redact`。冷存储对象需由运维先执行 `strata storage thaw`。
