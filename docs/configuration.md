# 配置参考

[文档导航](README.md) · [项目首页](../README.md)

## 配置

默认使用 Viper 从当前目录、`/etc/strata` 依次查找名为 `config` 的配置文件，支持 YAML、JSON、TOML 等 Viper 格式。建议每个目录只保留一个配置文件，避免同名不同格式造成歧义。`-c` 可指定相对或绝对路径；指定文件不存在时直接返回错误，不再搜索其他文件。

```bash
strata -c config.local.yaml run
```

环境变量覆盖文件值，名称使用配置路径的大写形式，以 `_` 替换 `.`，**没有 `STRATA_` 前缀**。配置文件仅展开标识符形式的 `${VAR}`，变量名须匹配 `[A-Za-z_][A-Za-z0-9_]*`。裸 `$VAR` 和 `${1}` 保留原样，`$${VAR}` 产生字面量 `${VAR}`。来源的 `match.include/exclude`、`display.match/group`、`store.match/group` 及 `query.redact.rules.pattern/replacement` 保留原始正则和模板，支持数字及命名捕获。

```bash
export DATABASE_PASSWORD='replace-me'
export STORAGE_S3_BUCKET='your-bucket-name'
export ARCHIVE_TIMEOUT=2h
```

### 运行模式

| `mode` | 使用的能力 | 默认 CLI `ls` |
| --- | --- | --- |
| `online`（默认） | 本地热读或通过 `cluster.server.discovery.endpoints` 发现 Agent，无 PostgreSQL 和 S3 | `local` |
| `archive` | PostgreSQL 与 S3 归档、调度和查询 | `archived` |
| `hybrid` | 在线与归档能力，启用集群时使用 PostgreSQL 节点租约 | `all` |

已有归档部署应显式设置 `mode: hybrid` 或 `mode: archive`。未使用的已知配置区块可保留，未知字段仍会报错。在线模式下 `push --dry-run` 可预览本地文件。

### 配置分组

| 配置路径 | 职责与主要默认值 |
|---|---|
| `cluster.server.discovery.endpoints` | 在线集群的 Server 和独立查询进程必须配置该列表。接受 `host:port` 或 `dns:///host:port` 列表。DNS 查询展开为多个 Agent 地址，刷新间隔由 `cluster.server.discovery.ttl` 配置，默认 10 秒 |
| `server.http` / `server.openapi` | HTTP 地址 `:8080`，查询期限默认 `60s`，OpenAPI UI 默认开启，路径 `/openapi/`；Gin 调试模式跟随 `--debug`，不再单独配置。监听只提供 HTTP，TLS 由前置的网关或反向代理终止 |
| `server.auth` | 唯一的命名令牌入口。`tokens[]` 为 `{name, value, allowedSources, scopes}`，令牌至少 32 字符，`scopes` 取 `api`、`mcp`（为空仅允许 API）。`enabled: true` 时 `/v1/*` 需要 scope 含 `api` 的令牌；令牌显式包含 `mcp` 时挂载 `/mcp` 并要求令牌 |
| `query` | 在线检索与读取：`cache.maxBytes`（纯内存 LRU 帧缓存，默认 256 MiB，0 关闭）、`cache.ttl`（默认 `10m`）、`scanChunkBytes`（每文件每次请求扫描上限，默认 256 MiB）、`scanChunkTimeout`（默认 `30s`）、`searchConcurrency`（一页搜索内同时扫描的文件数，0–10，0 或未设置为 4；结果仍按文件顺序返回）、`redact` |
| `query.redact` | 默认关闭；启用时至少配置一条内置或自定义规则。仅处理查询显示结果，规则与示例见下文 |
| `cluster.agent` | Agent 的 RPC 监听地址（默认 `:9090`）、广播地址和混合模式租约。心跳默认 10s，租约默认 30s，租约至少为心跳间隔的两倍 |
| `cluster.server` | 查询进程的拨号期限（默认 1s）、单节点超时（默认 5s）与在线发现 |
| `cluster.token` | 启用集群时，客户端和 Agent 共用至少 32 字符的令牌。内部 gRPC 在受信网络内运行，传输加密由 Service Mesh 或 WireGuard 提供 |
| `query.readBytesPerSecond` | 本地在线热读限速，适用于 Agent 和直接读取本地文件的命令，0 表示不限速 |
| `storage.s3.bucket` | 归档模式和混合模式必填，在线模式跳过校验 |
| `database` | PostgreSQL 连接；密码必填；`logLevel` 为 SQL 日志级别（`silent` 默认 / `error` / `warn` / `info`）；连接池直接使用 kit 默认值，无自定义配置项 |
| `storage.s3` | 桶、区域、兼容服务地址、凭证、加密和存储类别 |
| `sources[]` | 来源标识、文件或目录路径、展示分组、归档名称映射、正则筛选、年龄条件、压缩与清理；默认不压缩、不删除源文件 |
| `archive.schedule.push` | 定时归档，默认关闭；启用时显式配置 `enabled: true` 和 `interval` |
| `archive.schedule.disk` | 磁盘压力归档；高水位 `threshold: 80`，内部低水位取高水位减 10（至少为高水位一半）；一次扫描连续清理，达到低水位或候选耗尽时结束；候选耗尽后无可用空间增加时告警 |
| `archive` | 单文件超时 `1h`、实例内共享的读取和上传限速 |
| `archive.shutdownTimeout` | 归档关闭总期限，默认 `30s`；与外层关闭期限取较短值，最终状态写入共用该期限 |
| `archive.workers` | `process: 1`、`upload: 1`；压缩发生在上传阶段。文件队列和待上传队列容量分别按处理和上传并发的两倍推导，上限分别为 32 和 16 |
| `restore` | 默认 `mode: latest`，自动解压，`workers: 1`、单文件超时 `1h`、输出目录 `.strata`、`existing: overwrite` |
| `log` | 日志级别 `info` |

配置文件在命令入口读取并检查一次，日志与业务加载共享该快照；各加载入口仍独立应用所需默认值和业务校验。日志只在命令入口初始化一次，`--debug` 覆盖配置中的日志级别，业务服务及依赖构造不修改全局日志。

所有命令都会检查完整配置文件的字段名称，未知配置字段都会报错，包括值为空或 `null` 的未知字段。共享配置文件可以供所有命令使用，已知但当前命令不用的字段不会进行业务校验。升级时，将集群令牌迁移到 `cluster.token` 或 `CLUSTER_TOKEN`，将 Agent 监听和租约字段放入 `cluster.agent`，将客户端超时和发现设置放入 `cluster.server`。HTTP MCP 令牌统一配置在 `server.auth.tokens`。

| 命令 | 校验范围 |
| --- | --- |
| `run` | 来源、HTTP、查询和当前模式启用的依赖 |
| `agent` | 来源、监控 HTTP 和热读限速；启用归档时校验数据库、存储和调度；纯在线 Agent 必须启用集群 |
| `server` | HTTP、鉴权、MCP 和查询设置；按模式校验集群、数据库和存储；不要求来源 |
| `ls` / `search` / `cat` / `admin nodes` | 按模式校验查询依赖；本地热读会验证已配置来源；远程模式可省略配置文件 |
| `check --role` | 按角色执行完整校验与连通性检查 |
| `push` | 来源、archive 执行配置、数据库、存储 |
| `push --dry-run` | 来源与日志，不要求数据库或存储凭证 |
| `pull` | restore、数据库、存储，不要求来源目录 |
| `storage thaw` | 数据库、存储及 restore.mode，不校验本地恢复输出配置 |
| 本地 `ls --scope archived` | 查询配置和数据库；从数据库列出归档元数据 |
| `admin migrate` | 数据库，不要求来源或存储凭证 |
| `admin jobs` | 数据库 |
| `admin reclaim list` / `admin reclaim retry --dry-run` | 数据库；重试预览还需本机标识 |
| `admin reclaim retry` | 来源、archive 执行配置、数据库、存储 |
| `storage` 管理 | 存储；`storage reconcile` 和 `storage probe` 额外需要数据库 |

未知字段检查针对配置文件；环境变量仍仅覆盖当前命令使用的已知字段。来源数组中的默认值在加载后统一补齐，不覆盖显式 `0`、`false`，或 zstd 级别 `0`。

### 字节大小

所有字节字段（`*Bytes`、`*BytesPerSecond`、`frameSize`、`maxBytes`）既可写整数，也可写带单位的字符串，配置文件、环境变量和默认值均适用：`1048576`、`512KiB`、`256MiB`、`1GiB`。`KiB`/`MiB`/`GiB`/`TiB`（也可写 `Ki`、`K` 等）按 1024 进位，`KB`/`MB`/`GB`/`TB` 按 1000 进位，单位不区分大小写，只接受整数。

表中为程序默认值；仓库 [config.yaml](../config.yaml) 中的示例值可能不同。

`storage.s3.endpoint` 留空时访问 AWS S3；兼容服务可配置地址及 `pathStyle`。`accessKey`、`secretKey` 同时为空时使用 AWS 默认凭证链，显式配置时必须成对提供。`kmsKeyID` 非空时使用 SSE-KMS。支持的 `storageClass` 为 `STANDARD`、`STANDARD_IA`（默认）、`ONEZONE_IA`、`GLACIER_IR`、`GLACIER`、`DEEP_ARCHIVE` 和 `INTELLIGENT_TIERING`。具体支持情况取决于对象存储服务。

### 自动调度

两类任务统一使用 `enabled` 和 `interval`，可独立启停。周期支持 `@every` 时长或标准五字段 cron 表达式。

```yaml
archive:
  schedule:
    push:
      enabled: true
      interval: '@every 1h'
    disk:
      enabled: false
      interval: '@every 10m'
      threshold: 80
```

同一调度任务尚在执行或等待执行机会 时，后续触发直接跳过，不排队补跑。定时归档和磁盘任务均等待自身归档结束，因此归档耗时超过间隔时不会重复提交同类扫描。

关闭定时归档不影响手动 `push`，也不会关闭独立启用的磁盘压力归档。若需要停止所有自动归档和随扫描执行的本地空间回收，需要同时关闭两类任务。

### zstd、限速与超时

```yaml
sources:
  - name: logs
    path: /var/log/myapp
    compression: 1
archive:
  timeout: 2h
  limits:
    readBytesPerSecond: 10MiB
    uploadBytesPerSecond: 5MiB
```

| zstd 级别 | 含义 |
| --- | --- |
| `1` | 优先速度 |
| `3` | 通用压缩级别 |
| `4–22` | 倾向更高压缩率，增加 CPU 与内存开销 |

级别按 `klauspost/compress/zstd.EncoderLevelFromZstd` 映射到最接近的编码档位，多个数值可能使用相同档位，不代表 22 个独立实现。负数和大于 `22` 的数值无效。

省略 `sources[].compression` 或设置为 `0` 时上传原始内容。启用后，新归档统一采用 2 MiB 帧的 seekable zstd。

两个限速器在同一实例内由上传文件共享，不提供跨实例总限速；`0` 表示不限速。`archive.timeout` 从单文件开始压缩上传时计时，包含限速等待，`0` 表示不限制。若限速下所需时间超过超时，会中止本次上传；当前没有整文件自动重试或断点续传。`run` 的后续扫描会重新处理仍满足条件的源文件，手动 `push` 需重新执行。

## 配置示例

[本地运行示例](../examples/local/README.md)包含可直接加载的纯在线、Agent/Server 与混合模式配置，以及端到端验证步骤。

### 脱敏与来源限制

下面为 `api` 来源屏蔽内置密钥，并将手机号显示为 `138****5678`。只有自定义手机号规则允许用完整原值进行字面检索。

```yaml
query:
  redact:
    enabled: true
    builtins: [bearer, kv_secret, aws_key, private_key]
    rules:
      - name: phone
        pattern: '1[3-9]\d{9}'
        sources: [api]
        keepPrefix: 3
        keepSuffix: 4
        searchable: true
```

`sources` 为空时规则覆盖所有来源。前后保留长度也可应用于正则的 `(?P<value>...)` 分组。若改为整段替换，使用 `replacement`，默认 `[REDACTED]`，支持 `${1}` 引用分组。结果脱敏不修改归档对象和恢复文件。正则只匹配脱敏后的文本，`searchable` 不改变这条规则。

### 仅做本地预览

保存为 `preview.yaml`，将 `path` 改为实际存在的目录。预览不需要数据库或 S3 配置：

```yaml
sources:
  - name: logs
    path: /var/log/myapp
    match:
      include:
        - '\.log$'
    compression: 3
log:
  level: info
```

```bash
strata -c preview.yaml push --dry-run -o json
```

### 兼容 S3 的存储服务

以下片段合并进主配置文件；桶需提前创建：

```yaml
storage:
  s3:
    endpoint: http://localhost:9000
    region: us-east-1
    bucket: strata-logs
    pathStyle: true
    storageClass: STANDARD
    accessKey: '${S3_ACCESS_KEY}'
    secretKey: '${S3_SECRET_KEY}'
```

```bash
export S3_ACCESS_KEY='replace-me'
export S3_SECRET_KEY='replace-me'
strata -c config.local.yaml storage check
```

### 恢复到指定目录并保留已有文件

```yaml
restore:
  mode: latest
  decompress: true
  existing: skip
  output: /data/restored
  workers: 4
  timeout: 2h
  minFreeBytes: 1GiB
  durable: true
  maxTempBytes: 10GiB # 单次恢复临时文件上限；0 不限制
```

```bash
strata -c config.local.yaml pull --source logs --range 7d
```

该配置在下载前跳过已有目标，并在提交时再次检查；`durable` 同步文件与目录，适用于需要持久化确认的恢复操作。

### zstd 的流式处理与内存

启用压缩时，文件通过 `io.Reader → zstd → io.Pipe → S3` 流式上传，不读取完整文件到内存。编码器和压缩输出缓冲按实际压缩级别复用，每次复用重置独立帧和错误状态；每个编码器单并发、使用 1 MiB 窗口；文件级并发由 `archive.workers.upload` 控制。恢复同样流式解压，解码器单并发、限制窗口为 8 MiB，并设置 64 MiB 解码内存选项；这些选项不是整个进程的总内存上限。

对象 key 自动添加 `.zst`；数据库使用 `object_compressed` 布尔字段，HTTP 对象和预览使用 `compressed`，S3 用户元数据使用字符串 `compressed=true/false`。恢复依据保存的布尔字段解压，不根据文件名猜测。程序只支持本项目生成的 zstd 压缩对象，不提供旧 gzip 解码或旧数据库结构转换。

## 归档任务串行执行

同一归档服务实例的定时归档、磁盘压力归档和手动归档共用一个执行槽。调用方等到可执行时创建 Job，并同步等待归档和最终审计写入完成。任务内部仍按 `archive.workers` 并发处理与上传文件。

等待期间取消会立即返回，且不会生成 Job。关闭服务时取消等待中的调用和正在执行的任务，最终审计写入受共同的关闭期限约束。`archive.timeout` 从单文件实际上传时开始计算。

## 磁盘回收反馈

磁盘使用率超过高水位后进入压力状态，直到降至低水位才退出。两者之间继续保持压力状态；低水位在内部按高水位减 10 计算（至少为高水位一半），不单独配置。每个来源每轮只执行一次清理，按最久未访问顺序处理全部候选，不限制文件数量。单个文件删除失败会记录错误并继续后面的候选，不会重新选中失败文件。处理期间重新检测磁盘使用率，达到低水位后停止派发和处理剩余候选；已经执行中的文件会完成。候选耗尽后重新读取可用空间，仍高于低水位且无空间增加时告警并返回错误。

文件删除计数不等于释放磁盘空间：被其他进程打开的已删除文件可能仍占空间，其他进程也可能同时写入。日志中的 `available_gain_bytes` 是观测到的可用空间正向差值，不保证由 Strata 删除独占贡献。后续调度继续根据实际空间和本轮结果判断。

各实例每 15 秒直接查询数据库统计，查询结果保留在 Pod 本地供指标抓取使用。读取失败会沿用本实例上次成功值并标记采集失败；通过 `strata_runtime_database_collection_success` 和 `strata_runtime_database_last_success_timestamp_seconds` 判断采集状态与数据是否陈旧。分批审计清理见[维护说明](operations.md#维护批次)。

启用 `query.redact.enabled` 时至少配置一条内置或自定义规则。启用 `archive.schedule.push` 或 `archive.schedule.disk` 时，须填写五字段 cron 表达式或 `@every 1h` 等调度描述符。
