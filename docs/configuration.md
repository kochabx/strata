# 配置参考

[文档导航](README.md) · [项目首页](../README.md)

## 配置

默认使用 Viper 从当前目录、`/etc/strata` 依次查找名为 `config` 的配置文件，支持 YAML、JSON、TOML 等 Viper 格式。建议每个目录只保留一个配置文件，避免同名不同格式造成歧义。`-c` 可指定相对或绝对路径；指定文件不存在时直接返回错误，不再搜索其他文件。

```bash
strata -c config.local.yaml run
```

环境变量覆盖文件值使用 `STRATA_` 前缀，后接配置路径的大写形式，以 `_` 替换 `.`。配置文件中的 `${VAR}` 占位符则直接展开同名环境变量（无前缀要求），变量名须匹配 `[A-Za-z_][A-Za-z0-9_]*`。裸 `$VAR` 和 `${1}` 保留原样，`$${VAR}` 产生字面量 `${VAR}`。来源的 `match.include/exclude`、`display.match/group`、`store.match/group` 及 `query.redact.rules.pattern/replacement` 保留原始正则和模板，支持数字及命名捕获。

```bash
export STRATA_DATABASE_PASSWORD='replace-me'
export STRATA_STORAGE_S3_BUCKET='your-bucket-name'
export STRATA_ARCHIVE_TIMEOUT=2h
```

### 运行模式

| `mode` | 使用的能力 | 默认 CLI `ls` |
| --- | --- | --- |
| `online`（默认） | 本地热读或通过 `cluster.server.discovery.endpoints` 发现 Agent，无 PostgreSQL 和 S3 | `live` |
| `archive` | PostgreSQL 与 S3 归档、调度和查询 | `archived` |
| `hybrid` | 在线与归档能力，启用集群时使用 PostgreSQL 节点租约 | `all` |

已有归档部署应显式设置 `mode: hybrid` 或 `mode: archive`。未使用的已知配置区块可保留，未知字段仍会报错。在线模式下 `push --dry-run` 可预览本地文件。

### 配置分组

| 配置路径 | 职责与主要默认值 |
|---|---|
| `cluster.server.discovery.endpoints` | 在线集群的 Server 和独立查询进程必须配置该列表。接受 `host:port` 或 `dns:///host:port` 列表。DNS 查询展开为多个 Agent 地址，刷新间隔由 `cluster.server.discovery.ttl` 配置，默认 10 秒 |
| `server.http` / `server.openapi` | HTTP 地址 `:8080`，查询期限默认 `60s`，OpenAPI UI 默认开启，路径 `/openapi/`。监听只提供 HTTP，TLS 由前置的网关或反向代理终止 |
| `server.auth` | 唯一的命名令牌入口。`tokens[]` 为 `{name, value, allowedSources, scopes}`，令牌至少 32 字符，`scopes` 取 `api`、`mcp`（为空仅允许 API）。`enabled: true` 时 `/v1/*` 需要 scope 含 `api` 的令牌；令牌显式包含 `mcp` 时挂载 `/mcp` 并要求令牌 |
| `query` | 在线检索与读取：`cache.maxBytes`（纯内存 LRU 帧缓存，默认 256 MiB，0 关闭）、`cache.ttl`（默认 `10m`）、`scanChunkBytes`（单个扫描块的字节上限，默认 256 MiB）、`scanChunkTimeout`（默认 `30s`）、`searchConcurrency`（一页搜索内同时扫描的文件数，0–32，0 或未设置为 4；结果仍按文件顺序返回）、`redact` |
| `query.mcp.maxResultBytes` | MCP 结构化结果预算，默认 128 KiB。显式设置时至少 4 KiB，设为 0 使用默认值 |
| `query.redact` | 默认关闭；启用时至少配置一条内置或自定义规则。仅处理查询显示结果，规则与示例见下文 |
| `cluster.agent` | Agent 的 RPC 监听地址（默认 `:9090`）、广播地址和混合模式租约。心跳默认 10s，租约默认 30s，租约至少为心跳间隔的两倍 |
| `cluster.server` | 查询进程的拨号期限（默认 1s）、单节点超时（默认 5s）与在线发现 |
| `cluster.token` / `cluster.tls` | 启用集群时，客户端和 Agent 共用至少 32 字符的令牌；可选配置 `cluster.tls`（`enabled`、`certFile`、`keyFile`、`caFile`、`serverName`）启用内部 gRPC TLS/mTLS，未启用时传输加密由 Service Mesh 或 WireGuard 提供 |
| `query.readBytesPerSecond` | 本地在线热读限速，适用于 Agent 和直接读取本地文件的命令，0 表示不限速 |
| `storage.s3.bucket` | 归档模式和混合模式必填，在线模式跳过校验 |
| `database` | PostgreSQL 连接（`pgxpool`）；密码必填；支持 `maxConns`、`minConns`、`slowQueryThreshold` 连接池与慢查询阈值配置 |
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

所有命令都会检查完整配置文件的字段名称，未知配置字段都会报错，包括值为空或 `null` 的未知字段。共享配置文件可以供所有命令使用，已知但当前命令不用的字段不会进行业务校验。升级时，将集群令牌迁移到 `cluster.token` 或 `STRATA_CLUSTER_TOKEN`，将 Agent 监听和租约字段放入 `cluster.agent`，将客户端超时和发现设置放入 `cluster.server`。HTTP MCP 令牌统一配置在 `server.auth.tokens`。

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

### 查询脱敏

在 `query.redact` 设置 `enabled: true` 并配置至少一条规则。内置规则包括 `bearer`、`kv_secret`、`aws_key`、`private_key`。自定义规则用 `name` 和 RE2 `pattern`，可按 `sources` 限定范围，再选择 `replacement` 或 `keepPrefix`、`keepSuffix`。脱敏影响查询输出，归档保留原始内容。仅对允许匹配原值的规则开启 `searchable`。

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

省略 `sources[].compression` 或设置为 `0` 时上传原始内容。启用后，归档采用 2 MiB 帧的 seekable zstd，包含 seek table 和行索引。

两个限速器在同一实例内由上传文件共享，不提供跨实例总限速；`0` 表示不限速。`archive.timeout` 从单文件开始压缩上传时计时，包含限速等待，`0` 表示不限制。若限速下所需时间超过超时，会中止本次上传；当前没有整文件自动重试或断点续传。`run` 的后续扫描会重新处理仍满足条件的源文件，手动 `push` 需重新执行。

## 归档任务串行执行

同一归档服务实例按 `source` 隔离并发执行槽：不同来源（例如多块磁盘上的 `DiskTask`）可并行执行，同一来源的任务（或未指定来源的全量任务）保持串行。任务内部仍按 `archive.workers` 并发处理与上传文件。高优先级磁盘压力任务（`Priority: 10`）可抢占同来源可抢占的定时任务（`Preemptible: true`）。

等待期间取消会立即返回，且不会生成 Job。关闭服务时取消等待中的调用和正在执行的任务，最终审计写入受共同的关闭期限约束。`archive.timeout` 从单文件实际上传时开始计算。

## 磁盘回收反馈

磁盘使用率超过高水位后进入压力状态，直到降至低水位才退出。两者之间继续保持压力状态；低水位在内部按高水位减 10 计算（至少为高水位一半），不单独配置。每个来源每轮只执行一次清理，按最久未访问顺序处理全部候选，不限制文件数量。单个文件删除失败会记录错误并继续后面的候选，不会重新选中失败文件。处理期间重新检测磁盘使用率，达到低水位后停止派发和处理剩余候选；已经执行中的文件会完成。候选耗尽后重新读取可用空间，仍高于低水位且无空间增加时告警并返回错误。

文件删除计数不等于释放磁盘空间：被其他进程打开的已删除文件可能仍占空间，其他进程也可能同时写入。日志中的 `available_gain_bytes` 是观测到的可用空间正向差值，不保证由 Strata 删除独占贡献。后续调度继续根据实际空间和本轮结果判断。

各实例每 15 秒直接查询数据库统计，查询结果保留在 Pod 本地供指标抓取使用。读取失败会沿用本实例上次成功值并标记采集失败；通过 `strata_runtime_database_collection_success` 和 `strata_runtime_database_last_success_timestamp_seconds` 判断采集状态与数据是否陈旧。分批审计清理见[维护说明](operations.md#维护批次)。

启用 `query.redact.enabled` 时至少配置一条内置或自定义规则。启用 `archive.schedule.push` 或 `archive.schedule.disk` 时，须填写五字段 cron 表达式或 `@every 1h` 等调度描述符。

## 来源与路径映射

来源 `name` 是全局逻辑命名空间，同一个配置文件内不能重复；多个机器可以使用相同来源名，并配置各自的本地 `path`。同一来源、同一归档名称的文件视为同一个逻辑文件（由 `store` 映射生成，默认使用来源内相对路径），各机器产生的归档都进入这个文件的版本历史。机器 ID 保留生产者信息，并用于每个生产者的归档幂等处理。

每台机器的来源路径必须为绝对路径且互不重叠，`path` 可以指向普通文件或目录。目录来源递归扫描；文件来源只处理该文件，归档相对名称使用文件名。扫描仅发现普通文件（包含空文件），跳过符号链接和特殊文件；显式路径经过边界校验和内部目录别名归一化，避免同一文件重复处理。默认归档名称保留完整相对路径，可通过 `store.group` 映射，不要求文件名包含日期，也不要求第一层目录表示应用。

例如启用 zstd、来源 `logs` 的目录路径为 `/data/log`，文件 `/data/log/myapp/pod/server.log` 保存为 `source=logs`、`name=myapp/pod/server.log`，对象键为 `logs/myapp/pod/<指纹>.server.log.zst`。查重使用数据库字段，不解析对象键。

未配置 `display` 时，默认提取原始相对路径的第一层目录作为展示分组，根目录文件及单文件来源使用来源 `name`；未配置 `store` 时，默认从完整文件路径中去除来源 `path` 前缀。来源为 `logs`、目录路径为 `/data/log` 时，默认效果相当于：

```yaml
# 来源 name 为 logs、path 为 /data/log 时的目录默认效果；两个分组均可省略。
display:
  match: '^([^/]+)/'
  group: '${1}'
store:
  match: '^/data/log/(.*)$'
  group: '${1}'
```

存储、查询、恢复和合并统一使用 `store.group` 生成的归档名称。默认映射去除 `path` 前缀后保留其下目录结构；单文件来源保留文件名，因此默认效果与未引入 `store` 时一致。显式配置的展示或存储规则保持不变。

`display.group` 单独配置时为固定分组；搭配 `display.match` 时，正则匹配来源内完整相对路径（分隔符 `/`），`group` 使用 `$1`、`$2` 或 `${1}` 替换捕获组。例如 `match: '^([^/]+)/([^/]+)/'` 配合 `group: '${1}_${2}'`，将 `nginx/prod/access.log` 分组为 `nginx_prod`。只取第一个匹配的捕获结果，不拼接未匹配的路径部分。

展示规则的正则未匹配或替换结果为空时，分组回退到来源名。`display.match` 必须搭配非空 `group`，非法正则会在加载时拒绝。`display.group` 和 `store.group` 中的数字捕获组不参与环境变量展开；两个字段仍支持 `${ENV_VAR}`，其他字段保持标准 `os.ExpandEnv` 行为。展示分组在归档时保存，不改变相对路径、对象键或恢复路径，也不重写历史记录。

## 默认路径映射示例

对于文件 `/data/log/crm/crm-123/request/app.log`，来源名为 `logs`，省略 `display` 和 `store` 并启用 zstd 时：

| `sources[].path` | 展示分组 | 归档名称（查询使用） | 对象 key |
| --- | --- | --- | --- |
| `/data/log` | `crm` | `crm/crm-123/request/app.log` | `logs/crm/crm-123/request/<指纹>.app.log.zst` |
| `/data/log/crm` | `crm-123` | `crm-123/request/app.log` | `logs/crm-123/request/<指纹>.app.log.zst` |
| `/data/log/crm/crm-123/request/app.log` | `logs` | `app.log` | `logs/<指纹>.app.log.zst` |

恢复路径为 `<output>/<来源名>/<归档名称>`，自动解压后不保留程序添加的指纹和 `.zst` 后缀。未启用压缩时，对象 key 不添加 `.zst`。自定义 `store` 时，表中的归档名称及其派生路径随映射结果变化，展示分组仍按原始相对路径计算。

### 展示分组示例

用 `display.group: backups` 设置固定分组，或用 `display.match: '^([^/]+)/([^/]+)/'` 配合 `display.group: '${1}_${2}'` 将 `nginx/prod/access.log` 映射到 `nginx_prod`。上传筛选由来源的 `match.include` 和 `match.exclude` 控制。

```yaml
# 固定分组
display:
  group: backups
```

```yaml
# 第一层目录：demo/app.log → demo；根目录 app.log → 来源名
display:
  match: '^([^/]+)/'
  group: '$1'
```

```yaml
# 前两层目录：nginx/prod/access.log → nginx_prod
display:
  match: '^([^/]+)/([^/]+)/'
  group: '${1}_${2}'
```

`display.match` 用于提取展示分组；同级 `match.include/exclude` 用于决定文件是否上传，二者互不替代。`sources[].path` 支持绝对目录路径或单个普通文件路径。例如只归档 `/root/test/app.log`：

```yaml
sources:
  - name: logs
    path: /root/test/app.log
```

此时归档名称为 `app.log`，对象键为 `logs/<指纹>.app.log[.zst]`；包含、排除和展示正则均匹配该文件名，恢复到 `<output>/logs/app.log`。目录来源仍保留完整相对路径。

### 存储路径与归档分组

`store` 与 `display` 独立配置。`store.match` 匹配完整的原始文件路径（绝对路径），`store.group` 生成用于存储、查询、恢复和合并的完整相对名称，包含文件名。单文件来源同样匹配完整文件路径。

```yaml
sources:
  - name: logs
    path: /data/log
    display:
      match: '^([^/]+)/'
      group: '$1'
    store:
      match: '^/data/log/([^/]+)/([^/]+)/(.*)$'
      group: '${2}/${1}/${3}'
    compression: 3
```

文件 `/data/log/crm/pod/app.log` 的展示分组为 `crm`，归档名称为 `pod/crm/app.log`，对象键为 `logs/pod/crm/<指纹>.app.log.zst`。查询使用 `--file pod/crm/app.log`，恢复到 `<output>/logs/pod/crm/app.log`。文件指纹仍通过原始文件采样生成，不受名称映射影响；指纹和压缩后缀由程序添加，不写入模板。

对于 `path: /data/log`，只去掉其中第一层目录可以使用 `match: '^/data/log/[^/]+/(.*)$'`、`group: '$1'`。自定义规则不会先裁剪 `path`：例如扫描 `/data/log/crm`，仍可用 `match: '^/data/log/(.*)$'` 保留 `crm` 这一层。仅设置 `store.group` 时使用固定归档名称；省略 `store` 时应用默认映射，自定义正则未匹配时回退到原始相对路径。映射结果必须是非空、安全的相对文件路径，不允许绝对路径、反斜杠或 `..` 路径段。

不同原始文件映射到相同的来源和归档名称时，共享同一版本历史：`latest` 选择最大已提交 ID，`merge` 按现有版本顺序合并。包含/排除规则和 `display` 始终基于原始相对路径；回收操作仍针对原始本地文件，并验证映射名称及指纹。

来源文件或目录统一通过 `sources[].path` 配置。

### 多来源与预览

各来源独立配置筛选、压缩与回收。手动 `push` 跳过 `ready.minAge` 和 `ready.minIdle`，定时扫描检查两项，磁盘压力扫描检查 `minIdle` 并按批次选择文件。排除文件的到期回收独立于上传年龄条件。

用 `strata push --source backups --dry-run -o json` 核对匹配、归档名称、采样指纹、候选对象键与回收条件。预览仅读取本地状态，正式执行会重新验证源文件与远端对象。显式路径必须属于配置中的来源，重叠输入路径会合并。

## 文件筛选规则

保留 `match` 分组，使用 Go 正则表达式匹配来源内的原始相对路径。路径分隔符为 `/`，单文件来源匹配文件名；`store` 映射不会改变筛选输入。

```yaml
sources:
  - name: logs
    path: /root/test
    match:
      include: []
      exclude: []
```

两个列表为空表示不限制文件名，也可省略整个 `match`。不默认排除 `.zst`：它可能就是需要归档的源文件，且程序不会在来源目录生成压缩产物。

只上传 `.log`、排除调试日志的示例：

```yaml
sources:
  - name: logs
    path: /root/test
    match:
      include:
        - '\.log$'
      exclude:
        - '(^|/)debug\.log$'
```

命中任意排除规则即不上传，排除优先于包含；包含列表非空时，至少命中一条包含规则才上传。这些规则是正则，不支持将 `*.log` 当作 glob 通配符使用。排除文件的本地清理由 `retention.excludedMaxAge` 独立控制，默认 `0` 保留。

`match` 决定文件是否参与归档；`display.match` 提取展示分组；`store.match` 映射归档名称，三者职责独立。

## 来源默认值与显式关闭

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `ready.minAge` | `1h` | 定时扫描要求的最小文件年龄；`0` 关闭此年龄限制 |
| `ready.minIdle` | `24h` | 自动扫描要求的最小未修改时长；`0` 关闭此限制 |
| `compression` | `0` | `0` 上传原始内容，`1–22` 指定 zstd 压缩等级 |
| `retention.archivedAction` | `retain` | 保留本地已归档文件 |
| `retention.excludedMaxAge` | `0` | 保留被排除文件 |

例如，关闭自动扫描的年龄限制，同时启用 zstd：

```yaml
sources:
  - name: logs
    path: /root/test
    ready:
      minAge: 0
      minIdle: 0
    compression: 3
```

显式 `0` 不会被默认值覆盖。手动 `push` 及其预览始终跳过这两个年龄条件。

完整配置见[本地示例](../examples/local/README.md)。
