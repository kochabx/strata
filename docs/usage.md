# 归档、查询与恢复

[文档导航](README.md) · [项目首页](../README.md)

## 输出格式

使用 `-o, --output` 指定 `text` 或 `json`，不支持其他格式：

```bash
strata admin jobs list -o text
strata admin jobs show "$JOB_ID" -o json
strata ls --source logs -o json
strata push --source logs --dry-run -o json > preview.jsonl
strata storage probe --source logs -o json > probe.jsonl
```

任务、回收、预览、解冻和存储管理结果默认在终端中格式化展示；管道和重定向自动使用 JSON。`-o text` 可在重定向时保留可读文本。流式结果逐条输出 JSON Lines；列表可能返回 JSON 数组，请按具体命令处理。`ls` 和普通 `push` 默认保留列表、摘要格式，需要 JSON 时显式传入 `-o json`。`ls -o json` 包含分页结果及游标。

命令结果、空结果提示、分页提示和操作摘要由 `internal/output` 统一渲染；业务查询不会用 INFO 日志表示空结果。诊断日志与错误写入 stderr，结果写入 stdout，分页提示写入 stderr。`--debug` 的诊断日志也写入 stderr，不混入 JSON 结果。使用 `go run` 时，命令失败后 Go 工具还会显示 `exit status 1`；日常使用可执行构建后的 `strata`。

`ls` 的“远端”列仅显示最近一次观测，不自动访问对象存储：

| 展示 | 颜色 | 原始状态 | 含义 |
| --- | --- | --- | --- |
| `—` | 灰色 | `unknown` | 尚未检查 |
| `ok` | 绿色 | `available` | 上次检查时存在 |
| `missing` | 红色 | `missing` | 上次检查明确返回不存在 |
| `expired` | 黄色 | `expired` | 对象缺失且已记录的到期时间已过 |

需要刷新状态时运行 `strata storage probe --source logs`。它仅探测存在性，不验证完整内容校验和；`ok` 也不代表冷存储对象已经解冻。JSON 保留原始状态值，`storage check` 检查桶访问与生命周期权限，`storage reconcile` 报告数据库与远端清单差异。

## 命令树

```text
服务命令  run · agent · server · mcp
文件命令  push · pull · ls · search · cat
系统命令  check · storage（status / check / apply / uploads / reconcile / probe / thaw）
          admin（migrate / jobs / reclaim / nodes）
全局选项  -c/--config · -d/--debug · -o/--output · -v/--version · -h/--help
```

## 常用命令

```bash
# 推送已配置来源内的文件或目录；不裁剪来源内的相对路径
strata push /var/log/myapp/app.log
strata push --source logs /data/log/myapp/
strata push --source logs --dry-run

# 列出当前模式可见的文件
strata ls --source logs
strata ls --contains error --range 7d --limit 100
strata ls --source logs --group demo
# 默认随窗口宽度分配列宽，超长字段用 … 截断
strata ls --source logs
# 完整显示长字段，必要时换行
strata ls --source logs --no-truncate
# 导出完整数据，不受终端宽度影响
strata ls --source logs -o json > archives.json

# 拉取每个路径的最新版本，必须指定至少一个筛选条件
strata pull --source logs --range 7d
strata pull --file server.log

# 启动定时扫描、磁盘检测和 HTTP 服务（单机）；集群使用 agent / server
strata run
strata agent
strata server

# 检查部署：配置、数据库、存储权限、机器标识、来源读写、集群令牌
strata check --role agent
strata -v              # 版本、提交与 Go 版本；-o json 输出结构化结果
```

## 在线文件与归档检索

`ls`、`search`、`cat` 统一查询**在线文件**（尚在本地磁盘，含增长中的日志）与**已归档文件**：

```bash
# 在线文件与归档一起列出；内容已归档且大小一致的在线文件只显示归档
strata ls --scope all --source logs
strata ls --scope local --machine "$MACHINE_ID"

# 字面检索，前后 2 行上下文；默认自动跟进续扫游标直到扫完
strata search ERROR -a logs --range 1h -C 2
# RE2 正则；只查归档
strata search -E '^(ERROR|WARN)\b' -a logs --scope archived --range 7d
# 单次请求，JSON 结果包含可用于 --cursor 的 next_cursor
strata search timeout -a logs --range 1d --once -o json
strata search timeout -a logs --range 1d --cursor '<上次的游标>'
# 不给时间窗时，用文件名正则圈定要查的归档
strata search timeout -a logs -m 'app-2026-12-0[1-3]'

# 读取文件：优先在线文件，不存在时回退最新归档
strata cat -a logs -f app.log --tail 200
strata cat --id 42 --from 1000 -n 200
strata cat -a logs -f app.log --location archived

# 在线节点
strata admin nodes
```

- `ls` 默认范围为 online 的 `local`、archive 的 `archived`、hybrid 的 `all`。
- `cat`、连续 `search` 和 `storage reconcile` 的 JSON 输出采用 JSONL。单次 `search --once -o json` 输出一个含 `window`、`files` 和可选 `next_cursor` 的对象。
- 输出采用 grep 风格：`行号:` 为匹配行，`行号-` 为上下文，`--` 分隔不连续片段；`-o json` 输出完整结构。
- 会查到归档时（`--scope` 为默认的 `all` 或 `archived`）必须给时间窗起点（`--range` 或 `--start`）或文件名正则（`-m`），否则报错，避免读遍某个来源的全部历史归档；只给 `--end` 不算。给了 `-m` 时只查归档；只查在线文件用 `--scope local`，不需要时间窗。HTTP 检索规则相同；MCP 的 `search_content` 在 `archive` 和 `hybrid` 模式要求 `since`，见 [MCP 日志查询](mcp.md)。
- 同一页的文件并发扫描（`query.searchConcurrency`，默认 4），结果按文件顺序返回；单次请求内每个文件的扫描受 `query.scanChunkBytes` / `query.scanChunkTimeout` 约束，超出后以游标精确续扫，不遗漏、不重复。
- 结果按 `query.redact` 脱敏：密钥类规则先脱敏再匹配，按原值搜不到；`searchable: true` 的规则（如手机号）可用完整原值按字面量命中，结果显示为 `138****5678` 之类的掩码，正则检索只匹配脱敏后的文本。本地配置模式下 `--raw` 可查看原文（不影响归档与 `pull`）。
- 冷存储归档会在该文件结果中提示先执行 `strata storage thaw`。

### 远程模式

指定 `--server`（或环境变量 `STRATA_SERVER`）时，`ls`、`search`、`cat`、`admin nodes` 通过 `strata server` 的 HTTP API 查询，仅在显式传入 `--config` 时读取本地配置文件；令牌读取环境变量 `STRATA_TOKEN`：

```bash
export STRATA_SERVER=https://strata.example.internal STRATA_TOKEN="$OPS_TOKEN"
strata search ERROR -a logs --range 1h
```

远程模式不支持 `--raw`。本地配置模式下，`run` 角色直接读取本机文件；配置 `cluster.enabled: true` 时，经内网 RPC 读取各在线 Agent。

## 恢复模式与查询条件

恢复模式与解压独立设置，默认 `restore.mode: latest`、`decompress: true`：

| 模式 | 行为与输出 |
| --- | --- |
| `latest` | 每个来源、归档名称跨机器选择匹配范围内 ID 最大的归档版本；ID 由数据库分配，避免机器时钟差影响选择；解压时输出到 `<output>/<source>/<归档名称>`，不下载旧版本、不拼接内容 |
| `merge` | 显式按来源、归档名称合并，按文件创建时间与 ID 正序；解压模式在片段之间按需补换行，适用于文本日志；只有该模式允许拼接 |

`--decompress=false` 保留远端字节；`latest` 使用 `<output>/<source>/<归档名称>`，经过 Strata zstd 压缩的文件追加 `.zst`，`merge` 直接拼接原始字节、不补换行。原文件本来以 `.zst` 结尾且未经过 Strata 压缩时，不会被自动解压。默认模式可以安全恢复二进制文件，不再隐式合并历史版本。

```bash
strata pull --source backups                     # 最新版本
strata pull --source logs --mode merge           # 显式解压合并日志
```

CLI 显式传入的模式、解压选项只覆盖当前请求，不修改服务默认配置。对象键仅用于读取远端内容；本地文件名来自数据库中的来源和归档名称。`store` 映射决定新归档的名称和恢复目录；修改规则不会重写已有记录。

恢复使用每次调用独立的临时目录，数据库按稳定排序键分批读取，每批完成即释放连接，下载预取数量有上限，磁盘写入受可用空间检查约束。遍历以开始时已提交记录的最大 ID 为上界，排除之后的新插入，但不提供并发修复下的事务快照。合并时检查取消信号；每个目标文件完成后原子提交。`restore.existing` 支持 `overwrite`（默认）、`fail`（目标已存在时报错）、`skip`。输出操作受目录边界约束，拒绝通过符号链接写出输出目录。恢复不是整个任务的事务，部分目标失败不回滚已提交的其他目标。`skip` 会在下载前检查目标，避免无效下载，提交时仍检查并发创建的目标。

恢复通过 `restore.workers` 控制每次调用的并发下载数量，并使用有界队列限制待合并文件数量；可通过 `restore.maxTempBytes` 限制单次恢复临时文件总字节数，默认 `0` 不限制。上限累计并发下载、解压和合并中的临时文件，删除或提交后释放额度；不包含已提交目标文件，也不提供跨进程额度协调。`restore.minFreeBytes` 默认 1 GiB，下载与合并均检查实际文件系统可用空间，低于预留值时停止相应写入，保留原有目标；`0` 关闭检查。检查按块执行，不提供跨进程空间预留保证。

归档面向几十 GB 的大文件：指纹仍使用路径、文件属性以及头尾各最多 64 KiB 采样，不计算或保存完整内容校验和，不为指纹额外全量读取源文件。采样指纹不代表完整内容一致性证明。

`ls`、`pull` 与 `storage thaw` 支持：

| 参数 | 用途 |
|---|---|
| `--source/-a` | 来源标识 |
| `--file/-f` | 精确匹配归档名称，可能包含相对路径 |
| `--fingerprint` | 归档指纹 |
| `--group` | 仅用于 `ls`，精确匹配归档时保存的展示分组 |
| `--contains/-k` | 路径包含匹配 |
| `--match/-m` | 路径正则匹配 |
| `--range` | 相对时间，例如 `30m`、`24h`、`7d` |
| `--start` / `--end` | 日期或具体时间；纯日期结束值包含当天 |
| `--limit` | 仅用于 `ls`，每页条数，默认 `1000`；HTTP 和统一文件列表上限为 `1000`，本地纯归档列表可指定更大值 |
| `--cursor` | 仅用于 `ls`，查询下一页；沿用上一页筛选条件 |

`ls --group demo` 按数据库保存的 `display_group` 精确筛选，可与 `--source`、路径和时间条件组合。修改当前展示分组配置不会重算历史记录；翻页时需继续携带相同的 `--group`。

### 列宽与长字段

列表每次输出时读取终端窗口宽度，按中英文、组合 emoji 的实际显示宽度对齐。列宽按内容需要分配，不将短字段强行撑满窗口；路径列使用剩余空间，窗口越宽，可显示的长路径越完整。

| 设置 | 超出可用列宽时的行为 |
| --- | --- |
| 默认 | 表格的长路径用 `…` 截断，空间不足时切换为带标签的分行布局 |
| `ls --no-truncate` | 使用带标签的分行布局，换行保留完整内容 |
| `ls -o json` | 输出完整原始字段，不进行显示截断 |

文本输出在交互终端自动适配色域，管道中默认无色。`NO_COLOR=1` 可关闭颜色，`FORCE_COLOR=1/2/3` 可指定 16 色、256 色或 Truecolor。`-o json` 保留结构化结果，`cat` 的文本模式直接输出日志行。

窗口过窄或来源、分组过长时，自动切换为带标签的分行布局；分行布局换行保留完整字段。截断仅影响 CLI 展示，不修改数据库、对象键或恢复路径。

无法读取终端宽度时使用 `COLUMNS`，否则回退到 80 列。调整窗口后重新执行命令即可按新宽度显示；命令不驻留监听窗口变化，也不处理终端高度。

扫描的 `minIdle` 使用内容修改时间（mtime），元数据修改时间（ctime）单独保存。文件系统不提供创建时间时，新归档记录的创建时间使用 mtime 回退；

时间筛选依据文件自身的时间：从创建到最后写入的区间与窗口有交集即命中（`ls`、`pull`、`storage thaw`、检索一致），例如 0 点创建、写到中午的日志，`--start 10:00 --end 11:00` 会命中；`--range` 不能与 `--start/--end` 同用。`pull` 与 `storage thaw` 不允许无筛选条件执行，也不接受 `--limit` 或 `--cursor`。

逻辑文件由来源和归档名称确定，允许跨机器汇总；归档名称来自 `store.group` 映射或默认的原始相对路径。具体上传的幂等键由机器 ID、来源、归档名称和采样指纹共同确定。归档经过 `pending → uploaded → committed`；只有已提交的记录才参与查询和恢复。数据库租约每 30 秒续期，有效期 2 分钟；租约过期后可由后续归档接管，旧 worker 无法提交元数据。对象键由来源、归档名称、指纹及压缩方式确定；同键上传会覆盖已有对象。

查重读取已保存的对象键，切换压缩配置不会改变历史记录的对象引用。已提交记录的对象缺失时，先上传并更新引用，再允许清理源文件。已持久化为 `uploaded` 的记录可在下次归档时继续提交，无需重新上传；`pending` 状态失败后重试会重新上传相同对象键。

同步 `push` 的扫描、上传、数据库或取消错误返回非零退出码。上传失败、源文件变化或数据库保存失败时保留源文件，不自动删除远端对象；未被元数据引用的对象可通过 `storage reconcile` 核对。进程崩溃后的恢复由下一次扫描或手动 `push` 触发，不会在启动时自动遍历本地路径重放。

### 冷存储解冻

`GLACIER_IR` 可以直接下载；`GLACIER`、`DEEP_ARCHIVE` 以及 Intelligent-Tiering 的归档访问层需要先解冻。解冻是异步操作，`pull` 不会自动发起解冻或等待数小时；未就绪时返回提示，使用相同筛选条件和模式执行 `storage thaw`。

```bash
# 上传类型可设置 storage.s3.storageClass: DEEP_ARCHIVE
strata storage thaw --source backups --days 3 --tier Standard
strata storage thaw --source backups --status
# 状态为 available 或 restored 后下载
strata pull --source backups

# 显式合并时，解冻与下载使用相同模式
strata storage thaw --source logs --mode merge --days 3
strata pull --source logs --mode merge
```

`storage thaw` 默认读取与 `pull` 相同的 `restore.mode`；可用 `--mode latest/merge` 覆盖。默认并发请求数 4，`--workers` 可设为 1–64。结果按完成顺序逐行输出，单对象失败不阻断其他对象。

结果在终端中显示格式化记录；管道、重定向或指定 `-o json` 时逐行输出 JSON，包含归档 ID、来源、名称、对象键、实时存储类型、状态、可用副本到期时间（如有）及错误。状态为 `available`（无需解冻）、`archived`（待申请）、`in-progress`（解冻中）、`restored`（临时副本可用）。单对象失败后继续处理其他对象，最后返回非零退出码；再次执行会跳过已可用或正在解冻的对象，不延长已有副本的保留时间。执行中断后可重新运行；写入结果失败或上下文取消时停止。默认请求总超时为 2 分钟，使用 `--timeout` 调整；这不是解冻等待时长。

`--tier` 支持 `Standard`（默认）、`Bulk`、`Expedited`；Deep Archive 不支持 `Expedited`。`--days` 为正整数，默认 3 天；Intelligent-Tiering 解冻请求不发送保留天数。状态读取对象存储，不在数据库缓存。需要 `s3:GetObject` 和申请解冻时的 `s3:RestoreObject` 权限。

解冻可能产生费用。`GLACIER` 和 `DEEP_ARCHIVE` 的可下载副本会到期，原对象仍保留原存储类型；桶生命周期过期可能早于解冻副本到期。[AWS 解冻 API 说明](https://docs.aws.amazon.com/AmazonS3/latest/API/API_RestoreObject.html)。兼容服务需要支持相应的 HeadObject / RestoreObject 语义。

## 常用操作示例

以下命令假设已配置 `logs` 来源，并完成数据库初始化；路径参数需位于该来源内。

### 从预览到上传

```bash
strata push --source logs --dry-run
strata push --source logs --dry-run -o json > preview.jsonl
strata push --source logs
strata push /data/log/crm/crm-123/request/app.log
```

### 按归档名称和时间查询

```bash
# 精确名称使用 store 映射后的名称
strata ls --source logs --file crm-123/request/app.log
strata ls --source logs --contains request --range 7d
strata ls --source logs --match '\.log$' --start 2026-11-01 --end 2026-11-13
strata ls --source logs --group crm-123 --no-truncate
```

### 分页导出

```bash
strata ls --source logs --limit 100 -o json > page-1.json
# 将第一页返回的游标复制到下一次请求；其余筛选条件保持一致
strata ls --source logs --limit 100 --cursor '<上一页返回的游标>' -o json > page-2.json
```

### 恢复最新版本、合并或保留压缩内容

```bash
strata pull --source logs --file crm-123/request/app.log
strata pull --source logs --contains request --range 7d
strata pull --source logs --file crm-123/request/app.log --mode merge
strata pull --source logs --range 7d --decompress=false
strata pull --source logs --range 7d -o json > restore.jsonl
```

精确名称也可能对应多个历史版本：默认恢复其中最新版本，`merge` 才会合并。若部分文件失败，命令返回非零退出码，已成功恢复的文件保留；检查错误后按相同条件重试。

JSON 恢复失败摘要包含 `complete: false` 和 `error`；成功与跳过数量仍会输出。需要文件与目录同步确认时配置 `restore.durable: true`，具体行为见[恢复持久化](operations.md#恢复持久化)。

## 限制恢复临时空间

```yaml
restore:
  workers: 4
  minFreeBytes: 1GiB
  maxTempBytes: 10GiB
```

```bash
strata -c config.local.yaml pull --source logs --range 7d
```

该配置保留至少 1 GiB 可用空间，并将本次恢复的临时文件限制在 10 GiB。解压时下载的压缩文件与解压输出同时占用额度；合并时还需容纳累计输出及预取片段，应按实际文件规模设置上限。超限直接报错，不等待其他文件释放空间；降低并发或提高上限后可重试。已成功提交的文件保留，失败目标不会替换已有文件。
