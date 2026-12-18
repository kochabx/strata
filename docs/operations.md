# 部署与故障处理

[文档导航](README.md) · [项目首页](../README.md)

## 部署前

1. 备份 PostgreSQL，确保迁移账号有建表、索引和 pg_trgm 权限。
2. 执行 strata admin migrate，初始化归档、任务审计、回收记录表及对应索引。应用启动不隐式修改数据库。
3. Kubernetes 示例使用 strata:local，供本地构建并载入集群；生产环境需替换主容器的镜像引用，使用确定版本或摘要。
4. 准备 Secret，调整数据库地址、TLS、S3 区域及来源目录。Secret 示例中的占位值不能直接用于生产。
5. 检查运行用户能读取来源文件。hostPath 的权限由节点管理。示例显式使用 root 用户并授予 DAC_OVERRIDE，日志卷可写，默认保留源文件。
6. 若启用 archivedAction: delete 或 excludedMaxAge，需同时允许目录写入和可写挂载，并先用 push --dry-run 检查规则。
7. 保持生产者机器标识稳定。DaemonSet 挂载节点 /etc/machine-id，来源名称仍是跨机器共享的逻辑命名空间。

示例位于 examples/kubernetes，提供 ConfigMap、DaemonSet、ClusterIP Service、同命名空间访问的 NetworkPolicy、探针和资源限制。NetworkPolicy 需要网络插件支持；跨命名空间的监控需另加允许规则。HTTP 元数据、指标和 OpenAPI 无内置认证，应只在受控内网暴露；示例关闭 OpenAPI，不提供公网 Ingress。

Kubernetes 示例不自动执行数据库迁移。部署或升级前，请自行使用迁移账号执行 `strata admin migrate`，完成后再启动或更新 DaemonSet；应用可使用独立的低权限数据库账号。

## 多节点运行：各自扫描本地目录

### 部署模型与身份

每个节点运行一个 Agent，只处理本节点来源目录，所有 Agent 连接同一个 PostgreSQL 数据库和 S3 桶。定时归档与磁盘压力检测在各节点独立执行；数据库租约保护同一归档记录的竞争，不负责分发扫描任务。不同节点需要各自执行本地扫描，无需全局归档 Leader 或集中任务队列。

同一节点的同一来源目录应只运行一个扫描 Agent。进程内文件锁不能阻止另一个进程或外部程序修改源文件；归档记录租约也不等于跨进程的来源目录锁。该部署模型不涵盖多个节点扫描同一个共享目录的协调。

机器标识按以下顺序获取，前一项不可读或为空时才尝试下一项：

1. `/etc/machine-id`。
2. `/sys/class/dmi/id/product_uuid`。
3. 主机名。

DaemonSet 已只读挂载宿主机 `/etc/machine-id`；其他容器部署也应挂载节点的稳定标识。部署前核对不同节点的标识不同，克隆机器尤其需要检查；更换 Pod、重启服务时保持同一节点标识稳定。程序尚无集群身份冲突检测和机器标识配置覆盖选项。变更标识会形成新的归档幂等身份，可能重复上传；历史回收记录仍要求原机器标识，不应通过修改标识绕过回收限制。

来源名称在多个节点之间可以相同，但恢复归组规则需要提前确定：

| 身份或操作 | 当前范围 |
| --- | --- |
| 上传查重与数据库租约 | 机器标识、来源名、归档名称和快速指纹共同确定 |
| `ls`、`search`、`cat` 与 HTTP / MCP 查询 | 不默认限定本机；可用 `--machine` / `machine_id` 限定产生文件的节点 |
| `pull --mode latest` | 按来源名与归档名称跨机器归组，每组选择已提交记录 ID 最大的版本 |
| `pull --mode merge` | 按来源名与归档名称跨机器归组合并，可能包含不同节点的文件 |
| `admin jobs list`、`admin reclaim list` | 默认汇总数据库记录，可通过 `--machine` 限定生产者 |
| `admin reclaim retry` | 必须在原机器执行，并按当前来源规则重新验证本地文件 |

例如，节点 A 和 B 都使用来源 `logs`，且文件都叫 `app.log`，两份文件可分别归档，但恢复时属于同一个逻辑文件。需要独立恢复时，为节点配置不同来源名，或通过 `store` 生成可区分的归档名称；`pull` 仍按来源名与归档名称跨机器归组，查询可用 `--machine` 区分。

### 容量与负载

`archive.workers`、缓冲区及读写限速在单实例内生效。扩容节点后，应同时评估数据库连接、元数据写入、S3 请求和网络带宽；配置相同上传限速的 N 个实例，其集群限速额度约为单实例的 N 倍，实际吞吐仍受磁盘、压缩和远端服务限制。

数据库连接池直接使用当前 kit 版本的默认配置，不提供项目级连接池配置项：每实例最多 100 个打开连接、10 个空闲连接，连接最长使用 1 小时、空闲 10 分钟。连接按需建立，并非启动时立即建立全部连接；容量规划应包含所有 Agent、CLI、迁移和其他应用。

### HTTP 查询与监控

v2 中查询由无状态的 `strata server` Deployment 提供，Agent 只暴露监控端口与内网 RPC。Server Service 可以负载均衡只读查询。`GET /v1/status?job_id={id}` 优先读所在实例的内存快照，未命中时读取共享数据库中的任务审计。其他节点通常看到每 30 秒持久化一次的执行中进度；审计写入失败时可能更旧或暂时不可查。`stale` 表示超过 2 分钟未更新，不直接证明失败。需要最新内存进度时访问任务所在 Pod。

`/ready` 检查当前实例的来源路径和数据库状态。Prometheus 应通过 Pod/端点发现逐个抓取 `/metrics`，不要只抓取会随机路由的 Service 地址；保留 `instance`、Pod 或节点标签，以区分各进程计数器和重启。

| 指标 | 范围与汇总方式 |
| --- | --- |
| 归档任务、扫描、上传、失败和审计写失败计数 | 当前进程；按实例查看，集群速率使用各实例 `rate` 后求和 |
| 最近归档成功时间、来源卷最小可用空间 | 当前实例；按节点告警，不用求和判断节点健康 |
| `strata_pending_archives`、`strata_uploaded_uncommitted_archives`、`strata_expired_archive_leases`、`strata_reclaim_backlog` | 共享数据库全库范围；各实例重复采集，不能求和，使用固定代表实例或同一数据库实例间的 `max` 观察 |
| `strata_runtime_disk_*`、`strata_runtime_database_*` | 各实例采集任务的状态与时间，应按实例判断陈旧数据和依赖故障 |

使用 `max` 时仍需检查采集状态与成功时间，排除陈旧快照；它不能保证事务一致性，也不能减少数据库查询。每个实例每 15 秒采集磁盘并直接执行一次数据库统计查询，查询结果保留在本地供抓取使用。聚合查询同时统计未提交归档和回收积压；`idx_archives_runtime` 覆盖活跃归档字段，避免反复扫描已提交历史。各节点仍会重复执行统计，扩大规模前应评估查询和连接负载；若监控多套数据库，需用抓取标签区分后再聚合。

## AWS S3 与 IAM 授权

以下示例适用于已创建的 AWS S3 通用桶。为 Strata 创建仅访问指定桶的自定义策略，无需绑定 `AmazonS3FullAccess`。将所有 `YOUR_BUCKET_NAME` 替换为 `storage.s3.bucket`，桶权限使用桶 ARN，对象权限使用带 `/*` 的对象 ARN。日常运行身份与存储管理身份可以分别授权。

### 日常运行策略

创建名为 `StrataRuntimeS3` 的 IAM 策略：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "BucketAccess",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME"
    },
    {
      "Sid": "ArchiveObjects",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:PutObjectTagging",
        "s3:GetObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME/*"
    }
  ]
}
```

| 权限 | 用途 |
| --- | --- |
| `s3:ListBucket` | 桶访问检查、列举对象；让不存在对象的 HEAD 请求返回明确的 404，而非因缺少列举权限返回 403 |
| `s3:PutObject` | 上传归档，包括创建、上传和完成分片上传 |
| `s3:PutObjectTagging` | 上传时附加 Strata 标签；即使 `expirationDays: 0` 也需要 |
| `s3:GetObject` | 下载恢复、HEAD 存在性检查、`storage probe` |
| `s3:AbortMultipartUpload` | 上传失败时清理未完成的分片，也用于显式终止上传 |

`HeadObject` 对应 `s3:GetObject`，IAM 中没有 `s3:HeadObject`。当前生产业务流程未调用存储层的对象删除方法，无需授予 `s3:DeleteObject`；本地源文件回收不需要该权限。S3 生命周期到期删除也不依赖运行身份的对象删除权限。

### 按功能追加的管理策略

需要以下功能时，可创建 `StrataStorageAdminS3` 策略并绑定给运维身份。该策略与日常运行策略配合使用；不使用的功能可以删除对应权限。

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "StorageAdministration",
      "Effect": "Allow",
      "Action": [
        "s3:GetLifecycleConfiguration",
        "s3:PutLifecycleConfiguration",
        "s3:ListBucketMultipartUploads"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME"
    },
    {
      "Sid": "InspectAndThawObjects",
      "Effect": "Allow",
      "Action": [
        "s3:GetObjectTagging",
        "s3:RestoreObject"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME/*"
    }
  ]
}
```

| 功能 | 在日常运行策略基础上追加的权限 |
| --- | --- |
| `storage status`、`storage check` | `s3:GetLifecycleConfiguration` |
| `storage apply --dry-run` | `s3:GetLifecycleConfiguration` |
| `storage apply` 实际更新规则 | `s3:GetLifecycleConfiguration`、`s3:PutLifecycleConfiguration` |
| `storage uploads list`、按条件批量清理上传 | `s3:ListBucketMultipartUploads`；终止操作还使用基础策略中的 `s3:AbortMultipartUpload` |
| `storage reconcile` | `s3:GetObjectTagging`；列举对象使用基础策略中的 `s3:ListBucket` |
| `storage thaw` 申请解冻 | `s3:RestoreObject`；仅查询解冻状态使用基础策略中的 `s3:GetObject` |

`expirationDays: 0` 时，`storage apply` 不读写桶生命周期；`storage status` 和 `storage check` 仍会读取生命周期。`ONEZONE_IA` 等可直接读取的存储类别无需解冻。

`storage check` 仅检查桶访问和生命周期读取，不会通过写入测试权限。检查通过不代表上传、下载、标签、解冻或 KMS 权限全部有效。

### SSE-KMS 加密权限

如果设置了 `kmsKeyID`，或桶默认加密使用 SSE-KMS，还需按实际使用的密钥追加下列声明，并确保密钥策略允许该身份使用密钥。将区域、账号和密钥 ID 替换为实际值。使用 SSE-S3 时不需要这些权限。

```json
{
  "Effect": "Allow",
  "Action": [
    "kms:GenerateDataKey",
    "kms:Decrypt"
  ],
  "Resource": "arn:aws:kms:REGION:ACCOUNT_ID:key/KEY_ID"
}
```

`kms:GenerateDataKey` 用于加密上传，`kms:Decrypt` 用于读取以及 KMS 加密的分片上传流程。

### 创建 IAM 用户与配置凭证

1. 在 IAM 的“策略”中选择“创建策略”，切换到 JSON，保存日常运行策略 `StrataRuntimeS3`。
2. 创建程序专用用户，例如 `strata-service`，无需启用 AWS 管理控制台登录。
3. 将 `StrataRuntimeS3` 绑定给该用户。需要管理功能时，另行创建并绑定管理策略，或将其绑定给独立运维身份。
4. 为用户创建访问密钥，通过环境变量或 AWS 共享凭证文件提供给程序，不要将真实密钥提交到仓库。

```bash
export AWS_ACCESS_KEY_ID='YOUR_ACCESS_KEY_ID'
export AWS_SECRET_ACCESS_KEY='YOUR_SECRET_ACCESS_KEY'
strata -c config.yaml storage check
```

`config.yaml` 中的 `accessKey`、`secretKey` 留空时，程序使用 AWS SDK 默认凭证链，支持环境变量、共享凭证文件和运行环境提供的角色凭证。使用临时凭证时，同时提供 `AWS_SESSION_TOKEN`。在支持角色的 AWS 运行环境中，优先将策略绑定给工作负载角色，无需创建长期访问密钥。

以上策略假设用户与桶位于同一账号，且没有其他策略阻止访问。跨账号访问还需要桶策略授权；显式拒绝、权限边界或组织 SCP 也可能限制访问。

权限名称与 API 的对应关系参见 [AWS S3 API 所需权限](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html)，IAM 授权机制参见 [S3 如何与 IAM 配合使用](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security_iam_service-with-iam.html)。

## 数据库迁移与索引

```bash
strata -c config.local.yaml admin migrate
```

`internal/storage/postgres/schema.sql` 定义数据库基线。`strata admin migrate` 通过 advisory lock 串行执行未应用的迁移，并在同一事务中写入 `strata_schema_migrations`。失败会回滚本次调用的变更。应用启动不会自动修改数据库。

显式命名的 CHECK 约束采用 `<表名>_<字段名>_check`，保留约束类型后缀，例如：

```sql
CONSTRAINT archives_state_check
    CHECK (state IN ('pending', 'uploaded', 'committed'))
```

`archives_state_check` 是约束名称，`state` 是字段名称；不将约束简写为 `archives_state`。索引名称沿用 `schema.sql` 中的定义。

初始化完成后的主要索引：

| 表 | 索引与用途 |
| --- | --- |
| `archives` | `idx_archives_identity`：机器、来源、路径、指纹的唯一约束 |
| `archives` | `idx_archives_source_birth_id`、`idx_archives_birth_id`、`idx_archives_name_birth_id`、`idx_archives_fingerprint_birth_id`：筛选、排序与分页 |
| `archives` | `idx_archives_latest`：直接选择每个逻辑文件的最新版本；`idx_archives_restore`：按顺序遍历归档版本；`idx_archives_recovery`：未提交归档租约回收 |
| `archives` | `idx_archives_object_key`：对象键查询；`idx_archives_name_trgm`：路径模糊查询；`idx_archives_runtime`：未提交归档统计的覆盖索引 |
| `archives` | `archives_committed_source_window`、`archives_committed_window` 用于时间窗口筛选，`archives_committed_latest_size` 用于在线与归档列表批量去重（迁移 v3） |
| `archive_jobs` | `archive_jobs_machine_updated`：按机器查询最近任务；`archive_jobs_prune`：终态任务按时间分批清理 |
| `reclaim_records` | `reclaim_records_retry`：归档回收重试候选；`reclaim_records_updated`：按更新时间查询；`reclaim_records_prune`：可清理记录分批处理 |

使用同一数据库、同一 schema 检查实际状态：

```sql
SELECT current_database(), current_schema();

SELECT tablename, indexname, indexdef
FROM pg_indexes
WHERE schemaname = current_schema()
ORDER BY tablename, indexname;

SELECT column_name, data_type, column_default
FROM information_schema.columns
WHERE table_schema = current_schema()
  AND table_name IN ('archives', 'archive_jobs', 'reclaim_records')
ORDER BY table_name, ordinal_position;

SELECT c.relname AS table_name,
       con.conname AS constraint_name,
       pg_get_constraintdef(con.oid) AS definition
FROM pg_constraint AS con
JOIN pg_class AS c ON c.oid = con.conrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema()
  AND c.relname IN ('archives', 'archive_jobs', 'reclaim_records')
ORDER BY c.relname, con.conname;
```

若出现缺少表、列或索引，先确认连接的数据库和 schema，再对照 `schema.sql` 检查实际结构。初始化命令只创建当前结构，不转换已有的不一致结构。

## 常见错误

| 现象 | 排查方向 |
| --- | --- |
| `no EC2 IMDS role found`、`failed to refresh cached credentials` | 未取得有效 S3 凭证；检查显式 accessKey/secretKey，或进程使用的 AWS 默认凭证链。AWS 外的兼容存储还需核对 endpoint、region 和 pathStyle |
| `storage probe` 提示缺少过滤条件 | 使用 `strata storage probe --source logs`，或其他归档筛选条件 |
| `reconcile` 输出 `complete: false` | 核对未完成，结合 stderr 排查凭证、权限、网络、超时或临时磁盘；零计数不证明桶为空 |
| `ls` 远端显示 `—` | 尚未记录远端观测；使用带过滤条件的 `storage probe` 刷新 |
| 结果 `warnings` 含 `Unauthenticated` | Agent 与 Server 的 `cluster.token` 不一致 |
| 结果 `warnings` 含 `Unavailable` / 冷却提示 | Agent 未监听 `cluster.agent.address`、`advertiseUrl` 不是 Server 可达的 `host:port`，或 NetworkPolicy 拦截；`strata check --role server` 会逐个拨号在线节点 |
| 缺少表、列或约束 | 检查实际 schema 与 schema.sql；参见上面的数据库检查 SQL |

`reconcile` 是只读核对，重新运行前先解决依赖错误。`probe` 会保存远端观测；403、网络错误和超时不会作为对象缺失写入。探测与核对都不删除源文件或远端对象。

## 健康与监控

- /health：进程存活，不依赖数据库或 S3。依赖故障不触发存活探针重启。
- /ready：直接检查数据库运行所需表和字段及来源路径存在且为普通文件或目录；不证明 S3 上传凭证或 KMS 权限有效。
- /metrics：Prometheus 格式，包含 Go/进程指标、归档统计、审计写失败、未提交归档、过期租约、回收积压和来源卷最小可用空间。

source="" 表示未显式选择单一来源的任务（也可能使用路径筛选），其他 source 标签表示针对该来源执行的任务；不是每个文件的业务标签。进程计数器与最后成功时间在重启后归零。没有文件路径、对象键或 UUID 指标标签。strata_runtime_disk_collection_success=0 或 strata_runtime_database_collection_success=0 表示对应依赖尚未成功或最近采集失败；失败组保留上次成功值，其他组独立刷新。多节点指标范围与聚合方式见[多节点运行说明](#多节点运行各自扫描本地目录)。

建议针对审计写失败、持续归档失败、回收失败和积压、过期租约、磁盘空间不足、就绪失败，以及长时间没有预期归档成功任务设置告警。

## 回收审计与重试

    strata admin jobs list --limit 100
    strata admin jobs show <任务ID>
    strata admin reclaim list --retryable
    strata admin reclaim retry --dry-run --limit 100
    strata admin reclaim retry --limit 100
    strata admin reclaim retry --id <回收记录ID>
    strata admin jobs prune --older-than 720h

任务开始前和结束后保存摘要，执行中每 30 秒更新心跳。历史任务可跨进程和机器查询；未结束任务超过 2 分钟没有心跳时标记 stale，不能据此断言任务已经失败。

归档后的删除先写入回收意图。意图保存失败则保留源文件；删除后结果保存失败则留下可重试意图，下一次重试会把已不存在的文件记录为 missing。重试只在原机器执行，遵守数据库租约与指数退避（1 分钟起，封顶 1024 分钟），重新验证当前规则、路径、采样指纹、已提交引用以及远端对象存在性。变化文件不删除，不计算全文件校验和。

排除文件的异常回收结果单独持久化，但不进入归档回收重试队列；下一次扫描按当前 excludedMaxAge 再判断。成功或保留的排除文件只保存任务汇总。

重试由显式命令触发，没有后台无限重试。归档扫描仍可通过幂等检查重新清理。admin jobs prune 仅删除旧的终态任务及已结束回收记录，保留待重试的归档清理；最短保留期为 24 小时。

## 对象生命周期与核对

所有上传都需要 s3:PutObjectTagging 权限。所有新对象带 strata-owner=strata，仅启用生命周期时额外带 strata-expire=true。storage apply 将本项目的过期规则调整到过期资格标签；执行前用 --dry-run 查看。现有规则与对象标签不自动重写。

    strata storage probe --source files --timeout 10m
    strata ls --source files
    strata storage reconcile --prefix files/ --timeout 30m > reconcile.jsonl

probe 通过 HEAD 检查所有匹配的已提交归档，保存观测时间和 S3 返回的生命周期到期时间。available 仅代表对象存在，不代表无需解冻；missing 代表明确的 404；如果对象缺失且之前记录的到期时间已过，则标记 expired。这是依据到期时间的分类，不证明删除一定由生命周期触发。403、超时或其他错误不标记缺失。对象引用或观测时间已变化时拒绝旧观测覆盖。ls 和 HTTP 展示最后观测值，不隐式执行远端请求。

reconcile 是只读核对，不更新可用性或删除对象。清单先写入临时目录，按 2048 个键分块排序、最多 16 路合并；内存保存当前块和排序文件索引，不保留全部对象键。临时磁盘容量随核对范围增长，可通过 `--temp-dir` 指定父目录（未指定时遵循 TMPDIR）。默认最低剩余空间为 1 GiB、临时文件总量上限为 10 GiB；通过 `--min-free-bytes`、`--max-temp-bytes` 调整，0 关闭对应限制。预算包含归并输入和输出，超限停止核对，摘要 `tempPeakBytes` 报告临时文件峰值字节数。示例 /tmp 配额需按对象规模调整。正常结束会清理临时目录，强制终止可能留下临时文件。

CLI 在终端中格式化显示差异，管道、重定向或 `-o json` 时逐行输出 JSON 事件，末尾输出汇总；汇总每种差异最多保留 100 个示例并提供总数。只有 complete=true 才表示完整核对。即使完整，它也不是事务快照；任何结果都不能直接作为自动删除指令。

## 拉取结果输出

`strata pull` 在每个文件实际提交成功后输出恢复路径，跳过已有文件时输出路径及跳过原因。成功后默认输出恢复文件数、跳过文件数、输出目录和耗时；未匹配到可恢复归档时明确提示。计数以实际提交的输出文件为准，`merge` 模式将多个历史版本合并为一个输出文件时计为一个恢复文件，`existing: skip` 跳过的已有文件单独计数。恢复失败仍返回错误和非零退出码，并输出“恢复未完成”摘要；此前已成功提交的文件仍会显示。失败 JSON 摘要保留计数，并包含 `complete: false` 和 `error`。`-o json` 逐行输出文件结果，最后输出汇总对象。

```bash
strata pull -f 1.txt
# 已恢复： downloads/logs/1.txt
# OK 恢复完成：恢复 1 个文件，跳过 0 个文件；输出目录：downloads；耗时：250 ms

strata pull -f 1.txt -o json
# {"path":"downloads/logs/1.txt","outcome":"restored"}
# {"restored":1,"skipped":0,"output":"downloads","mode":"latest","elapsedMs":250}
```

## 查询与终端展示

```bash
# 来源与已保存的展示分组联合筛选
strata ls --source logs --group demo

# 默认按当前窗口宽度分配列宽并截断长字段
strata ls --source logs

# 排查完整路径；宽度不足时换行
strata ls --source logs --no-truncate

# 导出完整分页结果，包含下一页游标
strata ls --source logs --group demo -o json > archives.json
```

`--group` 仅用于 `ls`，精确匹配数据库中的 `display_group`。分组在归档时保存，修改展示正则不会重算历史数据；分页时沿用相同来源、分组和其他筛选条件。空列表不代表本地没有文件，只代表数据库没有符合条件的已提交归档。

默认按窗口宽度截断长字段。窗口变宽时允许长字段显示更多内容；短字段仍紧凑排列，不填满窗口。窄窗口自动分行，`--no-truncate` 保留完整字段；JSON 不截断。重定向文本时可用 `COLUMNS=120 strata ls -o text` 指定回退宽度。

手动 `push` 和 `push --dry-run` 使用 `on-demand` 模式，跳过 `ready.minAge/minIdle`，但仍执行来源匹配、压缩与保留策略。定时扫描检查两种年龄条件；磁盘压力扫描检查 `minIdle`。不要将手动预览的候选列表当作定时扫描在同一时刻的候选列表。

## 本地集成验证

执行以下命令会通过 `examples/services/compose.yaml` 启动独立的 Compose 项目，等待就绪，运行全部测试（含 race），并在结束时清理容器和测试卷：

```sh
make test-integration
```

需要使用自行准备的专用测试服务时，同时设置以下两个变量，再执行同一命令；脚本不会管理这些外部服务：

```sh
export STRATA_TEST_POSTGRES_DSN='host=127.0.0.1 port=55439 user=postgres password=strata-test-only dbname=strata_test sslmode=disable'
export STRATA_TEST_S3_ENDPOINT=http://127.0.0.1:58333
make test-integration
```

普通 `make test` 不要求外部服务，会跳过未配置的集成测试。`make test-integration` 设置严格集成模式，缺少任一服务配置会失败。CI 执行 `make check` 和 `make test-integration`。

测试使用专用数据库、独立 schema 和随机测试桶，并清理自身资源。S3 测试凭证仅用于隔离的兼容服务。覆盖真实上传、标签、下载、404、取消/读取失败及服务重建后回收重试。冷归档异步状态、期限和错误通过 SDK 响应测试验证，不向真实云端发起收费解冻请求。

生产应定期演练 PostgreSQL 备份恢复，以及实际下载代表性文件。数据库结构不提供版本升级或降级脚本。

## 数据库与对象标识

数据库业务表为 `archives`、`archive_jobs` 和 `reclaim_records`。首次部署使用独立数据库或 schema，执行 `strata admin migrate` 创建当前结构；升级已有数据库时，执行同一命令应用新增的迁移版本。

上传对象使用 `strata-owner=strata`，需要生命周期过期时添加 `strata-expire=true`，生命周期规则 ID 为 `strata-expiration`。下载使用数据库保存的对象键；核对通过对象标签识别没有数据库引用的 Strata 对象。

## 查询期限与监控隔离

`server.http.queryTimeout` 默认 60 秒，0 使用默认值，负数无效。期限应用于 `/v1/` 查询，通过 context 传递给数据库；超时返回 HTTP 504。正则表达式最多 1024 字节，其他筛选字段最多 4096 字节，游标仍受 256 字符限制。无效 PostgreSQL 正则返回 400，数据库故障仍返回 500。

磁盘和数据库分别启动采集任务，每 15 秒刷新一次，互不等待；失败时仅保留该依赖上次成功值。每组提供 `strata_runtime_disk_*`、`strata_runtime_database_*` 下的 `collection_success`、`collection_timestamp_seconds` 和 `last_success_timestamp_seconds`。判断故障来源或陈旧数据时分别查看对应分组的成功状态和采集时间。

## 恢复持久化

`restore.durable: true` 在原子提交前同步输出文件，提交后同步目标目录、各级父目录及临时目录；新建输出目录时也同步其父目录。覆盖、跳过策略的首次提交、直接下载、解压与合并均使用该流程。默认关闭，以保留原有吞吐；启用后会增加同步磁盘写入的开销。需要文件系统与存储设备正确支持同步语义，不提供整个恢复任务的事务保证。同步失败返回错误；若错误发生在原子提交后，目标文件可能已经可见，但尚未获得持久化确认，应检查后重试。

对账数据库清单按 ID 分批读取，每批 256 条，处理回调前释放数据库连接。开始时固定最大 ID，排除后续新增记录；并发修复仍可能改变清单，它不是事务快照。

## 来源路径与归档名称

`display` 默认按 `match: '^([^/]+)/'`、`group: '${1}'` 提取相对路径第一层目录，根目录文件及单文件来源回退到来源名；`store` 默认从完整文件路径去除来源 `path` 前缀，保留其下目录和文件名；单文件来源使用文件名。存储、查询、恢复和合并始终使用 `store` 生成的归档名称，默认保留来源内目录结构。自定义规则不被默认值覆盖。

`sources[].path` 可以是绝对目录路径或单个普通文件路径，自定义 `store.match` 匹配完整原始文件路径，不预先裁剪 `path`，`store.group` 映射为归档名称；`ls`、`pull`、`storage thaw`、`storage probe` 的名称筛选和恢复合并均使用该名称。未配置时使用默认映射，自定义正则未匹配时回退到原始相对名称。对象键由程序为映射后的文件名添加指纹和压缩后缀。

多个文件映射到同一个归档名称，会进入同一个逻辑文件的版本历史；修改映射会影响后续归档的名称，不重写数据库已有记录。回收审计同时保留原始本地文件路径，重试时重新验证映射名称、指纹和已提交对象引用。

完整配置与路径对照示例见 [来源路径对照示例](sources.md#默认路径映射示例)。排查名称问题时先执行 `strata push --source logs --dry-run -o json`，核对原始路径、展示分组、归档名称和对象键，再使用归档名称查询或恢复。

## 归档执行与磁盘停滞告警

每个归档服务实例同一时刻执行一个 Job，其他调用可取消等待。归档运行结果通过 Job 审计和现有的来源维度归档指标观察。

磁盘回收在压力仍存在时未观察到可用空间增加，会记录停滞告警日志并返回明确错误，应检查删除权限、保留策略及已删除但仍打开的文件。日志中的可用空间增量不能直接当作删除字节计数。

归档服务的所有最终任务写入共用 `archive.shutdownTimeout`（默认 30 秒）与外层关闭期限中较短的期限。数据库异常时，关闭可能来不及保存全部最终状态，记录仍可能显示 pending/running，应结合 stale 和实例存活状态排查。

## 维护批次

`admin jobs prune` 每次最多删除 500 条记录，每批独立提交；跳过其他事务锁定的记录。取消后已经完成的批次保留，后续可重跑处理剩余或之前被锁定的记录；pending/running 任务与需要重试的归档回收记录按原有规则保留。

新增统计和清理索引通过 `strata admin migrate` 初始化；指标采集只查询业务表，不创建或写入缓存表。数据库结构仍由显式初始化管理，未完成初始化时就绪检查会报错。
