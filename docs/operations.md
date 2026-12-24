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

示例位于 examples/kubernetes，提供 ConfigMap、DaemonSet、ClusterIP Service、同命名空间访问的 NetworkPolicy、探针和资源限制。NetworkPolicy 需要网络插件支持；跨命名空间的监控需另加允许规则。`/v1/*` 可通过 `server.auth` 启用 Bearer 认证，`/mcp` 始终要求配置独立 MCP Bearer 令牌，`/health`、`/ready`、`/metrics` 与 OpenAPI 保持公开；示例关闭 OpenAPI，不提供公网 Ingress。

Kubernetes 示例不自动执行数据库迁移。部署或升级前，请自行使用迁移账号执行 `strata admin migrate`，完成后再启动或更新 DaemonSet；应用可使用独立的低权限数据库账号。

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

`internal/storage/postgres/schema.sql` 定义数据库幂等基线。`strata admin migrate` 通过 advisory lock 在事务内直接执行基线 SQL 并校验表与字段；失败会回滚本次调用的变更。应用启动不会自动修改数据库。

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

## 恢复持久化

`restore.durable: true` 在原子提交前同步输出文件，提交后同步目标目录、各级父目录及临时目录；新建输出目录时也同步其父目录。覆盖、跳过策略的首次提交、直接下载、解压与合并均使用该流程。默认关闭，以保留原有吞吐；启用后会增加同步磁盘写入的开销。需要文件系统与存储设备正确支持同步语义，不提供整个恢复任务的事务保证。同步失败返回错误；若错误发生在原子提交后，目标文件可能已经可见，但尚未获得持久化确认，应检查后重试。

对账数据库清单按 ID 分批读取，每批 256 条，处理回调前释放数据库连接。开始时固定最大 ID，排除后续新增记录；并发修复仍可能改变清单，它不是事务快照。

## 归档执行与磁盘停滞告警

每个归档服务实例同一时刻执行一个 Job，其他调用可取消等待。归档运行结果通过 Job 审计和现有的来源维度归档指标观察。

磁盘回收在压力仍存在时未观察到可用空间增加，会记录停滞告警日志并返回明确错误，应检查删除权限、保留策略及已删除但仍打开的文件。日志中的可用空间增量不能直接当作删除字节计数。

归档服务的所有最终任务写入共用 `archive.shutdownTimeout`（默认 30 秒）与外层关闭期限中较短的期限。数据库异常时，关闭可能来不及保存全部最终状态，记录仍可能显示 pending/running，应结合 stale 和实例存活状态排查。

## 维护批次

`admin jobs prune` 每次最多删除 500 条记录，每批独立提交；跳过其他事务锁定的记录。取消后已经完成的批次保留，后续可重跑处理剩余或之前被锁定的记录；pending/running 任务与需要重试的归档回收记录按原有规则保留。

新增统计和清理索引通过 `strata admin migrate` 初始化；指标采集只查询业务表，不创建或写入缓存表。数据库结构仍由显式初始化管理，未完成初始化时就绪检查会报错。

## 部署

### 运行角色

| 命令 | `online` | `archive` | `hybrid` |
| --- | --- | --- | --- |
| `run` | 本机热读、HTTP 和可选 MCP | 归档、调度、归档查询 | 本机热读、归档、调度和查询 |
| `agent` | gRPC 热读和监控，须启用集群 | 归档、调度和监控 | 归档和监控，启用集群时提供 gRPC 热读并续约 |
| `server` | 通过配置端点发现 Agent 并提供查询 | 查询归档 | 查询归档，启用集群时按数据库租约发现 Agent |

使用归档前执行 `strata admin migrate`。用 `strata check --role` 检查目标角色的依赖。

### 在线多节点部署

[本地 Agent/Server 示例](../examples/local/README.md#agent-和-server)提供完整的角色配置、共享令牌及验证命令。部署到不同主机时，设置 Agent 的 `cluster.agent.address`，并将查询端点换成 Server 可达的地址。

```yaml
cluster:
  enabled: true
  token: ${CLUSTER_TOKEN}
  server:
    discovery:
      endpoints:
        - "10.0.0.5:9090"
        - "dns:///strata-agent-headless.default.svc:9090"
      ttl: 10s
```

静态地址和 Kubernetes Headless Service 地址可混用。Server 用 `AgentService.Info` 验证节点，按 `ttl` 刷新。纯在线部署无需数据库租约。

### 机器标识

不同节点必须具有不同且重启后稳定的机器标识。程序依次尝试 `/etc/machine-id`、`/sys/class/dmi/id/product_uuid`、主机名；DaemonSet 已只读挂载宿主机 `/etc/machine-id`。克隆节点需确认机器标识没有被复用。

归档幂等身份包含机器标识，不同节点的同名文件可以分别归档；`ls`、`search`、`cat` 与 HTTP / MCP 均可用 `--machine` / `machine_id` 限定节点，`pull` 仍按来源名与归档名称跨机器归组。

并发数与读写限速均按实例生效。Prometheus 应发现各 Pod 并逐个抓取；数据库积压属于全库指标，多副本值不能直接相加。

### Kubernetes

Helm Chart 默认部署 hybrid 集群。Agent DaemonSet 用共享 PostgreSQL 注册租约，Server Deployment 据此发现节点。安装及配置见 [Helm 指南](../charts/README.md)。

直接使用清单时，从 [Secret 模板](../examples/kubernetes/secret.example.yaml) 创建本地副本，填写凭证和令牌后应用。完成数据库迁移，按节点实际路径调整挂载，再应用 [Agent 清单](../examples/kubernetes/agent.yaml) 和 [Server 清单](../examples/kubernetes/server.yaml)。可用 `kubectl port-forward svc/strata 8080:8080` 验证查询。

```bash
# 在另一个终端执行，API_TOKEN 为 Secret 中的 API 令牌。
export STRATA_SERVER=http://127.0.0.1:8080
export STRATA_TOKEN="$API_TOKEN"
strata admin nodes
strata search ERROR -a files --range 1h
```

### Docker

```bash
docker build -t strata:latest .
docker run -d \
  --env DATABASE_PASSWORD \
  --env AWS_ACCESS_KEY_ID \
  --env AWS_SECRET_ACCESS_KEY \
  -v "$PWD/config.local.yaml:/app/config.yaml:ro" \
  -v /etc/machine-id:/etc/machine-id:ro \
  -v /var/log/myapp:/var/log/myapp \
  -p 8080:8080 \
  strata:latest run
```

运行前执行 `strata admin migrate` 初始化数据库。容器中的 `sources[].path` 应与文件挂载路径一致；程序运行用户需有读取权限，启用本地删除时还需有父目录写入权限。



## 保留策略与存储管理

### 持久化审计、对象检查和监控

部署或更新后先执行 `strata admin migrate`，再启动服务。任务和回收审计保存到 PostgreSQL，可使用以下命令查询：

    strata admin migrate
    strata admin jobs list
    strata admin jobs show <任务ID>
    strata admin reclaim list --retryable
    strata admin reclaim retry --dry-run
    strata admin reclaim retry --limit 100
    strata storage probe --source backups --timeout 10m

对象存在性与上传状态、解冻状态分别记录。HTTP 返回最后观测的 `available / missing / expired / unknown` 及检查时间；CLI 列表使用下表的简短标记。`available` 只代表存在。`storage probe` 要求至少一个过滤条件，检查所有匹配的已提交归档；只有明确的 404 才标记缺失，结合已观察的生命周期到期时间分类 expired，403 或网络故障不会误标。不会因一次核对差异自动删除对象或元数据。

服务提供 /health、/ready、/metrics。部署清单、权限边界、审计退避、核对磁盘需求及 PostgreSQL/S3 集成测试步骤见 [运维文档](operations.md)。Kubernetes 示例关闭 OpenAPI，HTTP 仅面向受控内网，不自带认证。

### 上传筛选与本地空间回收

```yaml
sources:
  - name: logs
    path: /data/log
    match:
      include:
        - \.log$
      exclude:
        - (^|/)debug\.log$
    retention:
      archivedAction: delete
      excludedMaxAge: 168h
```

规则使用正则表达式，`include` 为空表示全部，`exclude` 优先。始终匹配来源内完整相对路径，分隔符统一为 `/`；扫描、手动推送与预览使用同一套规则。

| 文件情况 | 上传 | 本地删除行为 |
|---|---|---|
| 匹配上传规则 | 正常归档 | `retention.archivedAction: delete` 时，归档成功后删除 |
| 匹配规则但上传失败 | 本次失败 | 保留，不因 `excludedMaxAge` 到期而删除 |
| 不匹配上传规则 | 跳过指纹、压缩、上传和元数据写入 | `excludedMaxAge > 0` 时，按最后修改时间到期删除 |

`retention.archivedAction` 只控制成功归档后的源文件：默认 `retain` 保留，`delete` 删除。`retention.excludedMaxAge` 独立控制不匹配上传规则的文件，默认 `0` 保留，正数表示按 mtime 到期删除；即使 `archivedAction: retain`，也可以单独启用排除文件清理。

清理复用原有扫描调度，在下一轮执行；到期的排除文件不受上传专用年龄条件 `minAge/minIdle` 阻挡。磁盘压力模式仍遵守每批数量限制。不再默认忽略 `.zst`，需要保留或排除时在来源规则中明确配置。

**手动 `push` 也可能删除到期的排除文件。** 来源规则同样适用于显式指定的单个文件。删除前检查文件类型、身份及变化，跳过符号链接和变化文件；进程内锁无法阻止外部写入，应针对已轮转、停止写入的文件配置清理。

#### 回收结果追踪

归档和空间回收分别统计：对象与元数据提交成功后，删除源文件失败不会增加归档的 `failed`，任务仍可完成。CLI 输出任务 ID、归档统计和回收摘要；HTTP 任务状态的 `stats.reclaim` 包含：

| 字段 | 含义 |
| --- | --- |
| `deleted` | 已删除，包含归档后的源文件和到期的排除文件 |
| `retained` | 按策略保留、未到期、非普通文件或锁占用 |
| `changed` | 文件变化，保留源文件 |
| `missing` | 源文件已不存在 |
| `canceled` | 清理取消 |
| `failed` | 检查、打开或删除失败 |
| `issues` / `omitted` | 最多 32 条变化、取消、失败明细，以及超出上限的数量 |

异常明细包含源路径、归档对象键（如有）、阶段 `archived/excluded`、原因、错误和时间。原有 `stats.deleted` 仍只统计到期的排除文件。每个回收结果写入结构化日志，通过 `task_id/file/object_key` 和 `reclaim_phase/reclaim_outcome/reclaim_reason` 关联；按策略保留和取消为 DEBUG，删除和已缺失为 INFO，变化和失败为 WARN。

回收失败时保留源文件。归档后的删除先持久化回收意图，失败和中断记录可使用 `admin reclaim retry` 在原机器重试；遵守租约、退避及当前规则，重新检查采样指纹与远端对象。排除文件的异常单独持久化，由后续扫描按当前保留期重新判断。回收失败不改变归档成功状态，自动化需检查清理统计、审计和指标。

任务摘要与回收审计持久化到 PostgreSQL，进程重启后可通过 `admin jobs`、`admin reclaim` 查询。进程内任务缓存最多保留 24 小时、1000 个终态；逐文件传输日志仍需由日志系统采集。`admin jobs prune` 用于清理旧审计，保留待重试的归档回收记录。

### 远端生命周期

本地 `retention` 与 S3 生命周期独立：前者删除源文件，后者由存储桶规则清理远端对象。

```yaml
storage:
  s3:
    lifecycle:
      expirationDays: 90
```

```bash
strata storage apply --dry-run
strata storage apply
strata storage status
```

`apply` 合并更新桶上的 `strata-expiration` 规则，保留其他规则。所有新对象带 `strata-owner=strata`，启用过期配置时额外带 `strata-expire=true`；过期规则仅匹配后者。核对仅识别 `strata-owner=strata`，现有对象的标签不自动重写。普通上传下载不读取或修改桶规则。

保留天数从对象创建时间计算，清理异步执行。版本化桶仅过期当前版本，不清理历史版本；PostgreSQL 元数据不会随之删除。

`expirationDays: 0` 表示不管理桶规则，新对象仅标记归属、没有过期资格标签；不会禁用或删除已有规则。要停止历史对象过期，需显式修改桶规则。变更前使用 `storage apply --dry-run` 查看；旧规则改为新过期标签后，只有旧归属标签的对象不会再匹配新规则。

### 存储运维

存储管理中的 `reconcile` 和 `probe` 需要数据库；其他操作只需要存储配置。全部存储管理命令不要求来源目录，默认超时 `2m`，可用 `--timeout` 调整。

| 命令 | 用途 |
|---|---|
| `storage status` | 输出全部桶生命周期规则及 Strata 规则状态 |
| `storage check` | 只读检查桶访问、生命周期读取权限；不验证写入、删除或 KMS 权限 |
| `storage apply --dry-run` | 预览规则变更，不写桶 |
| `storage apply` | 应用规则；已一致或未启用时明确提示无需修改 |
| `storage uploads list` | 列出未完成分片上传 |
| `storage uploads abort` | 终止指定或超过一定时长的分片上传，支持 `--dry-run` |
| `storage reconcile` | 只读核对当前数据库和桶，不清理对象或元数据 |
| `storage probe --source logs` | 探测匹配归档的对象是否存在，更新数据库中的观测状态 |

`admin jobs`、`admin reclaim`、`status`、`check`、预览、分片操作和核对报告在终端中使用 Lip Gloss 格式化展示；管道和重定向自动保留 JSON，终端中可用 `-o json` 强制输出 JSON。`lifecycleState` 为 `in-sync`、`missing`、`drifted` 或 `unmanaged`；`unmanaged` 仅表示本地不管理规则，不代表桶规则已停用。

#### 清理未完成分片上传

```bash
strata storage uploads list --prefix logs/ --older-than 24h

# 指定单次上传
strata storage uploads abort --key logs/app.log.zst --upload-id '<upload-id>' --dry-run

# 批量预览；确认范围后去掉 --dry-run 执行
strata storage uploads abort --prefix logs/ --older-than 24h --dry-run
```

必须提供完整的 `--key/--upload-id`，或正数 `--older-than`，两种方式不能混用。时间按上传开始时间计算，不代表上传已停止；批量操作可能影响其他应用的上传，应限制前缀并先预览。没有开始时间的上传不参与按时长筛选。部分失败会输出逐项结果并返回非零退出码；正在上传的分片可能需要停止上传方后再次检查。

#### 核对数据库与对象

```bash
strata storage reconcile --prefix logs/ --timeout 10m
```

| 报告字段 | 含义 |
|---|---|
| `missingObjects` / `missingCount` | 缺失对象最多 100 个示例及总数，可能是生命周期正常过期 |
| `unreferencedManagedObjects` / `unreferencedManagedCount` | 未引用归属对象最多 100 个示例及总数，仅作清理候选 |
| `unmanagedObjects` | 没有数据库引用且未带 Strata 标签的对象数量 |
| `complete` | 是否完成全部列表及标签读取；失败时为 `false` 并返回非零退出码 |

历史未打标签但有数据库引用的对象仍参与核对。核对不检查历史版本或未完成分片，不会根据不完整列表推断缺失对象。

结果不是事务快照，差异不能直接作为删除依据。核对包含上传中记录的对象引用。清单使用临时磁盘分块排序及最多 16 路合并，不在内存保存全部对象键；CLI 在终端中逐条显示差异，管道、重定向或指定 `-o json` 时输出完整差异 JSON Lines，末尾 `kind: summary` 的 `report` 中包含完整性、总数及每类最多 100 个示例。临时磁盘需求随范围增长，详见 [运维文档](operations.md)。

#### 管理操作权限

| 操作 | 所需 S3 权限 |
|---|---|
| 桶访问、对象列表 | `s3:ListBucket` |
| 读取 / 应用生命周期 | `s3:GetLifecycleConfiguration` / `s3:PutLifecycleConfiguration` |
| 所有上传对象的归属标签 | `s3:PutObjectTagging`，另需正常上传权限 |
| 列出 / 终止分片上传 | `s3:ListBucketMultipartUploads` / `s3:AbortMultipartUpload` |
| 读取对象标签用于核对 | `s3:GetObjectTagging` |

此表仅列出管理操作及标签相关权限，不是归档、恢复、KMS 的完整权限清单。兼容存储需支持对应接口。

### 对账临时空间

对账临时空间默认保留 1 GiB 可用空间，并限制临时文件总量为 10 GiB（包括归并时同时存在的输入和输出）。使用 `storage reconcile --temp-dir /data/tmp --min-free-bytes 1073741824 --max-temp-bytes 10737418240` 调整；两个字节限制均可设为 `0` 关闭。超限会停止核对并清理本次临时目录，摘要 `tempPeakBytes` 表示实际写入文件的峰值字节数；磁盘可用空间检查不提供跨进程预留保证。

监控参考[运行依赖指标](api.md#运行依赖指标)，首次部署参考[本地示例](../examples/local/README.md)。
