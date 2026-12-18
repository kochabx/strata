# 保留策略与存储管理

[文档导航](README.md) · [项目首页](../README.md)

## 持久化审计、对象检查和监控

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

## 上传筛选与本地空间回收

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

### 回收结果追踪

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

## 远端生命周期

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

## 存储运维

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

### 清理未完成分片上传

```bash
strata storage uploads list --prefix logs/ --older-than 24h

# 指定单次上传
strata storage uploads abort --key logs/app.log.zst --upload-id '<upload-id>' --dry-run

# 批量预览；确认范围后去掉 --dry-run 执行
strata storage uploads abort --prefix logs/ --older-than 24h --dry-run
```

必须提供完整的 `--key/--upload-id`，或正数 `--older-than`，两种方式不能混用。时间按上传开始时间计算，不代表上传已停止；批量操作可能影响其他应用的上传，应限制前缀并先预览。没有开始时间的上传不参与按时长筛选。部分失败会输出逐项结果并返回非零退出码；正在上传的分片可能需要停止上传方后再次检查。

### 核对数据库与对象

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

### 管理操作权限

| 操作 | 所需 S3 权限 |
|---|---|
| 桶访问、对象列表 | `s3:ListBucket` |
| 读取 / 应用生命周期 | `s3:GetLifecycleConfiguration` / `s3:PutLifecycleConfiguration` |
| 所有上传对象的归属标签 | `s3:PutObjectTagging`，另需正常上传权限 |
| 列出 / 终止分片上传 | `s3:ListBucketMultipartUploads` / `s3:AbortMultipartUpload` |
| 读取对象标签用于核对 | `s3:GetObjectTagging` |

此表仅列出管理操作及标签相关权限，不是归档、恢复、KMS 的完整权限清单。兼容存储需支持对应接口。

## 对账临时空间

对账临时空间默认保留 1 GiB 可用空间，并限制临时文件总量为 10 GiB（包括归并时同时存在的输入和输出）。使用 `storage reconcile --temp-dir /data/tmp --min-free-bytes 1073741824 --max-temp-bytes 10737418240` 调整；两个字节限制均可设为 `0` 关闭。超限会停止核对并清理本次临时目录，摘要 `tempPeakBytes` 表示实际写入文件的峰值字节数；磁盘可用空间检查不提供跨进程预留保证。
