# Strata 深度重构与性能优化执行计划

> 目标：在无历史兼容性包袱的前提下，一步到位完成架构边界重整、性能瓶颈消除、稳定性隐患修复与代码优雅度提升。
> 约束：保持 `internal/` 最多两层目录；不修改 `proto/cluster/v1/cluster.proto` 与生成代码（保持 gRPC 线协议兼容）；遵循 `github.com/kochabx/kit` Go 1.27 规范。

## 已对齐的核心架构决策

| 维度 | 决策 |
| --- | --- |
| **包边界原则** | 保持 `internal/` 最多两层扁平结构：拆出 `internal/ops` 承接 `reconcile`/`thaw`/`verify`；合并 `restore`/`strata` 碎片文件；剥离 `fs.Pusher`、清除 `ingest` 别名与胖接口 |
| **HTTP 传输层** | 移除 Gin，改用标准库 `http.ServeMux` + `kit/x/transport/http`（`Recovery`/`Logger`/`OK`/`Fail` RFC 9457 Problem Details），同步更新 `Remote` 与 `docs/openapi.go` |
| **鉴权与安全** | `Principal` 鉴权与校验统一下沉至 `query.Router`；越权 `archive_id` 返回 `404 NotFound`（显式无权 `source` 返回不含允许列表的 `403`）；HTTP `/v1/*` 不设应用层全局并发上限；移除 `/mcp` 双重 Bearer 解析、脱敏 MCP 内部错误、限制 `/mcp` 请求体大小 |
| **纯文本 `tail`** | 所有纯文本 `tail` 统一不再从头 `countLines`，行号返回 `0`（仅带行索引的 seekable zstd 归档返回精确行号） |
| **PostgreSQL** | 移除 GORM，整体迁移至 `kit/x/store/pg` + 原生 `pgx/v5`；重建精简 `schema.sql`（删死列 `deleted_at`、清理重复迁移、精简索引、全库统一 `clock_timestamp()`、`Reserve` 单条原子 SQL、`Verify` 并发 + `pgx.Batch`） |
| **配置体系** | 收敛为单一 `Config` 根结构（单次解码）+ 按作用域校验 `ValidateFor(Scope)`（补齐 `Restore` 校验），环境变量统一加 `STRATA_` 前缀 |
| **CLI 输出契约** | 区分「单次查询/管理命令 = 单个合法 JSON」与「流式批处理命令 = 统一结构的 NDJSON（支持 `-o json`/`-o ndjson`）」；`PersistentPreRunE` 放行 `strata check`；缓存终端属性探测，消除文本渲染 JSON 绕道 |
| **调度与 Agent** | 磁盘高水位 `DiskTask` 允许抢占普通周期归档并按独立磁盘并行；Agent gRPC 增加默认 `MaxConcurrentStreams` 与扫描/列举并发上限 |
| **MCP 工具升级** | 新增只读工具 `list_sources`（共 4 个工具）；`search_content` 补 `line` 且按文件分组、统一字段名 `name`；精简 `list_files` DTO 并补过滤参数；修正 `read_file` 的 `tail` `next_from`；补全 Schema enum/范围、协议协商兼容、默认输出预算调优为 64 KiB |

---

## 任务清单

### Phase 0: 计划文档
- [x] 创建 `docs/refactor-plan.md` 记录重构蓝图与任务清单

### Phase 1: 核心领域、并发原语与输入解析 (`internal/strata`, `internal/pipeline`, `internal/input`)
- [x] `internal/strata`: 合并 24 个碎片文件为 ~8 个高内聚文件；`PageRequest` 增加 `MaxPageLimit` 上限；`Principal.CheckSource` 去除敏感源列表泄露；清理硬编码 CLI 提示与中英文混杂注释
- [x] `internal/pipeline`: `TaskGroup` 移除冗余 `sync.Once`、修复 `Wait`/`WaitContext` 死锁与 `Drain` 取消泄漏；`Errors` 修复 `count` 与 `first` 竞态
- [x] `internal/input`: `range.go` 统一包装 `strata.ErrInvalidInput` 并拒绝冲突参数；`time.go` 消除 `dateparse` 双次解析、提升常量并消除热路径 `big.Rat`/regex 分配
- [x] 验证：`go test -race -count=1 ./internal/strata/... ./internal/pipeline/... ./internal/input/...`

### Phase 2: 配置体系收敛 (`internal/config`)
- [x] 将 13 个根配置结构体收敛为单一 `Config` + `Scope` 作用域校验，删除 `sourcesForDefaults` 类型 switch
- [x] 补齐 `Restore` 校验；`snapshot.go` 缓存已解码 `*Config` 避免重复解码；合并 `decode.go` 与 `snapshot.go` 的 `DecoderConfig`
- [x] 环境变量统一添加 `STRATA_` 前缀；更新 `Database` 配置对接 `kit/x/store/pg.Config`
- [x] 更新并补充 `internal/config/*_test.go`
- [x] 验证：`go test -race -count=1 ./internal/config/...`

### Phase 3: PostgreSQL 持久化去 GORM 切 `pgx/v5` (`internal/storage/postgres`)
- [x] 重写精简 `schema.sql`（删 `deleted_at`、删重复迁移、精简 `archives` 索引并对齐部分谓词与排序键、补 `archive_jobs`/`reclaim_records` 索引）与 `pgx` 版 `Migrator`
- [x] 全面迁移 `Repository` 到 `*pgxpool.Pool`（删除 `file_record.go` 与 `reclaimRow`）
- [x] 合并 `Reserve` 为单条原子 SQL（`clock_timestamp()` + SQL `NULL`）；全库统一 DB 时钟；修复 `WalkObjectKeys` keyset 分页、去掉 `Walk` 前置全过滤 `MAX(id)`、去掉 `MatchingCopies` 多余 `DISTINCT`、删除死 `iter.Seq2` 方法、统一 `queryError` 错误映射
- [x] 新增 `BatchRecordObjectObservations`（`pgx.Batch`）
- [x] 验证：`go test -race -count=1 ./internal/storage/postgres/...`

### Phase 4: S3 与文件系统存储优化 (`internal/storage/s3`, `internal/storage/fs`)
- [x] `internal/storage/s3`: 提取共享 `NewClient` + 调优 `http.Transport`；上传取消时 `WithoutCancel` 中止分片；`RangeReader` 校验 206 + 增加 64 KiB 尾部缓存；统一 `mapObjectError`；编码非 ASCII metadata 与 UTC 时间；修复 `lifecycle.go` `DeepEqual`、`WalkObjects` `seen` map、`AbortUploads` 并发中止
- [x] `internal/storage/fs`: `HotFiles` 新增 `Close()`、统一注入时钟、处理 `disk.borrow()` 错误；`hot_disk_index.go` 改 `bufio.Reader` + min-heap 归并；`HotFiles.List` 排序+早停；`buildSnapshot` 解耦请求超时；`filter.go` 构造期编译；`scanner.go` 目录剪枝+防泄漏；`TryLock` 后置；消除重复 `stat`；`zstd.go` 去多余 `bufio.Writer`、`*[]byte` 池化（`pusher.go` 随 Phase 6 迁入 `ingest`）
- [x] 验证：`go test -race -count=1 ./internal/storage/s3/... ./internal/storage/fs/...`

### Phase 5: 内容引擎、查询路由与集群通信 (`internal/content`, `internal/query`, `internal/cluster`)
- [x] `internal/content`: 纯文本 `tail` 移除 `countLines`（行号返回 `0`）；`SeekableWriter` 复用压缩缓冲与 `*zstd.Decoder` 池；`frameStream.Close()` 取消子 context；统一零分配跳行与 EOF 处理；修复 `scan` 过期 deadline 零进展游标；优化 `Redactor`/`foldView` 热路径
- [x] `internal/query`: 删除 `query.go`；`ports.go` 命名可选接口；鉴权与 `ReadRequest` 校验统一下沉 `Router`（越权 `archive_id` 返回 404）；跨节点增量分页 + 按需指纹；修复 `runPage` 多余 `Skip` 重扫、空页死循环与 `Resume` 二次编解码；`FrameCache` 按 `(object, index)` 分片 + panic 安全
- [x] `internal/cluster`: `Client.Scan` 独立超时不触发节点熔断；`cooldownBreaker` 无锁快路径；`EndpointDiscovery` 读锁+singleflight+探活宽限期+路由含 `InstanceID`；Lease 模式定期清理下线连接；`Client.Files` 早停取消；Agent `Server` 转发 `cx.Supervised`、豁免 gRPC Health、配置 `MaxConcurrentStreams` 与并发信号量；修复 `Heartbeat` 幂等与 `detectIPv4`
- [x] 验证：`go test -race -count=1 ./internal/content/... ./internal/query/... ./internal/cluster/...`

### Phase 6: 归档流水线与抢占式调度 (`internal/ingest`, `internal/scheduler`)
- [x] `internal/ingest`: 删除 `aliases.go` 与错位 `ObjectStore`；拆分 `AuditStore`；显式化锁释放契约；特化 `jobTracker`；接入 `pusher.go`；`upload_transaction` 去多余查询、跳过多余 `MarkUploaded`、变更清理孤儿 S3 对象；修复取消掩盖真实错误、`DiskPressure` 有界堆+节流 `statfs`+早停扫描+去重复 `Plan`、全退出写入绑定 `s.finalCtx`、`RetryReclaim` 生命周期+续期+目录防护、`Observations` 按源归属、支持高水位抢占普通周期任务
- [x] `internal/scheduler`: 修复 `cron.WithChain(SkipIfStillRunning, Recover)` 顺序；`Stop()` 支持重启；构造校验；`DiskTask` 按独立磁盘/来源并行抢占回收
- [x] 验证：`go test -race -count=1 ./internal/ingest/... ./internal/scheduler/...`

### Phase 7: 存储巡检解耦与恢复加速 (`internal/storage`, `internal/restore`)
- [x] `internal/storage`: 迁入 `reconcile` 与 `verify`；`Verify` 并发 worker + `pgx.Batch`；`Reconcile` 并发遍历 + 二进制外部归并 + 均摊 `fstatfs` + 常驻 worker pool
- [x] `internal/restore`: 保留 `thaw`（修复错误污染）；删除死 `ObjectStore`；合并微文件为内聚文件并收口 `tempBudget.release()`；`ModeLatest` 并行流式解压直写；修复 `spaceWriter` 多余加锁、`commit()` 直接 `Sync()` 与 `Durable` 目录同步去重
- [x] 验证：`go test -race -count=1 ./internal/restore/... ./internal/storage/...`

### Phase 8: HTTP 去 Gin、4 工具 MCP 与 App 生命周期 (`internal/transport/{api,mcp}`, `internal/app`)
- [x] `internal/transport/api`: 移除 Gin，改用 `http.ServeMux` + `kithttp`（`Recovery`/`Logger`/`OK`/`Fail`）；`WriteTimeout` 留足余量；`/mcp` 加请求体上限；更新 `docs/openapi.go`
- [x] `internal/transport/mcp`: 移除重复 Bearer 解析；新增 `list_sources` 工具；`search_content` 补 `line` 且按文件分组、统一 `name`、单条超限截断；`list_files` 精简 DTO+补过滤+页内截断；`read_file` 守卫 `tail` `next_from`+二分适配；补齐 Schema/Annotations/协议协商/64 KiB 默认预算/错误脱敏与引导/更新 `investigate-logs` Prompt
- [x] `internal/app`: 接入 `kit/x/store/pg`；`clusterAgent` 转发 `cx.Supervised`；`runApplication` 覆盖 `cx.StateStopFailed`；改用 `kitapp.WithServers` + `cx.DependsOn`；加固 `runtimeMetrics`；接入 `HotFiles.Close()`；共享 S3 客户端；`Remote` 适配 `kithttp` Problem Details + 流式解码；封装高层用例供 `cmd/` 调用
- [x] 验证：`go test -race -count=1 ./internal/transport/... ./internal/app/... ./docs/...`

### Phase 9: CLI 契约、输出加速、依赖清理与文档/Charts 同步 (`cmd/`, `internal/output/`, `docs/`, `examples/`, `charts/`, `go.mod`)
- [x] `cmd/`: 修复 `PersistentPreRunE` 放行 `strata check`；清理死分支与重复 flag；移除越层导入；统一 `-o json` / `-o ndjson` 契约
- [x] `internal/output/`: 缓存终端属性探测；直接强类型文本渲染（去 JSON 绕道与死代码）；`cmd/pull.go` 复用 encoder
- [x] 清理 `go.mod`/`go.sum`（移除 `gin`/`gorm`）；同步更新 `docs/`、`examples/`、`charts/`
- [x] 全量最终验证：`gofmt -l .`、`go vet ./...`、`CGO_ENABLED=0 go build ./...`、`go test -race -count=1 ./...`、关键基准测试回归
