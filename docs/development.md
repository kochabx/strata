# 开发与架构

[文档导航](README.md) · [项目首页](../README.md)

## 开发命令与架构

```bash
make help
make fmt
make check
make build

# 修改 proto/cluster/v1/cluster.proto 后重新生成 internal/cluster/clusterpb（buf lint + generate，工具版本已固定）
make proto

# 整理 / 升级 Go 依赖
make tidy
make upgrade

# 构建并推送镜像，默认 docker.io/kochabx/strata:latest
make publish TAG=v1.0.0
```

项目使用 Viper 检索配置文件和绑定环境变量，由 `kit/config`、`kit/core/defaults`、`kit/core/validator` 完成加载、默认值和字段校验。`internal/config` 保留按命令加载入口、配置标量的环境变量展开，以及来源业务规则校验。

Server ↔ Agent 内部通信使用 gRPC + Protobuf。Agent 侧基于 `kit/x/transport/grpc`（Logging → Recovery → Fault 拦截器、Health v1），再追加 Bearer 令牌拦截器（Unary 与 Stream 均校验，常量时间比较）；`strata.ErrNotFound` / `ErrInvalidInput` 映射为 `NotFound` / `InvalidArgument`，Server 侧还原为相同的哨兵错误。Server 侧用原生 `grpc.NewClient`，按 (machine_id, instance_id) 复用连接；只有 `Unavailable` / `DeadlineExceeded` 计入节点失败并触发 15 秒冷却。`internal/cluster/convert.go` 负责领域模型与 Protobuf 消息互转，生成代码不进入其他包。`strata agent --debug` 会开启 gRPC 反射，便于调试：

```bash
grpcurl -plaintext -H "authorization: Bearer $CLUSTER_TOKEN" 10.0.0.5:9090 list
grpcurl -plaintext -H "authorization: Bearer $CLUSTER_TOKEN" \
  -d '{"source":"api"}' 10.0.0.5:9090 cluster.v1.AgentService/ListFiles
```

业务用例按职责分包：`ingest`（扫描、归档、回收、任务）、`restore`（拉取、解冻、核对）、`query`（在线 + 归档统一检索、续扫游标、帧缓存、脱敏下推），接口放在使用它们的 `ports.go`，共享模型、错误与 `Principal` 放在 `internal/strata`。业务包不导入具体的文件系统（`storage/fs`）、存储或传输适配器。`internal/` 最多两层目录。

`Planner` 统一来源发现、规则匹配和展示映射，生成 `ArchivePlan`；执行与 `--dry-run` 共享规划逻辑，预览无需构造归档服务或仓储。处理器只按计划持有句柄、采样指纹，不读取全局策略。配置与运行时共用纯规则校验，文件系统边界检查由文件系统适配器负责，正则在规划器创建时编译。对象键由规划逻辑按指纹生成，数据库租约令牌仅用于控制状态转换；PostgreSQL 只保存调用方预留的键并控制状态转换。配置层不依赖归档用例，来源配置通过 `Source.Domain` 转换为运行时定义。

应用层用 `Run` 同步执行归档并返回统计。每个归档服务实例有一个可取消的执行槽，取得执行槽后创建 Job。用 `Status` 查询任务。扫描返回 `SourceFile`，处理返回持有源文件句柄与锁的 `PreparedArchive`，上传返回 `ArchivedObject`，归档记录不再混入本地路径或租约令牌；上传控制单独使用 `ArchiveReservation`。处理和上传使用固定 worker 与有界 channel，不依赖通用协程池。

数据库基线由 `internal/storage/postgres/schema.sql` 定义。后续升级在迁移列表中追加版本。`strata admin migrate` 在事务和 advisory lock 内依次执行未应用的版本，并在 `strata_schema_migrations` 记录结果。就绪检查直接验证运行所需的表和字段。索引清单及结构检查 SQL 见[数据库迁移与索引](operations.md#数据库迁移与索引)。

普通 `go test ./...` 不要求外部服务。真实 PostgreSQL 集成测试需要专用测试数据库及建 schema 权限，每次测试创建并删除独立 schema：

```bash
STRATA_TEST_POSTGRES_DSN='host=localhost port=5432 user=postgres password=... dbname=strata_test sslmode=disable' go test -race ./...
```

可使用 `go test -race ./...` 执行 race 检查。运行完整 PostgreSQL / S3 集成测试（含 race）使用 `make test-integration`，该命令通过 Docker 启动隔离服务并在结束后清理；详见[集成测试说明](operations.md#本地集成验证)。

```text
cmd/                         CLI 命令树：服务（run / agent / server / mcp）、文件（push / pull / ls / search / cat）、系统（check / storage / admin）
internal/
  strata/                     共享模型、错误、Principal 与资源所有权契约（不依赖其他内部包）
  pipeline/                  共享任务组、上下文及执行错误汇总
  app/                       显式构造函数装配、配置映射、远程客户端与生命周期
  ingest/                    扫描规划、归档、回收与内部任务管理
  restore/                   拉取、合并、解冻与对象核对
  query/                     热/冷统一路由、去重、续扫游标、LRU 帧缓存、本地读取
  content/                   seekable zstd 读写、行读取、正文匹配与脱敏
  cluster/                   Agent gRPC 服务、Server 扇出客户端（连接复用、短熔断）、心跳租约
    clusterpb/               由 proto/cluster/v1 生成的 Protobuf / gRPC 代码（勿手改）
  storage/
    fs/                      扫描、采样、流式压缩、句柄、锁、本地空间回收
    postgres/                元数据仓储、节点租约与数据库结构初始化
    s3/                      对象读写、范围读取、桶配置、分片管理
  input/                     CLI / HTTP 共用输入解析（当前为时间解析）
  transport/
    api/                     HTTP 请求解析、鉴权、响应转换（Gin 仅在此层）
    mcp/                     MCP 工具、资源与提示词，对外暴露标准 http.Handler 与 stdio
  scheduler/                 周期与磁盘压力任务触发
  config/                    配置模型与按命令 / 角色的加载入口
  output/                    CLI 输出样式（仅依赖 strata）
proto/cluster/v1/            Server ↔ Agent 内部 gRPC 契约（cluster.proto），buf.yaml / buf.gen.yaml 位于 proto/
docs/openapi.go              OpenAPI 定义
```

默认存储名称直接使用扫描产生的相对名称，只有自定义 `store` 规则才执行路径正则。扫描年龄条件由来源规划直接传入，不再维护扫描器级回退值。数据库运行指标查询位于 PostgreSQL 适配器，应用层负责周期采样和发布。

## Go 1.27

模块声明、构建镜像和开发环境统一使用 Go 1.27 或更新版本，不维护旧 Go 版本兼容分支。

- 使用标准库 `uuid.NewV7().String()` 生成任务、租约和临时文件标识，移除第三方 UUID 依赖；远端对象 key 仍不包含 UUID。
- 使用 `encoding/json/v2` 编解码，`encoding/json/jsontext` 处理流式 JSON。JSON Lines 逐条输出；文本展示保留大整数原始精度。
- 配置快照使用 Go 1.27 泛型方法，将按类型加载与快照锁集中在同一实现中。
- 结构体初始化使用嵌入字段直接赋值；集合操作采用 `slices`、`maps`，错误提取采用 `errors.AsType`，协程组沿用 `sync.WaitGroup.Go`。

JSON v2 使用严格默认规则：字段名区分大小写，拒绝重复对象成员和无效 UTF-8；空切片、空 map 默认输出 `[]`、`{}`。调用方按字段名读取结果，不依赖 JSON 对象成员的输出顺序。CLI 的精确名称、对象键和恢复语义保持不变。

```bash
go version
go fmt ./...
go vet ./...
go test -race ./...
make test-integration
```

Go 1.27 编译器和运行时的改进随工具链自动生效。新特性说明见 [Go 1.27 发布说明](https://go.dev/doc/go1.27)。

数据库约束命名及检查 SQL 见[数据库迁移与索引](operations.md#数据库迁移与索引)。CHECK 约束使用 `<表名>_<字段名>_check`。

## 本地归档性能基准

```bash
go test ./internal/ingest -run '^$' -bench '^BenchmarkArchivePipeline$' -benchmem
```

基准覆盖 64 个 8 KiB 小日志和 8 个 1 MiB 日志，分别开启和关闭压缩，使用真实文件扫描、指纹计算、处理与压缩，并完整消费上传流。PostgreSQL 调用替换为测试仓储，上传写入丢弃端，因此结果是本地流水线基线，不代表生产 S3 带宽或数据库吞吐。

压缩编码器和输出缓冲按有效压缩级别复用，归还时释放旧 pipe 引用；每次借出重置帧、内容和错误状态。复用池可被 GC 回收，不改变压缩级别、帧格式、1 MiB 窗口或文件级并发限制。

任务审计使用快照锁内分配、按 PostgreSQL 微秒精度严格递增的采集时间。写入只接受更新的同机器快照，并阻止 running 回退到 pending、终态变成其他状态；乱序心跳不会覆盖较新的状态或进度，不需要增加数据库字段或旧接口回退逻辑。

## 回收、审计清理和统计查询验证

普通测试覆盖删除前的文件身份与变化校验，以及任务入队取消后的最终状态保存。

PostgreSQL 集成测试另覆盖两次统计查询之间数据变化的即时可见性、超过一批的审计清理、清理中断与并发清理。查询计划测试使用 50,000 条已提交归档和 200 条待归档记录，检查统计选择未提交归档覆盖索引，而非扫描全部历史。

数据库统计每次通过一条 SQL 直接读取当前计数，Pod 本地采集任务负责周期刷新和失败时保留上次成功结果。执行 `strata admin migrate` 初始化当前表和索引后再启动服务。

`PreparedArchive.Source` 必须是处理阶段持有的源文件句柄，上传和回收不会因句柄缺失而重新按路径打开文件；未完成处理的输入直接返回错误。句柄及文件锁始终由 `PreparedArchive.Close` 统一释放。

业务层共享类型放在 `internal/strata`。PostgreSQL 适配器依赖领域模型，接口实现断言由 `internal/app` 检查。恢复流程持有 `os.Root` 沙箱，通过注入的文件系统容量读取器检查临时空间。
