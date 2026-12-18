# 部署指南

[文档导航](README.md) · [项目首页](../README.md)

## 运行角色

| 命令 | `online` | `archive` | `hybrid` |
| --- | --- | --- | --- |
| `run` | 本机热读、HTTP 和可选 MCP | 归档、调度、归档查询 | 本机热读、归档、调度和查询 |
| `agent` | gRPC 热读和监控，须启用集群 | 归档、调度和监控 | 归档和监控，启用集群时提供 gRPC 热读并续约 |
| `server` | 通过配置端点发现 Agent 并提供查询 | 查询归档 | 查询归档，启用集群时按数据库租约发现 Agent |

使用归档前执行 `strata admin migrate`。用 `strata check --role` 检查目标角色的依赖。

## 在线多节点部署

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

## 集群模型

- 每个 Agent 独立执行扫描、压缩、上传与本地空间回收，实例之间不分发扫描任务，也不选举全局归档 Leader；同一节点的同一来源目录只能由一个 Agent 扫描。
- 在 `hybrid` 模式，Agent 每 `cluster.agent.heartbeatInterval`（默认 10 秒）续约一次，租约有效期 `cluster.agent.leaseTTL`（默认 30 秒）。正常退出会立即释放租约；异常退出时租约到期后自动下线。
- Server 只扇出到在线且服务该来源的 Agent，单节点超时 `cluster.server.nodeTimeout`（默认 5 秒）；不可达节点在结果中以 `warnings` 返回，并进入 15 秒冷却，查询不会整体失败。
- 内网 RPC 为 gRPC + Protobuf（契约见 `proto/cluster/v1/cluster.proto`）：`Info`、`ListFiles`、`Scan`、`Read` 为 Unary 调用，`Follow` 为预留的服务端流（未来 `tail -f`，当前返回 `Unimplemented`）。Server 对每个 Agent 实例复用一条长连接（keepalive 30s），Agent 同时提供 gRPC Health v1。调用使用 `cluster.token`（至少 32 字符，所有 Agent 与 Server 一致）作为 `authorization: Bearer` 元数据鉴权；使用明文 HTTP/2，传输加密由 Service Mesh 或 WireGuard 提供。RPC 端口应只对 Server 开放（示例中使用 NetworkPolicy）。
- `cluster.agent.advertiseUrl` 是 Server 拨号 Agent 的 gRPC 地址（`host:port`），Kubernetes 中通过 Downward API 注入 `POD_IP`：`${POD_IP}:9090`；为空时自动探测首个非回环 IPv4。不带 `http://` 等协议前缀。

对象键采用 `来源/归档名称中的目录/指纹.归档名称中的文件名[.zst]`，不附加 UUID。同一对象键再次上传会覆盖已有对象；下载使用数据库保存的对象键。新压缩归档统一使用 2 MiB 帧的 seekable zstd，可按帧随机读取。已有的非分帧 zstd 归档仍可顺序读取。

## 机器标识

不同节点必须具有不同且重启后稳定的机器标识。程序依次尝试 `/etc/machine-id`、`/sys/class/dmi/id/product_uuid`、主机名；DaemonSet 已只读挂载宿主机 `/etc/machine-id`。克隆节点需确认机器标识没有被复用。

归档幂等身份包含机器标识，不同节点的同名文件可以分别归档；`ls`、`search`、`cat` 与 HTTP / MCP 均可用 `--machine` / `machine_id` 限定节点，`pull` 仍按来源名与归档名称跨机器归组。

并发数与读写限速均按实例生效。Prometheus 应发现各 Pod 并逐个抓取；数据库积压属于全库指标，多副本值不能直接相加。详见[多节点运行说明](operations.md#多节点运行各自扫描本地目录)。

## Kubernetes

Helm Chart 默认以 hybrid 模式部署 Agent DaemonSet 和 Server Deployment。Agent 通过共享 PostgreSQL 注册租约，Server 据此发现节点。安装与配置见 [charts](../charts/README.md)。

示例位于 [examples/kubernetes](../examples/kubernetes/)：

| 文件 | 内容 |
| --- | --- |
| [secret.yaml](../examples/kubernetes/secret.yaml) | 数据库、S3 凭证，`CLUSTER_TOKEN` 与 API 令牌 |
| [secret.online.example.yaml](../examples/kubernetes/secret.online.example.yaml) | Helm online 模式所需的 `CLUSTER_TOKEN` 和 `API_TOKEN` |
| [agent.yaml](../examples/kubernetes/agent.yaml) | Agent ConfigMap、DaemonSet（`strata agent`，端口 8080 监控 / 9090 内网 RPC）及只允许 Server 访问 9090 的 NetworkPolicy |
| [server.yaml](../examples/kubernetes/server.yaml) | Server ConfigMap（鉴权、MCP、脱敏、帧缓存）、Deployment（2 副本，无宿主机挂载）与 Service `strata` |

ConfigMap 中的来源与挂载路径为占位内容。填入实际配置、创建 Secret 并完成数据库迁移后：

```bash
kubectl apply -f examples/kubernetes/secret.yaml
kubectl apply -f examples/kubernetes/agent.yaml -f examples/kubernetes/server.yaml
kubectl get pods -l app.kubernetes.io/name=strata
kubectl logs -f ds/strata-agent
```

通过 Server 查询（本地端口转发示例）：

```bash
kubectl port-forward svc/strata 8080:8080

# 在另一个终端执行，API_TOKEN 为 Secret 中的 API 令牌。
export STRATA_SERVER=http://127.0.0.1:8080
export STRATA_TOKEN="$API_TOKEN"
strata admin nodes
strata search ERROR -a files --range 1h
```

## Docker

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

## 容器首次部署示例

准备主配置并创建桶和数据库后，使用同一份配置先初始化数据库并检查，再启动服务：

```bash
docker run --rm \
  --env DATABASE_PASSWORD \
  -v "$PWD/config.local.yaml:/app/config.yaml:ro" \
  strata:latest admin migrate

docker run --rm \
  --env DATABASE_PASSWORD \
  --env AWS_ACCESS_KEY_ID \
  --env AWS_SECRET_ACCESS_KEY \
  -v "$PWD/config.local.yaml:/app/config.yaml:ro" \
  -v /etc/machine-id:/etc/machine-id:ro \
  -v /var/log/myapp:/var/log/myapp \
  strata:latest check --role run
```

容器中的 `localhost` 指向容器自身，数据库和兼容 S3 的地址需使用容器可访问的主机名。仅读取来源时可使用只读挂载，启用本地删除时使用可写挂载。
