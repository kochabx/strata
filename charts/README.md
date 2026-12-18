# Strata Helm chart

默认以 **hybrid 集群**部署 Agent DaemonSet、Server Deployment、ClusterIP Service、ConfigMap 和 Agent 内网 NetworkPolicy。Agent 用共享 PostgreSQL 注册租约，Server 通过租约发现 Agent，双方使用同一 S3 桶。PostgreSQL、S3 桶及 Secret 由部署环境提供。

三种模式默认都使用名为 `strata` 的 Server Service。部署到 `strata` 命名空间时，集群内 MCP 地址为 `http://strata.strata.svc:8080/mcp`。在同一命名空间安装多个 release 时，为每个 release 设置不同的 `fullnameOverride`，或将其设为空字符串以按 release 名生成资源名。已有 release 若使用旧的默认资源名，可在升级时显式设置 `fullnameOverride: ""` 以保留这些名称。

## Hybrid 模式安装

1. 创建数据库和桶，使用与部署相同的数据库配置执行 `strata -c config.local.yaml admin migrate`，其中 `config.local.yaml` 使用 `mode: hybrid` 和相同数据库。
2. 从 [Hybrid Secret 示例](../examples/kubernetes/secret.yaml) 复制 Secret，填写凭证和令牌后创建到目标命名空间。所有 Agent / Server 共用 `CLUSTER_TOKEN`（至少 32 字符）。
3. 创建自己的 `values.local.yaml`，覆盖数据库地址、S3 区域、来源路径和镜像版本：

```yaml
image:
  tag: your-image-tag
existingSecret: strata
agent:
  hostPath: /data/log
  mountPath: /data/files
  config:
    database:
      host: postgres.database.svc.cluster.local
    storage:
      s3:
        region: ap-southeast-1
server:
  config:
    database:
      host: postgres.database.svc.cluster.local
    storage:
      s3:
        region: ap-southeast-1
```

在项目根目录执行：

```bash
kubectl create namespace strata
kubectl -n strata apply -f secret.local.yaml
helm upgrade --install strata ./charts -n strata -f values.local.yaml
kubectl -n strata port-forward svc/strata 8080:8080
```

默认从 Secret 注入 `DATABASE_PASSWORD`、`STORAGE_S3_BUCKET`、`STORAGE_S3_ACCESSKEY`、`STORAGE_S3_SECRETKEY`、`STORAGE_S3_KMS_KEY_ID`、`CLUSTER_TOKEN` 和 `API_TOKEN`。S3 访问密钥留空时使用 AWS 默认凭证链。配置中的 `${…}` 由 Strata 在运行时展开，避免将凭证写入 ConfigMap。

## Online 模式安装

Online 模式通过 Agent 查询在线文件，无需 PostgreSQL、S3 或数据库迁移。复制 [Online Secret 示例](../examples/kubernetes/secret.online.example.yaml)，分别填入至少 32 字符的 `CLUSTER_TOKEN` 和 `API_TOKEN`。保存为 `secret.online.local.yaml`，并应用到与 Chart 相同的命名空间。

```yaml
# values.online.yaml
mode: online
existingSecret: strata
agent:
  hostPath: /data/log # 替换为节点上的实际目录
```

```bash
kubectl -n strata apply -f secret.online.local.yaml
helm upgrade --install strata ./charts -n strata -f values.online.yaml
```

启用 Agent 时，Chart 创建名为 `<fullname>-agent-headless` 的 Headless Service。Server 启用集群且发现地址为空时，通过该 Service 的 DNS 记录发现同一 release 的 Agent Pod。可通过 `server.config.cluster.server.discovery.endpoints` 手动指定地址。使用 `agent.enabled: false` 只部署集群查询 Server 时，需要显式提供可达的 Agent 地址。跨 release 访问还需确保 Agent 的 NetworkPolicy 允许该 Server 访问 9090。

## API 和 MCP 令牌

默认使用 `API_TOKEN` 访问 HTTP API 和 MCP，Airlock 的上游 Bearer token 也使用该值。默认令牌可访问所有已配置来源。

需要给 Airlock 单独的只读查询令牌时，在 Secret 中添加 `API_TOKEN_AI`，并在 values 中替换整个令牌列表：

```yaml
server:
  config:
    server:
      auth:
        tokens:
        - name: api
          value: ${API_TOKEN}
          scopes: [api]
        - name: ai-readonly
          value: ${API_TOKEN_AI}
          scopes: [mcp]
          allowedSources: [files]
```

此时 Airlock 使用 `API_TOKEN_AI`。此前使用独立 MCP 令牌的部署可在升级前应用此覆盖。

## 配置

完整默认值见 [values.yaml](values.yaml)。

| 参数 | 用途 |
| --- | --- |
| `image.repository` / `image.tag` / `image.pullPolicy` | 镜像配置，生产环境设置明确版本 |
| `imagePullSecrets` | 镜像拉取 Secret 列表 |
| `existingSecret` | 当前命名空间中已创建的环境变量 Secret |
| `fullnameOverride` / `nameOverride` | 资源名称覆盖。默认 `fullnameOverride: strata`。设为空字符串可用 release 名作为资源名前缀 |
| `mode` | 集群共用的运行模式，默认 `hybrid`。通过一个值设置两个角色的模式 |
| `agent.enabled` / `server.enabled` | 独立启停两种角色 |
| `agent.config` / `server.config` | 对应角色的 Strata 配置，Helm 合并映射、替换列表。部署模式由顶层 `mode` 决定 |
| `agent.hostPath` / `agent.mountPath` | 节点来源目录和容器挂载目录 |
| `agent.temporarySizeLimit` | 临时卷容量 |
| `agent.priorityClassName` | 可选优先级类 |
| `server.replicaCount` | 查询服务副本数 |
| `service.type` / `service.port` | Server 服务类型和端口 |
| `networkPolicy.enabled` | 限制 Agent 9090 端口只允许本次安装的 Server 访问；8080 用于监控 |
| `agent.*` / `server.*` 下的 `resources`、`nodeSelector`、`tolerations`、`affinity` | 资源及调度配置 |
| `agent.*` / `server.*` 下的 `podAnnotations`、`podSecurityContext`、`securityContext` | Pod 注解及安全上下文 |

`agent.mountPath` 必须与 `agent.config.sources[].path` 一致。默认来源保留本地文件，Agent 沿用 Kubernetes 示例的特权权限并挂载宿主机 machine-id；请按节点权限需求调整 `agent.securityContext`。每个节点的同一来源目录应只由一个 Agent 扫描。

探针及端口固定为 HTTP 8080、RPC 9090，覆盖配置时保持对应监听地址一致。对外 HTTP 的 TLS 由网关或反向代理终止。内部 gRPC 使用 Bearer token，传输加密可由 Service Mesh 提供。修改 Secret 后需重启工作负载；配置变更会通过校验和触发滚动更新。NetworkPolicy 需要集群网络插件支持。

## 本地检查

```bash
helm lint charts
helm template strata charts -f values.local.yaml
```

## 接入 Airlock MCP Gateway

启用 `mcpGateway.enabled: true` 后，Chart 创建 HTTPRoute，将 Gateway 的
`/strata/mcp` 重写为 Strata Server 的 `/mcp`。Server 入站 NetworkPolicy 仅放行
该 Gateway 的 Envoy 代理访问 HTTP 端口。直接访问 Server 的 CLI、脚本和监控如需保留，
须为实际调用方配置额外入站规则。

部署到 `devops` 前，将 `devops` 加入现有 `mcp-gateway/mcp` Gateway 的
`mcp-https` listener 的 `allowedRoutes.namespaces` 选择器，保留已有命名空间。
确认 HTTPRoute 的 `Accepted` 和 `ResolvedRefs` 均为 `True`。

```yaml
# 合并到部署 values
mode: online
mcpGateway:
  enabled: true
```

在 Airlock 安装 Streamable HTTP 上游，复用现有 MCP Gateway 的 CA 和客户端证书。
将 Strata 令牌注入 Airlock 进程的 `STRATA_MCP_TOKEN`，默认使用 Strata 的
`API_TOKEN`，配置独立 MCP 令牌时使用对应凭据。

```yaml
upstreams:
  strata:
    transport: http
    endpoint: https://mcp.mcp-gateway.svc.cluster.local/strata/mcp
    secretRef: "env:STRATA_MCP_TOKEN"
```
