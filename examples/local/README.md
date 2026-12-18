# 本地运行示例

从仓库根目录执行。示例使用临时日志目录，HTTP 和 gRPC 均绑定本机回环地址。

```bash
make build
export STRATA_EXAMPLE_DIR="$(mktemp -d)"
mkdir -p "$STRATA_EXAMPLE_DIR/logs"
printf 'INFO service started\nERROR request timed out\n' > "$STRATA_EXAMPLE_DIR/logs/app.log"
```

## 纯在线

[online.yaml](online.yaml) 直接读取本地日志，无需数据库和对象存储。

```bash
./bin/strata -c examples/local/online.yaml check
./bin/strata -c examples/local/online.yaml ls --source logs
./bin/strata -c examples/local/online.yaml search 'timed out' --source logs -C 1
./bin/strata -c examples/local/online.yaml cat --source logs --file app.log --tail 1
```

也可运行 `./bin/strata -c examples/local/online.yaml run`，在另一个终端访问 `http://127.0.0.1:18080`。查询端点见 [HTTP 示例](../../docs/api.md#在线文件与归档统一查询)。

## Agent 和 Server

Agent 和 Server 共用 [online.yaml](online.yaml)。Agent 通过 gRPC 提供本地热读，Server 通过配置中的静态端点发现它。两进程需要相同令牌。先停止占用 18080 端口的单机服务。

```bash
CLUSTER_TOKEN="$(openssl rand -hex 24)"
CLUSTER_ENABLED=true CLUSTER_TOKEN="$CLUSTER_TOKEN" SERVER_HTTP_ADDRESS=127.0.0.1:18081 ./bin/strata -c examples/local/online.yaml agent &
agent_pid=$!
CLUSTER_ENABLED=true CLUSTER_TOKEN="$CLUSTER_TOKEN" ./bin/strata -c examples/local/online.yaml server &
server_pid=$!
```

如果本机端口已占用，可调整配置里的监听地址。修改 gRPC 端口时，同时更新 Server 的发现地址。两个监控端点就绪后查询节点、检索日志，再停止示例服务。

```bash
curl --fail http://127.0.0.1:18081/ready  # Agent
curl --fail http://127.0.0.1:18080/ready  # Server
CLUSTER_ENABLED=true CLUSTER_TOKEN="$CLUSTER_TOKEN" ./bin/strata -c examples/local/online.yaml check --role server
./bin/strata admin nodes --server http://127.0.0.1:18080
./bin/strata search 'timed out' --source logs --server http://127.0.0.1:18080
kill "$server_pid" "$agent_pid"
wait "$server_pid" "$agent_pid"
```

## 混合归档与恢复

[hybrid.yaml](hybrid.yaml) 使用仓库的 [PostgreSQL 与 SeaweedFS 示例服务](../services/compose.yaml)。需要 Docker Compose 和 AWS CLI。以下凭证用于本地示例。首次启动对象存储后，等待下方的端口检查成功再创建桶。

```bash
docker compose -p strata-local -f examples/services/compose.yaml up -d --wait

export DATABASE_PASSWORD=strata-test-only
export STORAGE_S3_BUCKET=strata-example
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1
curl --silent --show-error --retry 10 --retry-connrefused --output /dev/null http://127.0.0.1:58333/
aws --endpoint-url http://127.0.0.1:58333 s3 mb "s3://$STORAGE_S3_BUCKET"

./bin/strata -c examples/local/hybrid.yaml admin migrate
./bin/strata -c examples/local/hybrid.yaml check
./bin/strata -c examples/local/hybrid.yaml push --source logs --dry-run
./bin/strata -c examples/local/hybrid.yaml push --source logs
./bin/strata -c examples/local/hybrid.yaml ls --scope archived --source logs
./bin/strata -c examples/local/hybrid.yaml search 'timed out' --scope all --source logs --range 1h
./bin/strata -c examples/local/hybrid.yaml pull --source logs --file app.log
cat "$STRATA_EXAMPLE_DIR/restored/logs/app.log"
```

归档模式复用 [hybrid.yaml](hybrid.yaml) 中的数据库、S3 和来源配置。用 `MODE=archive` 切换模式。

```bash
MODE=archive ./bin/strata -c examples/local/hybrid.yaml ls --source logs
MODE=archive ./bin/strata -c examples/local/hybrid.yaml search 'timed out' --source logs --range 1h
```

### 混合集群

Agent 和 Server 共用 [hybrid.yaml](hybrid.yaml)，复用上一步的 PostgreSQL 与 S3。Agent 注册 gRPC 租约，Server 通过共享数据库发现节点。停止占用 18080 或 18081 的进程，再运行：

```bash
CLUSTER_TOKEN="$(openssl rand -hex 24)"
CLUSTER_ENABLED=true CLUSTER_TOKEN="$CLUSTER_TOKEN" SERVER_HTTP_ADDRESS=127.0.0.1:18081 ./bin/strata -c examples/local/hybrid.yaml agent &
agent_pid=$!
CLUSTER_ENABLED=true CLUSTER_TOKEN="$CLUSTER_TOKEN" ./bin/strata -c examples/local/hybrid.yaml server &
server_pid=$!
```

用 `strata admin nodes --server http://127.0.0.1:18080` 检查 Agent 是否注册成功。Kubernetes 默认部署也采用这套协议，见 [Helm 部署](../../charts/README.md)。

完成后先停止 Agent 和 Server，再关闭本示例专用的容器并删除其卷。临时日志和恢复文件留在 `$STRATA_EXAMPLE_DIR`。

```bash
kill "$server_pid" "$agent_pid"
wait "$server_pid" "$agent_pid"
docker compose -p strata-local -f examples/services/compose.yaml down --volumes
```

`online` 模式下，纯本地查询需要配置 `sources`。独立 Server 启用集群时需要配置 `cluster.server.discovery.endpoints`。内部 gRPC 使用共享 Bearer token。
