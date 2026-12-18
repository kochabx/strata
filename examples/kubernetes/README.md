# 在 devops 通过 MCP Gateway 接入 Strata

先确认 Strata Server 的 Service 为 `devops/strata:8080`，且
`mcp-gateway/mcp` 的 `mcp-https` listener 允许绑定来自 `devops` 的
HTTPRoute。Gateway 证书须覆盖 `mcp.mcp-gateway.svc.cluster.local`。

应用 [HTTPRoute](mcp-httproute.yaml)，确认对应 Gateway 的
`Accepted` 和 `ResolvedRefs` 均为 `True`：

```bash
kubectl apply -f examples/kubernetes/mcp-httproute.yaml
kubectl -n devops describe httproute strata-mcp
```

将下面的配置合并到 Airlock 的上游配置，并复用现有的 Gateway CA
和 mTLS 客户端证书。为 Airlock 注入 `STRATA_MCP_TOKEN`，使用 Strata
默认的 `API_TOKEN`，或使用单独配置的 MCP 令牌。

```yaml
upstreams:
  strata:
    transport: http
    endpoint: https://mcp.mcp-gateway.svc.cluster.local/strata/mcp
    allowPrivateNetwork: true
    secretRef: "env:STRATA_MCP_TOKEN"
```

确认 Airlock 能经 Gateway 调用 `search_content` 后，应用
[NetworkPolicy](mcp-networkpolicy.yaml)：

```bash
kubectl apply -f examples/kubernetes/mcp-networkpolicy.yaml
```

该策略只放行指定 Gateway 的 Envoy 代理访问 Strata Server 的 TCP 8080，
覆盖 MCP、HTTP API 和监控端点。应用后再次验证 Airlock 工具调用成功，
并从普通 Pod 验证直连 `http://strata.devops.svc:8080/health` 失败。
隔离需要 CNI 支持 NetworkPolicy，并且其他策略没有为这些 Server Pod 额外放行。
