package cmd

import (
	"fmt"
	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

func init() {
	rootCmd.AddCommand(
		&cobra.Command{
			GroupID: serviceGroup,
			Use:     "agent",
			Short:   "运行节点归档与本地热读服务",
			Long:    "运行节点数据面：自动归档、磁盘水位调度、/health /ready /metrics 监控端口；启用 cluster.enabled 时同时开放内网热读 RPC 并注册节点租约。",
			Args:    cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				return app.RunAgent(cmd.Context(), configPath(cmd))
			},
		},
	)
	var stdio bool
	var allowedSources []string
	server := &cobra.Command{
		GroupID: serviceGroup,
		Use:     "server",
		Short:   "运行查询 API 与 MCP 服务",
		Long:    "通过 HTTP 提供只读查询 API 和 MCP。传入 --stdio 时直接通过标准输入输出提供 MCP 查询。",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if stdio {
				return app.RunMCP(cmd.Context(), configPath(cmd), allowedSources)
			}
			if len(allowedSources) != 0 {
				return fmt.Errorf("--allow-source requires --stdio")
			}
			return app.RunServer(cmd.Context(), configPath(cmd))
		},
	}
	server.Flags().BoolVar(&stdio, "stdio", false, "通过标准输入输出提供 MCP 查询")
	server.Flags().StringArrayVar(&allowedSources, "allow-source", nil, "限制 stdio 可访问的来源，可重复指定")
	rootCmd.AddCommand(server)
}
