package cmd

import (
	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

// runCmd 代表 run 命令，单进程同时运行归档与查询服务
var runCmd = &cobra.Command{
	GroupID: serviceGroup,
	Use:     "run",
	Short:   "单进程同时运行归档与查询服务（agent + server）",
	RunE: func(cmd *cobra.Command, args []string) error {
		return app.RunApp(cmd.Context(), configPath(cmd))
	},
}

func init() {
	rootCmd.AddCommand(runCmd)
}
