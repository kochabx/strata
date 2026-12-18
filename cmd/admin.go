package cmd

import "github.com/spf13/cobra"

func newAdminCommand() *cobra.Command {
	admin := &cobra.Command{
		Use:     "admin",
		Short:   "数据库初始化、任务审计、回收重试与在线节点",
		GroupID: systemGroup,
	}
	admin.AddCommand(newMigrateCommand(), newJobsCommand(), newReclaimCommand(), newNodesCommand())
	return admin
}

func init() { rootCmd.AddCommand(newAdminCommand()) }
