package cmd

import (
	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

// newMigrateCommand initializes the current database schema.
func newMigrateCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "migrate",
		Short: "初始化归档元数据库结构",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return withMigrateRuntime(cmd, func(runtime *app.MigrateRuntime) error {
				if err := runtime.Migrator.Migrate(cmd.Context()); err != nil {
					return err
				}
				return writeSuccess(cmd, "数据库结构初始化成功")
			})
		},
	}
}
