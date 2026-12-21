package cmd

import (
	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

// Top-level command groups (plan §2.1, layout B).
const (
	serviceGroup = "service" // long-running roles
	fileGroup    = "file"    // archive, restore and read files
	systemGroup  = "system"  // checks, storage and operations
)

// rootCmd 代表命令行工具的根命令
var rootCmd = &cobra.Command{
	Use:           "strata",
	Short:         "在线检索与对象存储归档工具",
	SilenceUsage:  true,
	SilenceErrors: true,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		if cmd.Name() == "help" || cmd.Name() == "version" || cmd.Name() == "check" ||
			(!cmd.Flags().Changed(flagConfig) && cmd.Flags().Lookup(flagServer) != nil && remoteMode(cmd)) {
			return initializeDefaultLogging(cmd)
		}
		ctx, err := app.WithConfigSnapshot(cmd.Context(), configPath(cmd))
		if err != nil {
			return err
		}
		cmd.SetContext(ctx)
		return initializeCommandLogging(cmd)
	},
}

// Execute adds all child commands to the root command and sets flags appropriately.
// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() error {
	return rootCmd.Execute()
}

func init() {
	rootCmd.CompletionOptions.DisableDefaultCmd = true
	rootCmd.AddGroup(
		&cobra.Group{ID: serviceGroup, Title: "服务命令："},
		&cobra.Group{ID: fileGroup, Title: "文件命令："},
		&cobra.Group{ID: systemGroup, Title: "系统命令："},
	)
	rootCmd.SetHelpCommandGroupID(systemGroup)
	rootCmd.SetHelpTemplate(commandHelpTemplate)
	rootCmd.SetUsageTemplate(commandUsageTemplate)
	// 定义根命令标志
	AddRootFlags(rootCmd)
	rootCmd.PersistentFlags().VarP(new(outputFormat), "output", "o", "输出格式：text / json / ndjson")
	rootCmd.PersistentFlags().BoolP("help", "h", false, "显示帮助信息")
}

func configPath(cmd *cobra.Command) string {
	path, err := cmd.Flags().GetString(flagConfig)
	if err != nil {
		return ""
	}
	return path
}

func withMigrateRuntime(cmd *cobra.Command, fn func(*app.MigrateRuntime) error) error {
	runtime, cleanup, err := app.NewMigrateRuntime(cmd.Context(), configPath(cmd))
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	return fn(runtime)
}

func withPushRuntime(cmd *cobra.Command, fn func(*app.PushRuntime) error) error {
	runtime, cleanup, err := app.NewPushRuntime(cmd.Context(), configPath(cmd))
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	return fn(runtime)
}

func withPullRuntime(cmd *cobra.Command, fn func(*app.PullRuntime) error) error {
	runtime, cleanup, err := app.NewPullRuntime(cmd.Context(), configPath(cmd))
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	return fn(runtime)
}
