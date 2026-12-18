package cmd

import (
	"os"

	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

// addRemoteFlags lets read commands target an strata server instead of the
// local configuration. STRATA_SERVER and STRATA_TOKEN provide the defaults.
func addRemoteFlags(cmd *cobra.Command) {
	cmd.Flags().String(flagServer, os.Getenv("STRATA_SERVER"), "远程 strata server 地址（默认读取 STRATA_SERVER；令牌读取 STRATA_TOKEN）")
}

func withReadRuntime(cmd *cobra.Command, fn func(*app.ReadRuntime) error) error {
	server, _ := cmd.Flags().GetString(flagServer)
	runtime, cleanup, err := app.NewReadRuntime(cmd.Context(), configPath(cmd), server, os.Getenv("STRATA_TOKEN"))
	if err != nil {
		return err
	}
	defer cleanup()
	return fn(runtime)
}

func remoteMode(cmd *cobra.Command) bool {
	server, _ := cmd.Flags().GetString(flagServer)
	return server != ""
}
