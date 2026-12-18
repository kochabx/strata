package cmd

import (
	"time"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

func newNodesCommand() *cobra.Command {
	command := &cobra.Command{
		Use:   "nodes",
		Short: "列出在线 Agent 节点及其来源与租约",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withReadRuntime(cmd, func(runtime *app.ReadRuntime) error {
				nodes, err := runtime.Reader.ListNodes(cmd.Context())
				if err != nil {
					return err
				}
				if jsonOutput(cmd) {
					return newResultEncoder(cmd).Encode(nodes)
				}
				if len(nodes) == 0 {
					return output.Notice(cmd.OutOrStdout(), "暂无在线节点")
				}
				return output.Text(cmd.OutOrStdout(), output.Nodes(nodes, time.Now(), output.Options{Width: output.TerminalWidth(cmd.OutOrStdout())}))
			})
		},
	}
	addRemoteFlags(command)
	return command
}
