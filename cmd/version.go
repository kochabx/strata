package cmd

import (
	"strings"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

func init() {
	// Global -v/--version; cobra handles it before any configuration loads.
	rootCmd.Version = app.Build().Version
	rootCmd.Flags().BoolP("version", "v", false, "显示版本信息")
	cobra.AddTemplateFunc("strataVersion", versionText)
	rootCmd.SetVersionTemplate(`{{strataVersion .}}`)
}

// versionText honours -o json like every other command.
func versionText(cmd *cobra.Command) string {
	info := app.Build()
	if jsonOutput(cmd) {
		var out strings.Builder
		_ = output.NewResultEncoder(&out, output.FormatJSON).Encode(info)
		return out.String()
	}
	text := output.Brand() + " " + output.VersionBadge(info.Version) + "  " +
		output.Muted("commit "+info.Commit+" · "+info.GoVersion+" · "+info.Platform)
	return output.Styled(cmd.OutOrStdout(), text) + "\n"
}
