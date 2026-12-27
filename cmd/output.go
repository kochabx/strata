package cmd

import (
	"fmt"

	"github.com/kochabx/strata/internal/output"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

func warnNodes(cmd *cobra.Command, warnings []strata.NodeWarning) {
	for _, w := range warnings {
		_ = output.Warn(cmd.ErrOrStderr(), "节点 %s 未响应：%s", w.MachineID, w.Error)
	}
}

const (
	flagOutput     = "output"
	flagConfig     = "config"
	flagDebug      = "debug"
	flagServer     = "server"
	flagScope      = "scope"
	flagCursor     = "cursor"
	flagMode       = "mode"
	flagDecompress = "decompress"
	flagNoTruncate = "no-truncate"
)

func jsonOutput(cmd *cobra.Command) bool {
	format, _ := cmd.Flags().GetString(flagOutput)
	return format == output.FormatJSON || format == output.FormatNDJSON
}

func newResultEncoder(cmd *cobra.Command) *output.ResultEncoder {
	format, _ := cmd.Flags().GetString(flagOutput)
	return output.NewResultEncoder(cmd.OutOrStdout(), format)
}

// outputFormat validates the flag during parsing, including commands with custom hooks.
type outputFormat string

func (f *outputFormat) String() string { return string(*f) }
func (f *outputFormat) Type() string   { return "string" }
func (f *outputFormat) Set(value string) error {
	switch value {
	case output.FormatText, output.FormatJSON, output.FormatNDJSON:
		*f = outputFormat(value)
		return nil
	default:
		return fmt.Errorf("输出格式必须为 text、json 或 ndjson")
	}
}

func writeSuccess(cmd *cobra.Command, message string) error {
	if jsonOutput(cmd) {
		return newResultEncoder(cmd).Encode(struct {
			Success bool   `json:"success"`
			Message string `json:"message"`
		}{Success: true, Message: message})
	}
	return output.Success(cmd.OutOrStdout(), "%s", message)
}

func cursorHint(cmd *cobra.Command, label, cursor string) error {
	snippet := "--" + flagCursor + " " + cursor
	text := label + snippet
	if !jsonOutput(cmd) {
		text = output.CommandHint(label, snippet)
	}
	return output.Text(cmd.ErrOrStderr(), text+"\n")
}
