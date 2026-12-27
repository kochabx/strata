package cmd

import (
	"bufio"
	"errors"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

func newCatCommand() *cobra.Command {
	var id, from int64
	var lines, tail int
	var source, name, machine, location string
	var raw bool
	command := &cobra.Command{
		GroupID: fileGroup,
		Use:     "cat",
		Short:   "读取在线或已归档文件的行区间或末尾",
		Long:    "按归档 ID（--id）或来源与文件名（-a/-f）读取文件；未指定 --location 时优先读取在线文件，不存在则回退到最新归档。",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if id == 0 && (source == "" || name == "") {
				return errors.New("请指定 --id，或同时指定 -a/--source 与 -f/--file")
			}
			if tail < 0 || lines < 0 || from < 0 {
				return errors.New("--from、--lines 与 --tail 不能为负数")
			}
			req := app.ReadRequest{
				ArchiveID: id,
				Location:  strata.Location(location),
				MachineID: machine,
				Source:    source,
				Name:      name,
				Raw:       raw,
			}
			return withReadRuntime(cmd, func(runtime *app.ReadRuntime) error {
				asJSON := jsonOutput(cmd)
				encoder := newResultEncoder(cmd)
				bw := bufio.NewWriterSize(cmd.OutOrStdout(), 64<<10)
				defer bw.Flush()
				emit := func(result strata.ReadResult) error {
					if asJSON {
						return encoder.Encode(result)
					}
					for _, line := range result.Lines {
						if _, err := bw.WriteString(line.Text); err != nil {
							return err
						}
						if err := bw.WriteByte('\n'); err != nil {
							return err
						}
					}
					return nil
				}
				if tail > 0 {
					req.Tail = tail
					result, err := runtime.Reader.Read(cmd.Context(), req)
					if err != nil {
						return err
					}
					return emit(result)
				}
				// Page through the file; --lines 0 reads to the end.
				req.From = max(from, 1)
				remaining := lines
				for {
					req.Count = 1000
					if lines > 0 {
						req.Count = min(remaining, 1000)
					}
					result, err := runtime.Reader.Read(cmd.Context(), req)
					if err != nil {
						return err
					}
					if err := emit(result); err != nil {
						return err
					}
					if len(result.Lines) < req.Count {
						return nil
					}
					remaining -= len(result.Lines)
					if lines > 0 && remaining <= 0 {
						return nil
					}
					req.From += int64(len(result.Lines))
					// Keep reading the same file the first page resolved to.
					if req.ArchiveID == 0 && result.File.ID > 0 {
						req.ArchiveID = result.File.ID
					} else if result.File.Location == strata.LocationLive {
						req.Location, req.MachineID = strata.LocationLive, result.File.MachineID
					}
				}
			})
		},
	}
	command.Flags().Int64Var(&id, "id", 0, "归档 ID")
	command.Flags().StringVarP(&source, "source", "a", "", "来源名称")
	command.Flags().StringVarP(&name, "file", "f", "", "文件名（来源内相对路径）")
	command.Flags().StringVar(&machine, "machine", "", "机器 ID（多个节点提供同一来源时必填）")
	command.Flags().StringVar(&location, "location", "", "live（在线文件）或 archived（最新归档）")
	command.Flags().Int64Var(&from, "from", 1, "起始行号")
	command.Flags().IntVarP(&lines, "lines", "n", 0, "读取行数（0 表示读到末尾）")
	command.Flags().IntVar(&tail, "tail", 0, "只输出最后 N 行（最多 1000）")
	command.Flags().BoolVar(&raw, "raw", false, "跳过脱敏（仅本地配置模式）")
	addRemoteFlags(command)
	return command
}
