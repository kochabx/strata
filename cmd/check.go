package cmd

import (
	"fmt"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

func init() {
	var role string
	command := &cobra.Command{
		GroupID: systemGroup,
		Use:     "check",
		Short:   "按角色自检配置、数据库、对象存储、源目录权限与集群",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			results := app.Check(cmd.Context(), configPath(cmd), role)
			failed, nameWidth := 0, 0
			for _, r := range results {
				nameWidth = max(nameWidth, output.DisplayWidth(r.Name))
				if !r.OK {
					failed++
				}
			}
			if jsonOutput(cmd) {
				if err := newResultEncoder(cmd).Encode(results); err != nil {
					return err
				}
			} else {
				for _, r := range results {
					if err := output.Text(cmd.OutOrStdout(), output.Check(r.Name, r.OK, r.Detail, nameWidth)); err != nil {
						return err
					}
				}
				summary := fmt.Sprintf("%d/%d 项检查通过", len(results), len(results))
				if failed > 0 {
					summary = fmt.Sprintf("%d/%d 项检查未通过", failed, len(results))
				}
				if err := output.Text(cmd.OutOrStdout(), "\n"+output.Heading(summary)+"\n"); err != nil {
					return err
				}
			}
			if failed > 0 {
				return fmt.Errorf("%d 项检查未通过", failed)
			}
			return nil
		},
	}
	command.Flags().StringVar(&role, "role", app.RoleRun, "检查的运行角色：run / agent / server")
	rootCmd.AddCommand(command)
}
