package cmd

import (
	"log/slog"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

// The root pre-run hook owns process logging. Providers and use cases never
// reconfigure the global logger; --debug takes precedence over the file level.
func initializeCommandLogging(cmd *cobra.Command) error {
	logLevel, err := app.LogLevel(cmd.Context(), configPath(cmd))
	if err != nil {
		return err
	}
	var level slog.Level
	if logLevel == "fatal" {
		level = slog.LevelError + 4
	} else if err := level.UnmarshalText([]byte(logLevel)); err != nil {
		return err
	}
	configureLogger(cmd, level)
	return nil
}

// initializeDefaultLogging is used when no configuration file is loaded.
func initializeDefaultLogging(cmd *cobra.Command) error {
	configureLogger(cmd, slog.LevelInfo)
	return nil
}

func configureLogger(cmd *cobra.Command, defaultLevel slog.Level) {
	level := defaultLevel
	if debug, _ := cmd.Flags().GetBool(flagDebug); debug {
		level = slog.LevelDebug
	}
	w := cmd.ErrOrStderr()
	asJSON := jsonOutput(cmd)
	log.SetDefault(log.New(log.WithLevel(level), log.WithWriter(w), log.WithNoColor(asJSON || !output.ColorEnabled(w))))
}
