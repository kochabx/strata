package main

import (
	"os"

	"github.com/kochabx/strata/cmd"
	"github.com/kochabx/strata/internal/output"
)

func main() {
	if err := cmd.Execute(); err != nil {
		output.Error(os.Stderr, "%v", err)
		os.Exit(1)
	}
}
