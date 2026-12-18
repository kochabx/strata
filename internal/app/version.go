package app

import "runtime"

// Build metadata, set with -ldflags "-X github.com/kochabx/strata/internal/app.Version=... -X ...Commit=...".
var (
	Version = "dev"
	Commit  = "unknown"
)

// BuildInfo describes this binary.
type BuildInfo struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	GoVersion string `json:"go_version"`
	Platform  string `json:"platform"`
}

func Build() BuildInfo {
	return BuildInfo{Version: Version, Commit: Commit, GoVersion: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH}
}
