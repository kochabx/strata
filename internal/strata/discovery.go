package strata

import "time"

type DiscoveryFilter struct {
	Configure func(*SourceFile)
	Root      string
	MinAge    time.Duration
	MinIdle   time.Duration
	// IncludeUnqualified admits cleanup candidates even before upload age gates.
	IncludeUnqualified     func(*SourceFile) bool
	Path                   string
	EnforceTimeConstraints EnforceTimeConstraints
}

type EnforceTimeConstraints struct {
	CreationAge     bool
	ModificationAge bool
}
