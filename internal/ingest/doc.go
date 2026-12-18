// Package archive plans and executes file archives, restores selected versions,
// and implements query and reconciliation use cases.
// Ports live with their consumers; storage and filesystem adapters depend on the
// shared domain contracts, never the other way around. Job tracking is private
// to this package, while JobStatus is part of its query API.
package ingest
