package strata

import "testing"

func TestBuildObjectNamePlacesFingerprintBeforeOriginalName(t *testing.T) {
	got, err := BuildObjectName("service", "app.log", "abc123", true)
	if err != nil {
		t.Fatalf("BuildObjectName() error = %v", err)
	}
	if got != "service/abc123.app.log.zst" {
		t.Fatalf("remote name = %q, want service/abc123.app.log.zst", got)
	}
}

func TestBuildObjectNameWithoutCompression(t *testing.T) {
	got, err := BuildObjectName("service", "app.log", "abc123", false)
	if err != nil {
		t.Fatalf("BuildObjectName() error = %v", err)
	}
	if got != "service/abc123.app.log" {
		t.Fatalf("remote name = %q, want service/abc123.app.log", got)
	}
}
