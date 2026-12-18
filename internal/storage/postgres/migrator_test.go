package postgres

import (
	"context"
	"testing"
)

func TestMigratorRejectsNilDatabase(t *testing.T) {
	if err := NewMigrator(nil).Migrate(context.Background()); err == nil {
		t.Fatal("nil database accepted")
	}
}
