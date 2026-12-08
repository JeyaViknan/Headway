package db_test

import (
	"context"
	"testing"

	"github.com/jeyaviknan/headway/internal/db"
	"github.com/jeyaviknan/headway/internal/db/dbtest"
)

// Migrations must be safe to run on every start: the second run applies nothing.
func TestMigrateIsIdempotent(t *testing.T) {
	pool := dbtest.New(t) // already migrated once
	applied, err := db.Migrate(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 0 {
		t.Fatalf("second run applied %v, want nothing", applied)
	}
}
