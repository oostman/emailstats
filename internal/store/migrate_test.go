package store_test

import (
	"context"
	"testing"

	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testdb"
)

func TestMigrate_CreatesSchemaAndIsIdempotent(t *testing.T) {
	db := testdb.New(t, nil)
	ctx := context.Background()

	for i := range 2 {
		if err := store.Migrate(ctx, db); err != nil {
			t.Fatalf("Migrate() run %d: %v", i+1, err)
		}
	}

	for _, table := range []string{"sources", "emails", "sender_counts", "runs"} {
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&n); err != nil {
			t.Errorf("table %s missing: %v", table, err)
		}
	}
	var applied int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != 1 {
		t.Errorf("applied migrations = %d, want 1", applied)
	}
}
