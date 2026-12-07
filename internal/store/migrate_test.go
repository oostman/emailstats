package store_test

import (
	"context"
	"os"
	"reflect"
	"testing"

	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testutil"
)

func TestMigrate_CreatesSchemaAndIsIdempotent(t *testing.T) {
	db := testutil.NewDB(t, nil)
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
	if applied != 2 {
		t.Errorf("applied migrations = %d, want 2", applied)
	}
}

func TestMigratePreservesExistingImport(t *testing.T) {
	ctx := t.Context()
	db := testutil.NewDB(t, nil)
	initial, err := os.ReadFile("migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(initial)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE schema_migrations (version text PRIMARY KEY);
		INSERT INTO schema_migrations VALUES ('001_init.sql');
		INSERT INTO sources (id, uri) VALUES (41, 'file:///archive.tar.gz');
		INSERT INTO runs (state, source_id, lease_until, total_files, files_processed, unique_emails)
		VALUES ('finished', 41, now(), 2, 2, 1);
		INSERT INTO emails (hash, sender, subject, source_id, path)
		VALUES (decode('aa', 'hex'), 'kay@enron.com', 'Subject', 41, 'maildir/example/1');
	`); err != nil {
		t.Fatal(err)
	}

	if err := store.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}

	s := store.New(db)
	run, err := s.LatestRun(ctx)
	if err != nil || run == nil || run.State != store.StateFinished || run.UniqueEmails != 1 || run.FilesProcessed != 2 {
		t.Fatalf("LatestRun() = %+v, %v; want finished import with one unique email and two files", run, err)
	}
	top, err := s.TopSenders(ctx, 10)
	want := []store.SenderCount{{Sender: "kay@enron.com", Emails: 1}}
	if err != nil || !reflect.DeepEqual(top, want) {
		t.Errorf("TopSenders() = %v, %v; want %v built from the existing emails", top, err, want)
	}
}
