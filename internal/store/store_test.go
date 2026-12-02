package store_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testdb"
)

type dbProvider struct{ db *sql.DB }

func (p dbProvider) DB() *sql.DB { return p.db }

func newStore(t *testing.T) (*store.Store, int64) {
	t.Helper()
	db := testdb.New(t, store.Migrate)
	s := store.New(dbProvider{db})
	srcID, err := s.EnsureSource(context.Background(), "file:///data/enron.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	return s, srcID
}

func item(name, sender string) store.Item {
	return store.Item{
		Hash:    sha256.Sum256([]byte(name)),
		Sender:  sender,
		Subject: name,
		Path:    "maildir/x/inbox/" + name,
	}
}

func mustStart(t *testing.T, s *store.Store, src int64, force bool) int64 {
	t.Helper()
	id, err := s.StartRun(context.Background(), src, force, time.Minute)
	if err != nil {
		t.Fatalf("StartRun(force=%v) error = %v", force, err)
	}
	return id
}

func TestInsertBatch_CountsEachEmailOnce(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	run := mustStart(t, s, src, false)

	batch := []store.Item{
		item("a", "kay@enron.com"),
		item("b", "kay@enron.com"),
		item("a", "kay@enron.com"), // duplicate of the first, even within the batch
		item("c", "vince@enron.com"),
		item("d", ""), // unknown sender: stored but not counted per sender
	}

	tests := []struct {
		name         string
		wantInserted int64
	}{
		{"first time stores the unique emails", 4},
		{"retrying the same batch stores nothing", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := s.InsertBatch(ctx, run, src, batch, len(batch), 0)
			if err != nil {
				t.Fatalf("InsertBatch() error = %v", err)
			}
			if got != tt.wantInserted {
				t.Errorf("inserted = %d, want %d", got, tt.wantInserted)
			}
			top, err := s.TopSenders(ctx, 10)
			if err != nil {
				t.Fatal(err)
			}
			want := []store.SenderCount{{Sender: "kay@enron.com", Emails: 2}, {Sender: "vince@enron.com", Emails: 1}}
			if !reflect.DeepEqual(top, want) {
				t.Errorf("TopSenders() = %v, want %v", top, want)
			}
			if n, _ := s.UniqueEmails(ctx); n != 4 {
				t.Errorf("UniqueEmails() = %d, want 4", n)
			}
		})
	}

	r, err := s.LatestRun(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.FilesProcessed != int64(2*len(batch)) {
		t.Errorf("FilesProcessed = %d, want %d", r.FilesProcessed, 2*len(batch))
	}
}

func TestInsertBatch_ConcurrentBatchesWithOverlappingHashes(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	run := mustStart(t, s, src, false)

	const size = 300
	forward := make([]store.Item, size)
	for i := range forward {
		forward[i] = item(fmt.Sprintf("e%03d", i), fmt.Sprintf("s%d@x.com", i%7))
	}
	backward := make([]store.Item, size)
	for i := range forward {
		backward[size-1-i] = forward[i]
	}

	for round := range 5 {
		if round > 0 {
			if err := s.FinishRun(ctx, run); err != nil {
				t.Fatal(err)
			}
			run = mustStart(t, s, src, true)
		}
		errs := make(chan error, 2)
		for _, batch := range [][]store.Item{forward, backward} {
			go func() {
				_, err := s.InsertBatch(ctx, run, src, batch, len(batch), 0)
				errs <- err
			}()
		}
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatalf("round %d: InsertBatch() error = %v", round, err)
			}
		}
		if n, _ := s.UniqueEmails(ctx); n != size {
			t.Fatalf("round %d: UniqueEmails() = %d, want %d", round, n, size)
		}
		var total int64
		top, _ := s.TopSenders(ctx, 10)
		for _, c := range top {
			total += c.Emails
		}
		if total != size {
			t.Fatalf("round %d: sender counts sum = %d, want %d", round, total, size)
		}
	}
}

func TestInsertBatch_RecordsSkippedFilesWithoutItems(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	run := mustStart(t, s, src, false)

	if _, err := s.InsertBatch(ctx, run, src, nil, 3, 3); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}
	r, _ := s.LatestRun(ctx)
	if r.FilesProcessed != 3 || r.Skipped != 3 {
		t.Errorf("FilesProcessed/Skipped = %d/%d, want 3/3", r.FilesProcessed, r.Skipped)
	}
}

func TestInsertBatch_LostRunWritesNothing(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	run := mustStart(t, s, src, false)
	if err := s.FailRun(ctx, run, "taken over"); err != nil {
		t.Fatal(err)
	}

	_, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com")}, 1, 0)

	if !errors.Is(err, store.ErrRunLost) {
		t.Fatalf("InsertBatch() error = %v, want ErrRunLost", err)
	}
	if n, _ := s.UniqueEmails(ctx); n != 0 {
		t.Errorf("UniqueEmails() = %d, want 0 (rolled back)", n)
	}
	if top, _ := s.TopSenders(ctx, 10); len(top) != 0 {
		t.Errorf("TopSenders() = %v, want none (rolled back)", top)
	}
}

func TestStartRun(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name      string
		prepare   func(t *testing.T, s *store.Store, src int64)
		force     bool
		wantErr   error
		wantEmail int64 // emails left after StartRun
	}{
		{
			name:      "first run",
			prepare:   func(*testing.T, *store.Store, int64) {},
			wantEmail: 0,
		},
		{
			name: "rejected while another run is running",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				mustStart(t, s, src, false)
			},
			wantErr: store.ErrRunActive,
		},
		{
			name: "rejected force while running keeps emails",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				run := mustStart(t, s, src, false)
				if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com")}, 1, 0); err != nil {
					t.Fatal(err)
				}
			},
			force:     true,
			wantErr:   store.ErrRunActive,
			wantEmail: 1,
		},
		{
			name: "rejected after finished without force",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				finishWithEmail(t, s, src)
			},
			wantErr:   store.ErrAlreadyFinished,
			wantEmail: 1,
		},
		{
			name: "force after finished discards emails",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				finishWithEmail(t, s, src)
			},
			force:     true,
			wantEmail: 0,
		},
		{
			name: "resumes after failure keeping emails",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				run := mustStart(t, s, src, false)
				if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com")}, 1, 0); err != nil {
					t.Fatal(err)
				}
				if err := s.FailRun(ctx, run, "boom"); err != nil {
					t.Fatal(err)
				}
			},
			wantEmail: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, src := newStore(t)
			tt.prepare(t, s, src)

			_, err := s.StartRun(ctx, src, tt.force, time.Minute)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("StartRun() error = %v, want %v", err, tt.wantErr)
			}
			if n, _ := s.UniqueEmails(ctx); n != tt.wantEmail {
				t.Errorf("UniqueEmails() = %d, want %d", n, tt.wantEmail)
			}
		})
	}
}

func finishWithEmail(t *testing.T, s *store.Store, src int64) {
	t.Helper()
	ctx := context.Background()
	run := mustStart(t, s, src, false)
	if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com")}, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRun(ctx, run); err != nil {
		t.Fatal(err)
	}
}

func TestStartRun_TakesOverStaleRun(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	stale := mustStart(t, s, src, false)

	time.Sleep(1200 * time.Millisecond)
	if _, err := s.StartRun(ctx, src, false, time.Second); err != nil {
		t.Fatalf("StartRun() error = %v, want it to take over the stale run", err)
	}

	if err := s.Heartbeat(ctx, stale); !errors.Is(err, store.ErrRunLost) {
		t.Errorf("Heartbeat() on taken-over run error = %v, want ErrRunLost", err)
	}
}

func TestRunProgress(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)

	if r, err := s.LatestRun(ctx); err != nil || r != nil {
		t.Fatalf("LatestRun() = %v, %v, want nil, nil before any run", r, err)
	}
	run := mustStart(t, s, src, false)
	if err := s.SetTotalFiles(ctx, run, 10); err != nil {
		t.Fatal(err)
	}
	if err := s.Heartbeat(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	r, err := s.LatestRun(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.State != store.StateFinished || r.TotalFiles == nil || *r.TotalFiles != 10 || r.FinishedAt == nil {
		t.Errorf("LatestRun() = %+v, want finished with total 10 and a finish time", r)
	}
	if err := s.FinishRun(ctx, run); !errors.Is(err, store.ErrRunLost) {
		t.Errorf("FinishRun() twice error = %v, want ErrRunLost", err)
	}
}

func TestTopSenders_OrderAndLimit(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	run := mustStart(t, s, src, false)

	var items []store.Item
	add := func(sender string, n int) {
		for i := range n {
			items = append(items, item(fmt.Sprintf("%s-%d", sender, i), sender))
		}
	}
	add("b@x.com", 3)
	add("a@x.com", 3) // ties with b, so address order decides
	add("c@x.com", 5)
	add("d@x.com", 1)
	if _, err := s.InsertBatch(ctx, run, src, items, len(items), 0); err != nil {
		t.Fatal(err)
	}

	got, err := s.TopSenders(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []store.SenderCount{{Sender: "c@x.com", Emails: 5}, {Sender: "a@x.com", Emails: 3}, {Sender: "b@x.com", Emails: 3}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("TopSenders(3) = %v, want %v", got, want)
	}
}
