package store_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testutil"
)

func newStore(t *testing.T) (*store.Store, int64) {
	t.Helper()
	db := testutil.NewDB(t, store.Migrate)
	s := store.New(db)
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

func mustStart(t *testing.T, s *store.Store, src int64) int64 {
	t.Helper()
	id, err := s.StartRun(context.Background(), src, time.Minute)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}
	return id
}

func TestInsertBatch_CountsEachEmailOnce(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)
	run := mustStart(t, s, src)

	batch := []store.Item{
		item("a", "kay@enron.com"),
		item("b", "kay@enron.com"),
		item("a", "kay@enron.com"), // duplicate of the first, even within the batch
		item("c", "vince@enron.com"),
		item("d", ""), // unknown sender: stored but not counted per sender
	}

	insertAndCheck := func(wantInserted int64) {
		t.Helper()
		got, err := s.InsertBatch(ctx, run, src, batch, len(batch), 0)
		if err != nil {
			t.Fatalf("InsertBatch() error = %v", err)
		}
		if got != wantInserted {
			t.Errorf("inserted = %d, want %d", got, wantInserted)
		}
		if err := s.RefreshSenderCounts(ctx); err != nil {
			t.Fatal(err)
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
	}
	insertAndCheck(4) // the first time stores the unique emails
	insertAndCheck(0) // retrying the same batch stores nothing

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
	run := mustStart(t, s, src)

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
			if err := s.Reset(ctx); err != nil {
				t.Fatal(err)
			}
			run = mustStart(t, s, src)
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
		if err := s.RefreshSenderCounts(ctx); err != nil {
			t.Fatal(err)
		}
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
	run := mustStart(t, s, src)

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
	run := mustStart(t, s, src)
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
	if err := s.RefreshSenderCounts(ctx); err != nil {
		t.Fatal(err)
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
				mustStart(t, s, src)
			},
			wantErr: store.ErrRunActive,
		},
		{
			name: "rejected after finished",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				finishWithEmail(t, s, src)
			},
			wantErr:   store.ErrAlreadyFinished,
			wantEmail: 1,
		},
		{
			name: "resumes after failure keeping emails",
			prepare: func(t *testing.T, s *store.Store, src int64) {
				run := mustStart(t, s, src)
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

			_, err := s.StartRun(ctx, src, time.Minute)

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
	run := mustStart(t, s, src)
	if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com")}, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRun(ctx, run); err != nil {
		t.Fatal(err)
	}
}

func TestStartRun_TakesOverStaleRun(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t, store.Migrate)
	s := store.New(db)
	src, err := s.EnsureSource(ctx, "file:///archive.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	stale := mustStart(t, s, src)
	if _, err := db.ExecContext(ctx, `UPDATE runs SET lease_until = clock_timestamp() - interval '1 second' WHERE id = $1`, stale); err != nil {
		t.Fatal(err)
	}
	status, err := s.LatestRun(ctx)
	if err != nil || status == nil || status.State != store.StateFailed || status.Error != store.ReasonHeartbeatLost {
		t.Fatalf("LatestRun() = %+v, %v; want expired run reported as failed", status, err)
	}
	var persistedState string
	if err := db.QueryRowContext(ctx, `SELECT state FROM runs WHERE id = $1`, stale).Scan(&persistedState); err != nil || persistedState != store.StateRunning {
		t.Fatalf("persisted state = %q, %v; reading status must not mutate it", persistedState, err)
	}
	if _, err := s.StartRun(ctx, src, time.Minute); err != nil {
		t.Fatalf("StartRun() error = %v, want it to take over the stale run", err)
	}

	if err := s.Heartbeat(ctx, stale, time.Minute); !errors.Is(err, store.ErrRunLost) {
		t.Errorf("Heartbeat() on taken-over run error = %v, want ErrRunLost", err)
	}
}

func TestResetRefusesAnActiveRun(t *testing.T) {
	ctx := t.Context()
	s, src := newStore(t)
	run := mustStart(t, s, src)
	if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "a@example.com")}, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Reset(ctx); !errors.Is(err, store.ErrRunActive) {
		t.Fatalf("Reset() = %v, want ErrRunActive", err)
	}
	status, err := s.LatestRun(ctx)
	if err != nil || status == nil || status.ID != run || status.UniqueEmails != 1 || status.FilesProcessed != 1 {
		t.Fatalf("LatestRun() = %+v, %v; want original run with one email", status, err)
	}
}

func TestConcurrentStartsClaimOneRun(t *testing.T) {
	s, src := newStore(t)
	start := make(chan struct{})
	results := make(chan error, 4)
	for range cap(results) {
		go func() {
			<-start
			_, err := s.StartRun(t.Context(), src, time.Minute)
			results <- err
		}()
	}
	close(start)
	var admitted int
	for range cap(results) {
		if err := <-results; err == nil {
			admitted++
		} else if !errors.Is(err, store.ErrRunActive) {
			t.Errorf("StartRun() = %v, want ErrRunActive for competing start", err)
		}
	}
	if admitted != 1 {
		t.Errorf("admitted %d runs, want 1", admitted)
	}
}

func TestStartRun_RetryRequiresSameSourceWhenEmailsExist(t *testing.T) {
	ctx := t.Context()
	s, src := newStore(t)
	first := mustStart(t, s, src)
	if _, err := s.InsertBatch(ctx, first, src, []store.Item{item("a", "a@example.com")}, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.FailRun(ctx, first, "interrupted"); err != nil {
		t.Fatal(err)
	}
	other, err := s.EnsureSource(ctx, "file:///replacement.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartRun(ctx, other, time.Minute); !errors.Is(err, store.ErrArchiveChanged) {
		t.Fatalf("StartRun(other source) = %v, want ErrArchiveChanged", err)
	}

	retry := mustStart(t, s, src)
	if _, err := s.InsertBatch(ctx, retry, src, []store.Item{item("a", "a@example.com"), item("b", "b@example.com")}, 2, 0); err != nil {
		t.Fatal(err)
	}

	status, err := s.LatestRun(ctx)
	if err != nil || status == nil || status.UniqueEmails != 2 || status.FilesProcessed != 2 {
		t.Fatalf("LatestRun() = %+v, %v; want two processed and two unique", status, err)
	}
}

func TestRunProgress(t *testing.T) {
	ctx := context.Background()
	s, src := newStore(t)

	if r, err := s.LatestRun(ctx); err != nil || r != nil {
		t.Fatalf("LatestRun() = %v, %v, want nil, nil before any run", r, err)
	}
	run := mustStart(t, s, src)
	if err := s.SetTotalFiles(ctx, run, 10); err != nil {
		t.Fatal(err)
	}
	if err := s.Heartbeat(ctx, run, time.Minute); err != nil {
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

func TestTopSenders(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		limit int
		want  []store.SenderCount
	}{
		{
			name:  "limit below sender count",
			limit: 1,
			want:  []store.SenderCount{{Sender: "c@x.com", Emails: 5}},
		},
		{
			name:  "ties are ordered by address",
			limit: 3,
			want:  []store.SenderCount{{Sender: "c@x.com", Emails: 5}, {Sender: "a@x.com", Emails: 3}, {Sender: "b@x.com", Emails: 3}},
		},
		{
			name:  "limit above sender count returns all",
			limit: 10,
			want:  []store.SenderCount{{Sender: "c@x.com", Emails: 5}, {Sender: "a@x.com", Emails: 3}, {Sender: "b@x.com", Emails: 3}, {Sender: "d@x.com", Emails: 1}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, src := newStore(t)
			run := mustStart(t, s, src)
			var items []store.Item
			for sender, n := range map[string]int{"b@x.com": 3, "a@x.com": 3, "c@x.com": 5, "d@x.com": 1} {
				for i := range n {
					items = append(items, item(fmt.Sprintf("%s-%d", sender, i), sender))
				}
			}
			if _, err := s.InsertBatch(ctx, run, src, items, len(items), 0); err != nil {
				t.Fatal(err)
			}
			if err := s.RefreshSenderCounts(ctx); err != nil {
				t.Fatal(err)
			}

			got, err := s.TopSenders(ctx, tt.limit)

			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("TopSenders(%d) = %v, want %v", tt.limit, got, tt.want)
			}
		})
	}
}

func TestHeartbeat_RefusesAnExpiredLease(t *testing.T) {
	ctx := t.Context()
	db := testutil.NewDB(t, store.Migrate)
	s := store.New(db)
	src, err := s.EnsureSource(ctx, "file:///archive.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	run := mustStart(t, s, src)
	// Still marked running, but nobody renewed the lease in time.
	if _, err := db.ExecContext(ctx, `UPDATE runs SET lease_until = clock_timestamp() - interval '1 second' WHERE id = $1`, run); err != nil {
		t.Fatal(err)
	}

	if err := s.Heartbeat(ctx, run, time.Minute); !errors.Is(err, store.ErrRunLost) {
		t.Errorf("Heartbeat() on an expired lease error = %v, want ErrRunLost", err)
	}

	var live bool
	if err := db.QueryRowContext(ctx, `SELECT lease_until > clock_timestamp() FROM runs WHERE id = $1`, run).Scan(&live); err != nil {
		t.Fatal(err)
	}
	if live {
		t.Error("Heartbeat() renewed a lease that had already expired")
	}
}

func TestFailRun_DoesNotOverwriteAnEndedRun(t *testing.T) {
	ctx := t.Context()
	s, src := newStore(t)
	run := mustStart(t, s, src)
	if err := s.FinishRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	if err := s.FailRun(ctx, run, "too late"); err != nil {
		t.Fatalf("FailRun() error = %v, want nil for a run that already ended", err)
	}

	r, err := s.LatestRun(ctx)
	if err != nil || r == nil || r.State != store.StateFinished || r.Error != "" {
		t.Errorf("LatestRun() = %+v, %v; want the run to stay finished without an error", r, err)
	}
}

func TestEnsureSource(t *testing.T) {
	tests := []struct {
		name     string
		uri      string
		wantSame bool
	}{
		{name: "same URI returns the existing id", uri: "file:///data/enron.tar.gz", wantSame: true},
		{name: "different URI gets a new id", uri: "file:///data/other.tar.gz", wantSame: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, first := newStore(t)

			got, err := s.EnsureSource(t.Context(), tt.uri)

			if err != nil {
				t.Fatal(err)
			}
			if (got == first) != tt.wantSame {
				t.Errorf("EnsureSource(%q) = %d, first id = %d, want same id: %t", tt.uri, got, first, tt.wantSame)
			}
		})
	}
}

func TestFinishRun_RefreshesSenderCounts(t *testing.T) {
	ctx := t.Context()
	s, src := newStore(t)
	run := mustStart(t, s, src)
	if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com")}, 1, 0); err != nil {
		t.Fatal(err)
	}
	if top, _ := s.TopSenders(ctx, 10); len(top) != 0 {
		t.Fatalf("TopSenders() = %v before the run finished, want none", top)
	}

	if err := s.FinishRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	top, err := s.TopSenders(ctx, 10)
	want := []store.SenderCount{{Sender: "kay@enron.com", Emails: 1}}
	if err != nil || !reflect.DeepEqual(top, want) {
		t.Errorf("TopSenders() = %v, %v; want %v after the run finished", top, err, want)
	}
}

func TestRefreshSenderCounts_RepairsManuallyDeletedEmails(t *testing.T) {
	ctx := t.Context()
	db := testutil.NewDB(t, store.Migrate)
	s := store.New(db)
	src, err := s.EnsureSource(ctx, "file:///archive.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	run := mustStart(t, s, src)
	if _, err := s.InsertBatch(ctx, run, src, []store.Item{item("a", "kay@enron.com"), item("b", "kay@enron.com")}, 2, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM emails WHERE subject = 'a'`); err != nil {
		t.Fatal(err)
	}

	if err := s.RefreshSenderCounts(ctx); err != nil {
		t.Fatal(err)
	}

	top, err := s.TopSenders(ctx, 10)
	want := []store.SenderCount{{Sender: "kay@enron.com", Emails: 1}}
	if err != nil || !reflect.DeepEqual(top, want) {
		t.Errorf("TopSenders() = %v, %v; want %v after the refresh", top, err, want)
	}
}
