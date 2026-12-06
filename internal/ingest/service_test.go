package ingest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testarchive"
	"github.com/oostman/emailstats/internal/testdb"
)

var quietLog = slog.New(slog.NewTextHandler(io.Discard, nil))

// newService returns a service and a function that interrupts it, like a shutdown signal does.
func newService(t *testing.T, src ingest.Source) (svc *ingest.Service, interrupt func()) {
	t.Helper()
	return newServiceLogging(t, src, quietLog)
}

func newServiceLogging(t *testing.T, src ingest.Source, log *slog.Logger) (svc *ingest.Service, interrupt func()) {
	t.Helper()
	db := testdb.New(t, store.Migrate)
	ctx, cancel := context.WithCancel(context.Background())
	svc, err := ingest.NewService(ctx, store.New(db), src, ingest.Settings{
		Workers:           2,
		BatchSize:         2,
		HeartbeatInterval: 50 * time.Millisecond,
		StaleAfter:        5 * time.Second,
	}, log)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	t.Cleanup(func() { cancel(); _ = svc.Wait(context.Background()) })
	return svc, cancel
}

func waitForState(t *testing.T, svc *ingest.Service, want string) ingest.Status {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := svc.Status(context.Background())
		if err != nil {
			t.Fatalf("Status() error = %v", err)
		}
		if st.State == want {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("state = %q after 10s, want %q (status %+v)", st.State, want, st)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func sampleArchive(t *testing.T) ingest.FileSource {
	return writeArchive(t,
		testarchive.F("maildir/kay/inbox/1.", testarchive.Email("1", "a", "kay@enron.com", "Contract", "Please sign.\r\n")),
		testarchive.F("maildir/kay/all_documents/1.", testarchive.Email("2", "b", "kay@enron.com", "Contract", "Please sign.\r\n")),
		testarchive.F("maildir/vince/inbox/1.", testarchive.Email("3", "c", "vince@enron.com", "Hello", "Hi.\r\n")),
		testarchive.F("maildir/vince/inbox/2.", testarchive.Email("4", "c", "vince@enron.com", "Hello again", "Hi.\r\n")),
		testarchive.F("maildir/vince/inbox/3.", testarchive.Email("5", "c", "vince@enron.com", "Third", "Hi.\r\n")),
	)
}

// gatedSource blocks the first read until released, keeping a run in the running state.
type gatedSource struct {
	ingest.Source
	release chan struct{}
}

func (g gatedSource) Open(ctx context.Context) (io.ReadSeekCloser, error) {
	rc, err := g.Source.Open(ctx)
	if err != nil {
		return nil, err
	}
	return &gatedReader{rc: rc, release: g.release, ctx: ctx}, nil
}

type gatedReader struct {
	rc      io.ReadSeekCloser
	release chan struct{}
	ctx     context.Context
}

func (g *gatedReader) Read(p []byte) (int, error) {
	select {
	case <-g.release:
	case <-g.ctx.Done():
		return 0, g.ctx.Err()
	}
	return g.rc.Read(p)
}

func (g *gatedReader) Seek(offset int64, whence int) (int64, error) {
	return g.rc.Seek(offset, whence)
}

func (g *gatedReader) Close() error { return g.rc.Close() }

func TestService_RejectsSecondStartWhileRunning(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	svc, _ := newService(t, gatedSource{sampleArchive(t), release})
	if _, err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := svc.Start(ctx); !errors.Is(err, store.ErrRunActive) {
		t.Errorf("Start while running error = %v, want ErrRunActive", err)
	}
	running := waitForState(t, svc, store.StateRunning)
	if running.Finished {
		t.Error("Finished = true while running")
	}

	close(release)
	waitForState(t, svc, store.StateFinished)
}

func TestService_StopInterruptsRunningIngestion(t *testing.T) {
	ctx := context.Background()
	svc, interrupt := newService(t, gatedSource{sampleArchive(t), make(chan struct{})})
	if _, err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForState(t, svc, store.StateRunning)

	interrupt()
	_ = svc.Wait(context.Background())

	st, err := svc.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.State != store.StateFailed || st.Error != ingest.ReasonShutdown {
		t.Errorf("Status() = %+v, want failed with interrupted by shutdown", st)
	}
	if _, err := svc.Start(ctx); !errors.Is(err, ingest.ErrStopping) {
		t.Errorf("Start() after Stop error = %v, want ErrStopping", err)
	}
}

func TestService_LogsEachBatchWrite(t *testing.T) {
	var out bytes.Buffer
	svc, _ := newServiceLogging(t, sampleArchive(t), slog.New(slog.NewJSONHandler(&out, nil)))
	if _, err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitForState(t, svc, store.StateFinished)
	if err := svc.Wait(context.Background()); err != nil { // the run has logged its outcome
		t.Fatal(err)
	}

	type batch struct {
		RunID          int64   `json:"run_id"`
		Files          int     `json:"files"`
		Inserted       int     `json:"inserted"`
		Duplicates     int     `json:"duplicates"`
		Skipped        int     `json:"skipped"`
		DurationMS     float64 `json:"duration_ms"`
		FilesProcessed int     `json:"files_processed"`
		TotalFiles     int     `json:"total_files"`
	}
	var got []batch
	dec := json.NewDecoder(&out)
	for dec.More() {
		var rec struct {
			Msg string `json:"msg"`
			batch
		}
		if err := dec.Decode(&rec); err != nil {
			t.Fatal(err)
		}
		if rec.Msg == "batch written" {
			got = append(got, rec.batch)
		}
	}

	// Parallel parsing can put the duplicate in any batch, so only batch sizes
	// and cumulative progress are ordered; inserted and duplicate totals are not.
	wantFiles := []int{2, 2, 1}
	wantProcessed := []int{2, 4, 5}
	if len(got) != len(wantFiles) {
		t.Fatalf("logged %d batch records, want %d: %+v", len(got), len(wantFiles), got)
	}
	var inserted, duplicates int
	for i := range got {
		if got[i].DurationMS <= 0 {
			t.Errorf("batch %d duration_ms = %v, want a positive duration", i, got[i].DurationMS)
		}
		if got[i].RunID != 1 || got[i].Files != wantFiles[i] || got[i].Skipped != 0 ||
			got[i].FilesProcessed != wantProcessed[i] || got[i].TotalFiles != 5 {
			t.Errorf("batch %d logged %+v, want run_id=1 files=%d skipped=0 files_processed=%d total_files=5",
				i, got[i], wantFiles[i], wantProcessed[i])
		}
		if got[i].Duplicates != got[i].Files-got[i].Skipped-got[i].Inserted {
			t.Errorf("batch %d duplicates = %d, want files - skipped - inserted = %d",
				i, got[i].Duplicates, got[i].Files-got[i].Skipped-got[i].Inserted)
		}
		inserted += got[i].Inserted
		duplicates += got[i].Duplicates
	}
	if inserted != 4 || duplicates != 1 {
		t.Errorf("logged inserted/duplicates totals = %d/%d, want 4/1", inserted, duplicates)
	}
}
