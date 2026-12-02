package ingest_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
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
	db := testdb.New(t, store.Migrate)
	ctx, cancel := context.WithCancel(context.Background())
	svc, err := ingest.NewService(ctx, store.New(db), src, ingest.Settings{
		Workers:           2,
		BatchSize:         2,
		HeartbeatInterval: 50 * time.Millisecond,
		StaleAfter:        5 * time.Second,
	}, quietLog)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	t.Cleanup(func() { cancel(); svc.Wait() })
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

func TestService_IngestsAndReportsStatus(t *testing.T) {
	ctx := context.Background()
	svc, _ := newService(t, sampleArchive(t))

	idle, err := svc.Status(ctx)
	if err != nil || idle.State != ingest.StateIdle || idle.Finished {
		t.Fatalf("Status() before start = %+v, %v, want idle", idle, err)
	}
	if _, err := svc.Start(ctx, false); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	got := waitForState(t, svc, store.StateFinished)

	if !got.Finished || got.FilesProcessed != 5 || got.TotalFiles == nil || *got.TotalFiles != 5 || got.UniqueEmails != 4 {
		t.Errorf("Status() = %+v, want finished, 5/5 files, 4 unique emails", got)
	}
	top, err := svc.TopSenders(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []store.SenderCount{{Sender: "vince@enron.com", Emails: 3}, {Sender: "kay@enron.com", Emails: 1}}
	if !reflect.DeepEqual(top, want) {
		t.Errorf("TopSenders() = %v, want %v", top, want)
	}
}

func TestService_StartRules(t *testing.T) {
	ctx := context.Background()
	svc, _ := newService(t, sampleArchive(t))
	if _, err := svc.Start(ctx, false); err != nil {
		t.Fatal(err)
	}
	waitForState(t, svc, store.StateFinished)

	tests := []struct {
		name      string
		force     bool
		wantErr   error
		wantEmail int64
	}{
		{"second start without force is rejected", false, store.ErrAlreadyFinished, 4},
		{"force restarts and ends with the same result", true, nil, 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.Start(ctx, tt.force)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Start(force=%v) error = %v, want %v", tt.force, err, tt.wantErr)
			}
			st := waitForState(t, svc, store.StateFinished)
			if st.UniqueEmails != tt.wantEmail {
				t.Errorf("UniqueEmails = %d, want %d", st.UniqueEmails, tt.wantEmail)
			}
		})
	}
}

// gatedSource blocks the first read until released, keeping a run in the running state.
type gatedSource struct {
	ingest.Source
	release chan struct{}
}

func (g gatedSource) Open(ctx context.Context) (io.ReadCloser, error) {
	rc, err := g.Source.Open(ctx)
	if err != nil {
		return nil, err
	}
	return &gatedReader{rc: rc, release: g.release, ctx: ctx}, nil
}

type gatedReader struct {
	rc      io.ReadCloser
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

func (g *gatedReader) Close() error { return g.rc.Close() }

func TestService_RejectsSecondStartWhileRunning(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	svc, _ := newService(t, gatedSource{sampleArchive(t), release})
	if _, err := svc.Start(ctx, false); err != nil {
		t.Fatal(err)
	}

	for _, force := range []bool{false, true} {
		if _, err := svc.Start(ctx, force); !errors.Is(err, store.ErrRunActive) {
			t.Errorf("Start(force=%v) while running error = %v, want ErrRunActive", force, err)
		}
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
	if _, err := svc.Start(ctx, false); err != nil {
		t.Fatal(err)
	}
	waitForState(t, svc, store.StateRunning)

	interrupt()
	svc.Wait()

	st, err := svc.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.State != store.StateFailed || st.Error != ingest.ReasonShutdown {
		t.Errorf("Status() = %+v, want failed with interrupted by shutdown", st)
	}
	if _, err := svc.Start(ctx, false); !errors.Is(err, ingest.ErrStopping) {
		t.Errorf("Start() after Stop error = %v, want ErrStopping", err)
	}
}

func TestService_RecordsFailureForCorruptArchive(t *testing.T) {
	ctx := context.Background()
	bad := filepath.Join(t.TempDir(), "bad.tar.gz")
	if err := os.WriteFile(bad, []byte("not gzip"), 0o600); err != nil {
		t.Fatal(err)
	}
	svc, _ := newService(t, ingest.FileSource{Path: bad})
	if _, err := svc.Start(ctx, false); err != nil {
		t.Fatal(err)
	}

	st := waitForState(t, svc, store.StateFailed)

	if st.Finished || st.Error == "" {
		t.Errorf("Status() = %+v, want failed with an error message", st)
	}

	// A failed run can be started again without force.
	if _, err := svc.Start(ctx, false); err != nil {
		t.Errorf("Start() after failure error = %v, want nil", err)
	}
}
