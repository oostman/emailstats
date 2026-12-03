package ingest_test

import (
	"context"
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
