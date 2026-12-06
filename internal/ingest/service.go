package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/oostman/emailstats/internal/store"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// ErrStopping is returned by Start while the service is shutting down.
var ErrStopping = errors.New("ingest: service is shutting down")

// ReasonShutdown is recorded when a run is stopped by service shutdown.
const ReasonShutdown = "interrupted by shutdown"

// Settings configures the Service.
type Settings struct {
	Workers   int
	BatchSize int
	// HeartbeatInterval is how often a running ingestion renews its lease. It defaults to 5 seconds.
	HeartbeatInterval time.Duration
	// StaleAfter is how long a run may go without a heartbeat before another start takes it over. It defaults to 30 seconds.
	StaleAfter time.Duration
	// Meter and Tracer default to the global OpenTelemetry providers, which do nothing
	// unless the application installed an SDK.
	Meter  metric.Meter
	Tracer trace.Tracer
}

// Status is the state of the latest ingestion.
type Status struct {
	RunID int64 `json:"run_id,omitempty"`
	// State is idle, running, finished or failed.
	State    string `json:"state"`
	Finished bool   `json:"finished"`
	// FilesProcessed and TotalFiles show progress through the archive. TotalFiles is null until counted.
	FilesProcessed int64  `json:"files_processed"`
	TotalFiles     *int64 `json:"total_files"`
	// UniqueEmails is the number of distinct emails stored so far.
	UniqueEmails int64      `json:"unique_emails"`
	Skipped      int64      `json:"skipped"`
	StartedAt    *time.Time `json:"started_at,omitempty"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	Error        string     `json:"error,omitempty"`
}

// StateIdle is the state before any ingestion has started.
const StateIdle = "idle"

// Service starts ingestions and reports their progress. Canceling the context it was created
// with interrupts a running ingestion, and Wait blocks until that ingestion has recorded its outcome.
type Service struct {
	st   *store.Store
	path string
	set  Settings
	log  *slog.Logger
	ins  *instruments

	sourceID int64
	ctx      context.Context

	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
}

// NewService registers the dataset archive at path in the store and returns a Service ingesting it into st.
// Ingestions run until ctx is canceled.
func NewService(ctx context.Context, st *store.Store, path string, set Settings, log *slog.Logger) (*Service, error) {
	if set.HeartbeatInterval == 0 {
		set.HeartbeatInterval = 5 * time.Second
	}
	if set.StaleAfter == 0 {
		set.StaleAfter = 30 * time.Second
	}
	if set.Meter == nil {
		set.Meter = otel.Meter(instrumentationName)
	}
	if set.Tracer == nil {
		set.Tracer = otel.Tracer(instrumentationName)
	}
	ins, err := newInstruments(set.Meter, set.Tracer)
	if err != nil {
		return nil, err
	}
	sourceID, err := st.EnsureSource(ctx, fileURI(path))
	if err != nil {
		return nil, fmt.Errorf("register source: %w", err)
	}
	return &Service{st: st, path: path, set: set, log: log, ins: ins, sourceID: sourceID, ctx: ctx}, nil
}

// fileURI identifies the archive in the database, so a retry can tell whether it reads the same dataset.
func fileURI(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}
	return "file://" + abs
}

const instrumentationName = "github.com/oostman/emailstats/internal/ingest"

// Wait refuses new starts and waits for admitted runs to record their outcome.
func (s *Service) Wait(ctx context.Context) error {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stopping reports whether the service is shutting down.
func (s *Service) Stopping() bool { return s.ctx.Err() != nil }

// Start claims a run that will continue independently of the HTTP request.
func (s *Service) Start(ctx context.Context) (int64, error) {
	s.mu.Lock()
	if s.stopped || s.Stopping() {
		s.mu.Unlock()
		return 0, ErrStopping
	}
	s.wg.Add(1)
	s.mu.Unlock()

	// Do not let a client disconnect cancel a commit after it may have succeeded.
	// Shutdown waits for this admission, and execute sees the service cancellation.
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	runID, err := s.st.StartRun(claimCtx, s.sourceID, s.set.StaleAfter)
	if err != nil {
		s.wg.Done()
		return 0, err
	}
	go s.execute(runID)
	return runID, nil
}

// execute counts the files, processes the archive and records the outcome.
func (s *Service) execute(runID int64) {
	defer s.wg.Done()
	log := s.log.With("run_id", runID)
	started := time.Now()

	// Logging with the run's context gives each log record the run's trace ID.
	runCtx, span := s.ins.startRun(s.ctx, runID)
	log.InfoContext(runCtx, "ingestion started")
	ctx, cancel := context.WithCancelCause(runCtx)
	var heartbeat sync.WaitGroup
	heartbeat.Add(1)
	go func() {
		defer heartbeat.Done()
		s.heartbeatUntilDone(ctx, cancel, runID, log)
	}()

	err := s.countAndProcess(ctx, runID, log)
	if cause := context.Cause(ctx); errors.Is(cause, store.ErrRunLost) {
		err = cause // the heartbeat saw the takeover first; whatever error the stages report is a symptom
	}

	cancel(nil)
	heartbeat.Wait()
	took := time.Since(started)
	outcome := s.recordOutcome(context.WithoutCancel(runCtx), runID, err, took, log)
	s.ins.endRun(runCtx, span, outcome, err, took)
}

func (s *Service) countAndProcess(ctx context.Context, runID int64, log *slog.Logger) error {
	raw, err := openArchive(s.path)
	if err != nil {
		return fmt.Errorf("open %s: %w", s.path, err)
	}
	defer raw.Close() //nolint:errcheck

	countCtx, countSpan := s.ins.tracer.Start(ctx, "ingest.count_files")
	total, err := countFiles(countCtx, raw)
	countSpan.SetAttributes(attribute.Int64("total_files", total))
	countSpan.End()
	if err != nil {
		return fmt.Errorf("count files: %w", err)
	}
	if err := s.st.SetTotalFiles(ctx, runID, total); err != nil {
		return err
	}
	if _, err := raw.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind archive: %w", err)
	}
	log.InfoContext(ctx, "counted files", "total_files", total)

	writer := tracedWriter{inner: s.st, tracer: s.ins.tracer}
	// OnBatch runs on this goroutine only, so the progress counter needs no lock.
	var processed int64
	return Process(ctx, raw, writer, runID, s.sourceID, Options{
		Workers:   s.set.Workers,
		BatchSize: s.set.BatchSize,
		OnBatch: func(b BatchStats) {
			s.ins.recordBatch(ctx, b)
			processed += int64(b.Files)
			log.InfoContext(ctx, "batch written",
				"files", b.Files,
				"inserted", b.Inserted,
				"duplicates", int64(b.Files-b.Skipped)-b.Inserted,
				"skipped", b.Skipped,
				"duration_ms", ms(b.Duration),
				"files_processed", processed,
				"total_files", total,
			)
		},
	})
}

// ms converts a duration to fractional milliseconds, which reads better in logs than nanoseconds.
func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// heartbeatUntilDone keeps the run alive. If the run was taken over it cancels the work.
func (s *Service) heartbeatUntilDone(ctx context.Context, cancel context.CancelCauseFunc, runID int64, log *slog.Logger) {
	ticker := time.NewTicker(s.set.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, stopPing := context.WithTimeout(ctx, s.set.HeartbeatInterval)
			err := s.st.Heartbeat(pingCtx, runID, s.set.StaleAfter)
			stopPing()
			switch {
			case errors.Is(err, store.ErrRunLost):
				cancel(err)
				return
			case err != nil && ctx.Err() == nil:
				log.WarnContext(ctx, "heartbeat failed", "error", err)
			}
		}
	}
}

// Run outcomes, used as a metric and span attribute.
const (
	outcomeFinished    = "finished"
	outcomeFailed      = "failed"
	outcomeInterrupted = "interrupted"
	outcomeLost        = "lost"
)

// recordOutcome writes the final state and returns the outcome. The database writes use a fresh
// context because the run's own may be canceled; logCtx only carries the run's trace.
func (s *Service) recordOutcome(logCtx context.Context, runID int64, runErr error, took time.Duration, log *slog.Logger) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch {
	case runErr == nil:
		if err := s.st.FinishRun(ctx, runID); err != nil {
			if errors.Is(err, store.ErrRunLost) {
				return outcomeLost
			}
			log.ErrorContext(logCtx, "record finish failed", "error", err)
			return outcomeFailed
		}
		log.InfoContext(logCtx, "ingestion finished", "duration_ms", ms(took))
		return outcomeFinished
	case errors.Is(runErr, store.ErrRunLost):
		log.WarnContext(logCtx, "ingestion abandoned, run was taken over", "duration_ms", ms(took))
		return outcomeLost
	default:
		reason, interrupted := runErr.Error(), s.ctx.Err() != nil
		if interrupted {
			reason = ReasonShutdown
		}
		if err := s.st.FailRun(ctx, runID, reason); err != nil {
			log.ErrorContext(logCtx, "record failure failed", "error", err)
		}
		if interrupted {
			log.WarnContext(logCtx, "ingestion interrupted by shutdown", "duration_ms", ms(took))
			return outcomeInterrupted
		}
		log.ErrorContext(logCtx, "ingestion failed", "error", runErr, "duration_ms", ms(took))
		return outcomeFailed
	}
}

// Status reports the latest ingestion.
func (s *Service) Status(ctx context.Context) (Status, error) {
	run, err := s.st.LatestRun(ctx)
	if err != nil {
		return Status{}, err
	}
	if run == nil {
		return Status{State: StateIdle}, nil
	}
	return Status{
		RunID:          run.ID,
		State:          run.State,
		Finished:       run.State == store.StateFinished,
		FilesProcessed: run.FilesProcessed,
		TotalFiles:     run.TotalFiles,
		UniqueEmails:   run.UniqueEmails,
		Skipped:        run.Skipped,
		StartedAt:      &run.StartedAt,
		FinishedAt:     run.FinishedAt,
		Error:          run.Error,
	}, nil
}

// TopSenders returns the n senders with the most unique emails.
func (s *Service) TopSenders(ctx context.Context, n int) ([]store.SenderCount, error) {
	return s.st.TopSenders(ctx, n)
}
