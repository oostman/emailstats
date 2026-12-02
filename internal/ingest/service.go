package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	Workers           int
	BatchSize         int
	HeartbeatInterval time.Duration
	// StaleAfter is how long a run may go without a heartbeat before another start takes it over.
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

// Service starts ingestions and reports their progress. It is also a runner module:
// Stop cancels a running ingestion and waits for it to record its outcome.
type Service struct {
	st  *store.Store
	src Source
	set Settings
	log *slog.Logger
	ins *instruments

	sourceID int64
	ctx      context.Context
	cancel   context.CancelFunc

	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
}

// NewService returns a Service ingesting src into st.
func NewService(st *store.Store, src Source, set Settings, log *slog.Logger) (*Service, error) {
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
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{st: st, src: src, set: set, log: log, ins: ins, ctx: ctx, cancel: cancel}, nil
}

const instrumentationName = "github.com/oostman/emailstats/internal/ingest"

func (s *Service) ID() string { return "ingest" }

// Init registers the dataset source. The database module must be initialized first.
func (s *Service) Init() error {
	id, err := s.st.EnsureSource(s.ctx, s.src.URI())
	if err != nil {
		return fmt.Errorf("register source: %w", err)
	}
	s.sourceID = id
	return nil
}

func (s *Service) Run() error {
	<-s.ctx.Done()
	return nil
}

// Stop cancels a running ingestion and waits until its outcome is recorded.
func (s *Service) Stop() error {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	s.cancel()
	s.wg.Wait()
	return nil
}

// Start begins an ingestion in the background and returns its run id.
// It returns store.ErrRunActive if one is already running and store.ErrAlreadyFinished if the
// latest one finished and force is false. Force discards stored emails and starts over.
func (s *Service) Start(ctx context.Context, force bool) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return 0, ErrStopping
	}
	runID, err := s.st.StartRun(ctx, s.sourceID, force, s.set.StaleAfter)
	if err != nil {
		return 0, err
	}
	s.wg.Add(1)
	go s.execute(runID)
	return runID, nil
}

// execute counts the files, processes the archive and records the outcome.
func (s *Service) execute(runID int64) {
	defer s.wg.Done()
	log := s.log.With("run_id", runID)
	log.Info("ingestion started")
	started := time.Now()

	runCtx, span := s.ins.startRun(s.ctx, runID)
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
	outcome := s.recordOutcome(runID, err, took, log)
	s.ins.endRun(runCtx, span, outcome, err, took)
}

func (s *Service) countAndProcess(ctx context.Context, runID int64, log *slog.Logger) error {
	countCtx, countSpan := s.ins.tracer.Start(ctx, "ingest.count_files")
	total, err := CountFiles(countCtx, s.src)
	countSpan.SetAttributes(attribute.Int64("total_files", total))
	countSpan.End()
	if err != nil {
		return fmt.Errorf("count files: %w", err)
	}
	if err := s.st.SetTotalFiles(ctx, runID, total); err != nil {
		return err
	}
	log.Info("counted files", "total_files", total)

	writer := tracedWriter{inner: s.st, tracer: s.ins.tracer}
	return Process(ctx, s.src, writer, runID, s.sourceID, Options{
		Workers:   s.set.Workers,
		BatchSize: s.set.BatchSize,
		OnBatch:   func(b BatchStats) { s.ins.recordBatch(ctx, b) },
	})
}

// heartbeatUntilDone keeps the run alive. If the run was taken over it cancels the work.
func (s *Service) heartbeatUntilDone(ctx context.Context, cancel context.CancelCauseFunc, runID int64, log *slog.Logger) {
	ticker := time.NewTicker(s.set.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := s.st.Heartbeat(ctx, runID)
			switch {
			case errors.Is(err, store.ErrRunLost):
				cancel(err)
				return
			case err != nil && ctx.Err() == nil:
				log.Warn("heartbeat failed", "error", err)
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

// recordOutcome writes the final state and returns the outcome. It uses a fresh context
// because the run's own may be canceled.
func (s *Service) recordOutcome(runID int64, runErr error, took time.Duration, log *slog.Logger) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch {
	case runErr == nil:
		if err := s.st.FinishRun(ctx, runID); err != nil {
			log.Error("record finish failed", "error", err)
			return outcomeFailed
		}
		log.Info("ingestion finished", "duration", took)
		return outcomeFinished
	case errors.Is(runErr, store.ErrRunLost):
		log.Warn("ingestion abandoned, run was taken over", "duration", took)
		return outcomeLost
	default:
		reason, interrupted := runErr.Error(), s.ctx.Err() != nil
		if interrupted {
			reason = ReasonShutdown
		}
		if err := s.st.FailRun(ctx, runID, reason); err != nil {
			log.Error("record failure failed", "error", err)
		}
		if interrupted {
			log.Warn("ingestion interrupted by shutdown", "duration", took)
			return outcomeInterrupted
		}
		log.Error("ingestion failed", "error", runErr, "duration", took)
		return outcomeFailed
	}
}

// Status reports the latest ingestion.
func (s *Service) Status(ctx context.Context) (Status, error) {
	if err := s.st.ExpireStaleRuns(ctx, s.set.StaleAfter); err != nil {
		return Status{}, err
	}
	run, err := s.st.LatestRun(ctx)
	if err != nil {
		return Status{}, err
	}
	if run == nil {
		return Status{State: StateIdle}, nil
	}
	unique, err := s.st.UniqueEmails(ctx)
	if err != nil {
		return Status{}, err
	}
	return Status{
		RunID:          run.ID,
		State:          run.State,
		Finished:       run.State == store.StateFinished,
		FilesProcessed: run.FilesProcessed,
		TotalFiles:     run.TotalFiles,
		UniqueEmails:   unique,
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
