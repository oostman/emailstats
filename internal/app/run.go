// Package app wires up and runs the emailstats service and its reset-db command.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/telemetry"
)

// shutdownTimeout is the budget for draining HTTP requests and recording an interrupted ingestion.
const shutdownTimeout = 20 * time.Second

// Run starts the service and blocks until ctx is canceled or a termination signal arrives; OS inputs are parameters for tests.
// Cleanup is deferred in reverse order: HTTP drains, a running ingestion records its interruption, the database closes, telemetry flushes.
func Run(ctx context.Context, getenv func(string) string, logOut io.Writer) error {
	// Signals: stop on Ctrl+C or docker stop.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Canceling ctx interrupts a running ingestion, whether we stop because of a signal or a server error.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Configuration and logging: read the environment and build the JSON logger.
	cfg, err := loadConfig(getenv)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	log := slog.New(telemetry.LogHandler(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: cfg.LogLevel}), cfg.LogLevel))

	// Telemetry: export metrics, traces and logs over OTLP when an endpoint is configured.
	shutdownTelemetry, err := telemetry.Setup(ctx)
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() {
		// A collector that is down at shutdown must not fail the process, but it should be visible.
		if err := shutdownTelemetry(context.Background()); err != nil {
			log.Warn("telemetry flush failed", "error", err)
		}
	}()

	// Database: connect to Postgres and apply migrations.
	st, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	// Do not block on DB.Close once the shutdown budget has expired.
	closeStore := true
	defer func() {
		if closeStore {
			_ = st.Close()
		}
	}()

	// Ingest service: owns the run lifecycle (start, heartbeat, finish) and the parsing pipeline.
	svc, err := ingest.NewService(ctx, st, cfg.DatasetPath, ingest.Settings{
		Workers:   cfg.Workers,
		BatchSize: cfg.BatchSize,
	}, log)
	if err != nil {
		return fmt.Errorf("ingest service: %w", err)
	}

	// HTTP server: serve the API in the background.
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	srv := &http.Server{
		Handler:           NewServer(log, svc, st),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("listening", "addr", ln.Addr().String())

	// Block until a signal arrives or the server fails.
	var serveFailure error
	select {
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			serveFailure = fmt.Errorf("http server: %w", err)
		}
	case <-ctx.Done():
	}
	cancel()
	log.Info("shutting down")

	// Shutdown: drain HTTP requests, then wait for the ingestion to record its outcome.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()
	httpErr := srv.Shutdown(shutdownCtx)
	if httpErr != nil {
		httpErr = errors.Join(fmt.Errorf("http shutdown: %w", httpErr), srv.Close())
	}
	if err := svc.Wait(shutdownCtx); err != nil {
		closeStore = false
		return errors.Join(serveFailure, httpErr, fmt.Errorf("ingestion shutdown: %w", err))
	}
	return errors.Join(serveFailure, httpErr)
}
