package main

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

// run starts the service and blocks until ctx is canceled or a termination signal arrives.
// Everything it needs from the operating system is passed in, so tests can run the whole
// program with their own environment and log output.
//
// Cleanup is deferred in reverse order of setup: when the HTTP server has drained, a running
// ingestion records that it was interrupted, then the database closes, and telemetry is flushed last.
func run(ctx context.Context, getenv func(string) string, logOut io.Writer) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Canceling ctx interrupts a running ingestion, whether we stop because of a signal or a server error.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	cfg, err := loadConfig(getenv)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	log := slog.New(telemetry.LogHandler(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: cfg.LogLevel}), cfg.LogLevel))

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

	svc, err := ingest.NewService(ctx, st, ingest.FileSource{Path: cfg.DatasetPath}, ingest.Settings{
		Workers:           cfg.Workers,
		BatchSize:         cfg.BatchSize,
		HeartbeatInterval: cfg.HeartbeatInterval,
		StaleAfter:        cfg.StaleAfter,
	}, log)
	if err != nil {
		return fmt.Errorf("ingest service: %w", err)
	}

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

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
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
