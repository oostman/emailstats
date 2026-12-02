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

	"github.com/oostman/emailstats/internal/api"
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
	log := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: cfg.LogLevel}))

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
	defer st.Close() //nolint:errcheck

	svc, err := ingest.NewService(ctx, st, ingest.FileSource{Path: cfg.DatasetPath}, ingest.Settings{
		Workers:           cfg.Workers,
		BatchSize:         cfg.BatchSize,
		HeartbeatInterval: cfg.HeartbeatInterval,
		StaleAfter:        cfg.StaleAfter,
	}, log)
	if err != nil {
		return fmt.Errorf("ingest service: %w", err)
	}
	defer svc.Wait()

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	srv := &http.Server{
		Handler:           instrumentHTTP(api.New(svc, st, log)),
		ReadHeaderTimeout: 5 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("listening", "addr", ln.Addr().String())

	select {
	case err := <-serveErr:
		cancel()
		_ = srv.Close()
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}
	log.Info("shutting down")

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		// Drain timed out: drop remaining connections so the process can exit.
		return errors.Join(fmt.Errorf("http shutdown: %w", err), srv.Close())
	}
	return nil
}
