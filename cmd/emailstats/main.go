// Command emailstats serves the email ingestion and statistics API.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/oostman/emailstats/internal/api"
	"github.com/oostman/emailstats/internal/config"
	"github.com/oostman/emailstats/internal/dbmod"
	"github.com/oostman/emailstats/internal/httpmod"
	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/runner"
	"github.com/oostman/emailstats/internal/sigmod"
	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// finalizeBudget is extra time after the HTTP drain for a running ingestion to record that it was
// interrupted. The hard limit for the whole shutdown is SHUTDOWN_TIMEOUT plus this budget.
const finalizeBudget = 15 * time.Second

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "emailstats:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	db := dbmod.New(cfg.DatabaseURL, store.Migrate)
	svc, err := ingest.NewService(store.New(db), ingest.FileSource{Path: cfg.DatasetPath}, ingest.Settings{
		Workers:           cfg.Workers,
		BatchSize:         cfg.BatchSize,
		HeartbeatInterval: cfg.HeartbeatInterval,
		StaleAfter:        cfg.StaleAfter,
	}, log)
	if err != nil {
		return fmt.Errorf("ingest service: %w", err)
	}
	srv := httpmod.New(cfg.HTTPAddr, instrumentHTTP(api.New(svc, db, log)), cfg.ShutdownTimeout)

	// Modules start in this order and stop in reverse: HTTP drains first, then a running
	// ingestion is recorded as interrupted, then the database closes, and telemetry stops last
	// so the final metrics and spans are flushed.
	shutdownTelemetry, err := telemetry.Setup(context.Background())
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() {
		// A collector that is down at shutdown must not fail the process, but it should be visible.
		if err := shutdownTelemetry(context.Background()); err != nil {
			log.Warn("telemetry flush failed", "error", err)
		}
	}()

	return runner.Run(runner.Options{ShutdownTimeout: cfg.ShutdownTimeout + finalizeBudget, Logger: log},
		sigmod.New(), db, svc, srv)
}

// instrumentHTTP records request metrics and spans. Probes are skipped because they would drown out real traffic.
func instrumentHTTP(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "http",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/healthz" && r.URL.Path != "/readyz"
		}),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return spanName(r) }))
}

// knownRoutes are the only paths allowed in span names, so a client probing random URLs
// cannot create an unbounded number of span names.
var knownRoutes = map[string]bool{
	"POST /start":      true,
	"GET /status":      true,
	"GET /top-senders": true,
}

func spanName(r *http.Request) string {
	if name := r.Method + " " + r.URL.Path; knownRoutes[name] {
		return name
	}
	return "unmatched route"
}
