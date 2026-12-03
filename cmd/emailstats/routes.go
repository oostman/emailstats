package main

import (
	"log/slog"
	"net/http"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
)

// addRoutes lists the whole API surface of the service.
func addRoutes(mux *http.ServeMux, log *slog.Logger, svc *ingest.Service, db *store.Store) {
	mux.Handle("POST /start", handleStart(log, svc))
	mux.Handle("GET /status", handleStatus(log, svc))
	mux.Handle("GET /top-senders", handleTopSenders(log, svc))
	mux.Handle("GET /healthz", handleHealthz())
	mux.Handle("GET /readyz", handleReadyz(log, svc, db))
}
