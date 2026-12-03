package main

import (
	"log/slog"
	"net/http"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// NewServer returns the HTTP handler for the whole service. Everything that applies to every
// endpoint is added here, and the endpoints themselves are listed in addRoutes.
func NewServer(log *slog.Logger, svc *ingest.Service, db *store.Store) http.Handler {
	mux := http.NewServeMux()
	addRoutes(mux, log, svc, db)
	return instrumentHTTP(mux)
}

// instrumentHTTP records request metrics and spans. Probes are skipped because they would drown out real traffic.
func instrumentHTTP(next *http.ServeMux) http.Handler {
	return otelhttp.NewHandler(next, "http",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/healthz" && r.URL.Path != "/readyz"
		}),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return spanName(next, r) }))
}

// Use the registered pattern, never a user-supplied path, as the span name.
func spanName(mux *http.ServeMux, r *http.Request) string {
	_, pattern := mux.Handler(r)
	if pattern == "" {
		return "unmatched route"
	}
	return pattern
}
