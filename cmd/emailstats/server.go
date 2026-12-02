package main

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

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
