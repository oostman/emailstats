// Package api exposes the ingestion service over HTTP.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
)

// topSendersLimit is how many senders GET /top-senders returns.
const topSendersLimit = 10

// Ingester is the ingestion service as the handlers see it.
type Ingester interface {
	Start(ctx context.Context, force bool) (runID int64, err error)
	Status(ctx context.Context) (ingest.Status, error)
	TopSenders(ctx context.Context, n int) ([]store.SenderCount, error)
}

// Pinger reports whether the database is reachable.
type Pinger interface {
	Ping(ctx context.Context) error
}

type handler struct {
	ing Ingester
	db  Pinger
	log *slog.Logger
}

// New returns the HTTP handler for the service.
func New(ing Ingester, db Pinger, log *slog.Logger) http.Handler {
	h := &handler{ing: ing, db: db, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /start", h.start)
	mux.HandleFunc("GET /status", h.status)
	mux.HandleFunc("GET /top-senders", h.topSenders)
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("GET /readyz", h.readyz)
	return mux
}

// start begins an ingestion. A second start is rejected while one runs or after one finished,
// unless ?force=true, which discards the stored emails and starts over.
func (h *handler) start(w http.ResponseWriter, r *http.Request) {
	force := false
	if v := r.URL.Query().Get("force"); v != "" {
		var err error
		if force, err = strconv.ParseBool(v); err != nil {
			writeError(w, http.StatusBadRequest, "force must be true or false")
			return
		}
	}

	runID, err := h.ing.Start(r.Context(), force)
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]any{"run_id": runID, "state": store.StateRunning})
	case errors.Is(err, store.ErrRunActive):
		writeError(w, http.StatusConflict, "an ingestion is already running")
	case errors.Is(err, store.ErrAlreadyFinished):
		writeError(w, http.StatusConflict, "ingestion already finished, use ?force=true to start over")
	case errors.Is(err, ingest.ErrStopping):
		writeError(w, http.StatusServiceUnavailable, "service is shutting down")
	default:
		h.internalError(w, "start ingestion", err)
	}
}

// genericFailure replaces stored failure reasons that may contain internal details.
const genericFailure = "ingestion failed, see service logs"

func (h *handler) status(w http.ResponseWriter, r *http.Request) {
	st, err := h.ing.Status(r.Context())
	if err != nil {
		h.internalError(w, "read status", err)
		return
	}
	st.Error = publicReason(st.Error)
	writeJSON(w, http.StatusOK, st)
}

// publicReason passes through the failure reasons we record ourselves. Anything else is an
// error message from a dependency, which can contain file paths or database details.
func publicReason(stored string) string {
	switch stored {
	case "", ingest.ReasonShutdown, store.ReasonHeartbeatLost:
		return stored
	}
	return genericFailure
}

func (h *handler) topSenders(w http.ResponseWriter, r *http.Request) {
	senders, err := h.ing.TopSenders(r.Context(), topSendersLimit)
	if err != nil {
		h.internalError(w, "read top senders", err)
		return
	}
	writeJSON(w, http.StatusOK, senders)
}

func (h *handler) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.db.Ping(ctx); err != nil {
		h.log.Warn("readiness check failed", "error", err)
		writeError(w, http.StatusServiceUnavailable, "database not reachable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// internalError logs the cause and returns a generic message so internals do not leak.
func (h *handler) internalError(w http.ResponseWriter, action string, err error) {
	h.log.Error("request failed", "action", action, "error", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
