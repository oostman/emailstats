package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
)

// topSendersLimit is how many senders GET /top-senders returns.
const topSendersLimit = 10

// handleStart begins an ingestion. Resetting previously imported data is an offline command.
func handleStart(log *slog.Logger, svc *ingest.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("force") {
			encodeError(w, http.StatusBadRequest, "force is no longer supported; use make reset-db")
			return
		}

		runID, err := svc.Start(r.Context())
		switch {
		case err == nil:
			encode(w, http.StatusAccepted, map[string]any{"run_id": runID, "state": store.StateRunning})
		case errors.Is(err, store.ErrRunActive):
			encodeError(w, http.StatusConflict, "an ingestion is already running")
		case errors.Is(err, store.ErrAlreadyFinished):
			encodeError(w, http.StatusConflict, "ingestion already finished, use make reset-db to start over")
		case errors.Is(err, store.ErrArchiveChanged):
			encodeError(w, http.StatusConflict, "archive changed; use make reset-db before importing it")
		case errors.Is(err, ingest.ErrStopping):
			encodeError(w, http.StatusServiceUnavailable, "service is shutting down")
		default:
			internalError(w, r, log, "start ingestion", err)
		}
	})
}

// handleStatus reports the latest ingestion.
func handleStatus(log *slog.Logger, svc *ingest.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st, err := svc.Status(r.Context())
		if err != nil {
			internalError(w, r, log, "read status", err)
			return
		}
		st.Error = publicReason(st.Error)
		encode(w, http.StatusOK, st)
	})
}

// handleTopSenders returns the senders with the most unique emails.
func handleTopSenders(log *slog.Logger, svc *ingest.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		senders, err := svc.TopSenders(r.Context(), topSendersLimit)
		if err != nil {
			internalError(w, r, log, "read top senders", err)
			return
		}
		encode(w, http.StatusOK, senders)
	})
}

func handleHealthz() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		encode(w, http.StatusOK, map[string]string{"status": "ok"})
	})
}

func handleReadyz(log *slog.Logger, svc *ingest.Service, db *store.Store) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if svc.Stopping() {
			encodeError(w, http.StatusServiceUnavailable, "service is shutting down")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			log.Warn("readiness check failed", "error", err)
			encodeError(w, http.StatusServiceUnavailable, "database not reachable")
			return
		}
		encode(w, http.StatusOK, map[string]string{"status": "ready"})
	})
}

// genericFailure replaces stored failure reasons that may contain internal details.
const genericFailure = "ingestion failed, see service logs"

// publicReason passes through the failure reasons we record ourselves. Anything else is an
// error message from a dependency, which can contain file paths or database details.
func publicReason(stored string) string {
	switch stored {
	case "", ingest.ReasonShutdown, store.ReasonHeartbeatLost, store.ErrArchiveChanged.Error():
		return stored
	}
	return genericFailure
}

// internalError logs the cause and returns a generic message so internals do not leak.
// It logs with the request context, so the record carries the request's trace ID.
func internalError(w http.ResponseWriter, r *http.Request, log *slog.Logger, action string, err error) {
	log.ErrorContext(r.Context(), "request failed", "action", action, "error", err)
	encodeError(w, http.StatusInternalServerError, "internal error")
}

func encodeError(w http.ResponseWriter, status int, msg string) {
	encode(w, status, map[string]string{"error": msg})
}

// encode writes v as JSON. All responses go through here, so format changes happen in one place.
func encode(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
