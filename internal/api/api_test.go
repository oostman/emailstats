package api_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/oostman/emailstats/internal/api"
	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
)

type fakeIngester struct {
	startErr   error
	status     ingest.Status
	statusErr  error
	senders    []store.SenderCount
	sendersErr error

	gotForce bool
	gotLimit int
}

func (f *fakeIngester) Start(_ context.Context, force bool) (int64, error) {
	f.gotForce = force
	if f.startErr != nil {
		return 0, f.startErr
	}
	return 7, nil
}
func (f *fakeIngester) Status(context.Context) (ingest.Status, error) { return f.status, f.statusErr }
func (f *fakeIngester) TopSenders(_ context.Context, n int) ([]store.SenderCount, error) {
	f.gotLimit = n
	return f.senders, f.sendersErr
}

type fakeDB struct{ err error }

func (f fakeDB) Ping(context.Context) error { return f.err }

func TestHandler(t *testing.T) {
	total := int64(10)
	tests := []struct {
		name       string
		method     string
		target     string
		ing        *fakeIngester
		db         fakeDB
		wantStatus int
		wantBody   string // substring of the JSON body
		wantForce  bool
	}{
		{name: "start accepted", method: "POST", target: "/start", ing: &fakeIngester{},
			wantStatus: 202, wantBody: `"run_id":7`},
		{name: "start with force", method: "POST", target: "/start?force=true", ing: &fakeIngester{},
			wantStatus: 202, wantForce: true},
		{name: "start with invalid force", method: "POST", target: "/start?force=maybe", ing: &fakeIngester{},
			wantStatus: 400, wantBody: "force must be"},
		{name: "start while running", method: "POST", target: "/start", ing: &fakeIngester{startErr: store.ErrRunActive},
			wantStatus: 409, wantBody: "already running"},
		{name: "start after finished", method: "POST", target: "/start", ing: &fakeIngester{startErr: store.ErrAlreadyFinished},
			wantStatus: 409, wantBody: "force=true"},
		{name: "start while shutting down", method: "POST", target: "/start", ing: &fakeIngester{startErr: ingest.ErrStopping},
			wantStatus: 503},
		{name: "start with unexpected error hides details", method: "POST", target: "/start", ing: &fakeIngester{startErr: errors.New("pq: secret detail")},
			wantStatus: 500, wantBody: "internal error"},
		{name: "start with GET is not allowed", method: "GET", target: "/start", ing: &fakeIngester{},
			wantStatus: 405},
		{name: "status", method: "GET", target: "/status",
			ing:        &fakeIngester{status: ingest.Status{RunID: 1, State: "running", FilesProcessed: 4, TotalFiles: &total, UniqueEmails: 3}},
			wantStatus: 200, wantBody: `"files_processed":4,"total_files":10,"unique_emails":3`},
		{name: "status before any run", method: "GET", target: "/status",
			ing:        &fakeIngester{status: ingest.Status{State: ingest.StateIdle}},
			wantStatus: 200, wantBody: `"state":"idle","finished":false`},
		{name: "status hides internal failure details", method: "GET", target: "/status",
			ing:        &fakeIngester{status: ingest.Status{State: "failed", Error: "open file:///srv/secret/enron.tar.gz: no such file"}},
			wantStatus: 200, wantBody: "ingestion failed, see service logs"},
		{name: "status keeps known failure reasons", method: "GET", target: "/status",
			ing:        &fakeIngester{status: ingest.Status{State: "failed", Error: ingest.ReasonShutdown}},
			wantStatus: 200, wantBody: ingest.ReasonShutdown},
		{name: "status error", method: "GET", target: "/status", ing: &fakeIngester{statusErr: errors.New("db down")},
			wantStatus: 500, wantBody: "internal error"},
		{name: "top senders", method: "GET", target: "/top-senders",
			ing:        &fakeIngester{senders: []store.SenderCount{{Sender: "a@x.com", Emails: 3}}},
			wantStatus: 200, wantBody: `[{"sender":"a@x.com","emails":3}]`},
		{name: "top senders when empty is an empty list", method: "GET", target: "/top-senders",
			ing:        &fakeIngester{senders: []store.SenderCount{}},
			wantStatus: 200, wantBody: `[]`},
		{name: "top senders error", method: "GET", target: "/top-senders", ing: &fakeIngester{sendersErr: errors.New("db down")},
			wantStatus: 500},
		{name: "healthz", method: "GET", target: "/healthz", ing: &fakeIngester{}, wantStatus: 200},
		{name: "readyz when database is up", method: "GET", target: "/readyz", ing: &fakeIngester{}, wantStatus: 200},
		{name: "readyz when database is down", method: "GET", target: "/readyz", ing: &fakeIngester{}, db: fakeDB{errors.New("refused")},
			wantStatus: 503},
		{name: "unknown path", method: "GET", target: "/nope", ing: &fakeIngester{}, wantStatus: 404},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := api.New(tt.ing, tt.db, slog.New(slog.NewTextHandler(io.Discard, nil)))
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, httptest.NewRequest(tt.method, tt.target, nil))

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantBody != "" && !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Errorf("body = %s, want it to contain %s", rec.Body, tt.wantBody)
			}
			if strings.Contains(rec.Body.String(), "secret") {
				t.Errorf("body leaks internal error: %s", rec.Body)
			}
			if tt.wantStatus < 400 || tt.wantStatus == 409 {
				if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
					t.Errorf("Content-Type = %q, want application/json", ct)
				}
			}
			if tt.wantForce != tt.ing.gotForce {
				t.Errorf("force passed to Start = %v, want %v", tt.ing.gotForce, tt.wantForce)
			}
		})
	}
}

func TestTopSenders_AsksForTen(t *testing.T) {
	ing := &fakeIngester{senders: []store.SenderCount{}}
	h := api.New(ing, fakeDB{}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/top-senders", nil))

	if ing.gotLimit != 10 {
		t.Errorf("limit = %d, want 10", ing.gotLimit)
	}
}
