package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testarchive"
	"github.com/oostman/emailstats/internal/testdb"
)

// client does not keep connections alive. The Go client may dial a spare connection and leave it unused,
// and http.Server.Shutdown waits several seconds for such a connection, which made shutdown look hung.
var client = &http.Client{
	Transport: &http.Transport{DisableKeepAlives: true},
	Timeout:   10 * time.Second,
}

// startApp runs the whole program against an isolated database and returns its base URL.
// The program is stopped, and must exit cleanly, when the test ends.
func startApp(t *testing.T, archivePath string) (baseURL, databaseURL string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	t.Setenv("OTEL_SDK_DISABLED", "true")
	databaseURL = testdb.URL(t)
	env := map[string]string{
		"DATABASE_URL":       databaseURL,
		"EMAIL_DATASET_PATH": archivePath,
		"HTTP_ADDR":          addr,
		"INGEST_WORKERS":     "2",
		"INGEST_BATCH_SIZE":  "2",
		"HEARTBEAT_INTERVAL": "50ms",
		"STALE_AFTER":        "5s",
		"SHUTDOWN_TIMEOUT":   "5s",
	}
	ctx, cancel := context.WithCancel(context.Background())
	var runErr error
	finished := make(chan struct{})
	go func() {
		runErr = run(ctx, getenvFrom(env), io.Discard)
		close(finished)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-finished:
			if runErr != nil {
				t.Errorf("run() error = %v, want nil after shutdown", runErr)
			}
		case <-time.After(15 * time.Second):
			t.Error("run() did not return after its context was canceled")
		}
	})

	base := "http://" + addr
	deadline := time.Now().Add(15 * time.Second)
	for {
		select {
		case <-finished:
			t.Fatalf("run() exited during startup: %v", runErr)
		default:
		}
		if resp, err := client.Get(base + "/readyz"); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return base, databaseURL
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("service not ready after 15s")
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func call(t *testing.T, method, url string) (status int, body string) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

func getStatus(t *testing.T, base string) ingest.Status {
	t.Helper()
	code, body := call(t, http.MethodGet, base+"/status")
	if code != http.StatusOK {
		t.Fatalf("GET /status = %d %s", code, body)
	}
	var st ingest.Status
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatalf("decode status %q: %v", body, err)
	}
	return st
}

// waitForEnd polls /status until the ingestion finished or failed.
func waitForEnd(t *testing.T, base string) ingest.Status {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		st := getStatus(t, base)
		if st.State == store.StateFinished || st.State == store.StateFailed {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("ingestion still %q after 15s", st.State)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func sampleArchivePath(t *testing.T) string {
	return testarchive.Write(t,
		testarchive.F("maildir/", ""),
		testarchive.F("maildir/kay/inbox/1.", testarchive.Email("1", "a", "kay@example.com", "Contract", "Please sign.\r\n")),
		testarchive.F("maildir/kay/all_documents/1.", testarchive.Email("2", "b", "kay@example.com", "Contract", "Please sign.\r\n")),
		testarchive.F("maildir/vince/inbox/1.", testarchive.Email("3", "c", "vince@example.com", "Hello", "Hi.\r\n")),
		testarchive.F("maildir/vince/inbox/2.", testarchive.Email("4", "c", "vince@example.com", "Hello again", "Hi.\r\n")),
		testarchive.F("maildir/vince/inbox/3.", testarchive.Email("5", "c", "vince@example.com", "Third", "Hi.\r\n")),
	)
}

func TestEndToEnd_Ingestion(t *testing.T) {
	base, databaseURL := startApp(t, sampleArchivePath(t))

	t.Run("before any ingestion", func(t *testing.T) {
		tests := []struct {
			name, method, path string
			wantStatus         int
			wantBody           string
		}{
			{"liveness", "GET", "/healthz", 200, `"ok"`},
			{"readiness", "GET", "/readyz", 200, `"ready"`},
			{"status is idle", "GET", "/status", 200, `"state":"idle","finished":false`},
			{"no top senders yet", "GET", "/top-senders", 200, `[]`},
			{"start with removed force parameter", "POST", "/start?force=maybe", 400, "make reset-db"},
			{"start with GET", "GET", "/start", 405, ""},
			{"unknown path", "GET", "/nope", 404, ""},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				code, body := call(t, tt.method, base+tt.path)
				if code != tt.wantStatus || !strings.Contains(body, tt.wantBody) {
					t.Errorf("%s %s = %d %s, want %d containing %q", tt.method, tt.path, code, body, tt.wantStatus, tt.wantBody)
				}
			})
		}
	})

	t.Run("ingest, report and top senders", func(t *testing.T) {
		if code, body := call(t, http.MethodPost, base+"/start"); code != http.StatusAccepted || !strings.Contains(body, `"run_id"`) {
			t.Fatalf("POST /start = %d %s, want 202 with a run id", code, body)
		}

		st := waitForEnd(t, base)

		if !st.Finished || st.FilesProcessed != 5 || st.TotalFiles == nil || *st.TotalFiles != 5 || st.UniqueEmails != 4 {
			t.Errorf("status = %+v, want finished, 5 of 5 files, 4 unique emails", st)
		}
		_, body := call(t, http.MethodGet, base+"/top-senders")
		var top []store.SenderCount
		if err := json.Unmarshal([]byte(body), &top); err != nil {
			t.Fatalf("decode %q: %v", body, err)
		}
		want := []store.SenderCount{{Sender: "vince@example.com", Emails: 3}, {Sender: "kay@example.com", Emails: 1}}
		if !reflect.DeepEqual(top, want) {
			t.Errorf("top senders = %v, want %v", top, want)
		}
	})

	t.Run("second start needs a reset", func(t *testing.T) {
		if code, body := call(t, http.MethodPost, base+"/start"); code != http.StatusConflict || !strings.Contains(body, "reset-db") {
			t.Errorf("POST /start after finish = %d %s, want 409 mentioning reset-db", code, body)
		}

		if code, body := call(t, http.MethodPost, base+"/start?force=true"); code != http.StatusBadRequest {
			t.Fatalf("POST /start?force=true = %d %s, want 400", code, body)
		}
		if err := resetDatabase(t.Context(), databaseURL, io.Discard); err != nil {
			t.Fatal(err)
		}
		if st := getStatus(t, base); st.State != "idle" || st.UniqueEmails != 0 {
			t.Fatalf("status after reset = %+v, want idle with no emails", st)
		}
		if code, body := call(t, http.MethodPost, base+"/start"); code != http.StatusAccepted {
			t.Fatalf("POST /start after reset = %d %s, want 202", code, body)
		}
		st := waitForEnd(t, base)
		if !st.Finished || st.UniqueEmails != 4 {
			t.Errorf("status after restart = %+v, want finished with the same 4 unique emails", st)
		}
	})
}

func TestEndToEnd_FailedIngestionDoesNotLeakDetails(t *testing.T) {
	secretDir := filepath.Join(t.TempDir(), "secret-dir")
	if err := os.Mkdir(secretDir, 0o700); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(secretDir, "corrupt.tar.gz")
	if err := os.WriteFile(bad, []byte("not gzip"), 0o600); err != nil {
		t.Fatal(err)
	}
	base, _ := startApp(t, bad)
	if code, body := call(t, http.MethodPost, base+"/start"); code != http.StatusAccepted {
		t.Fatalf("POST /start = %d %s", code, body)
	}

	st := waitForEnd(t, base)

	if st.State != store.StateFailed || st.Finished {
		t.Errorf("status = %+v, want failed", st)
	}
	_, body := call(t, http.MethodGet, base+"/status")
	if strings.Contains(body, "secret-dir") || !strings.Contains(body, "see service logs") {
		t.Errorf("status body = %s, want a generic failure without the archive path", body)
	}
}

func TestRun_ReportsConfigurationErrors(t *testing.T) {
	err := run(context.Background(), getenvFrom(map[string]string{}), io.Discard)

	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("run() error = %v, want it to mention DATABASE_URL", err)
	}
}
