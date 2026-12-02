package httpmod_test

import (
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/httpmod"
)

func TestMod_ServesUntilStopped(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "pong") })
	m := httpmod.New("127.0.0.1:0", handler, time.Second)
	if err := m.Init(); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- m.Run() }()

	resp, err := http.Get("http://" + m.Addr())
	if err != nil {
		t.Fatalf("GET error = %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "pong" {
		t.Errorf("body = %q, want pong", body)
	}

	if err := m.Stop(); err != nil {
		t.Errorf("Stop() error = %v", err)
	}
	select {
	case err := <-runErr:
		if err != nil {
			t.Errorf("Run() error = %v, want nil after Stop", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after Stop")
	}
}

func TestMod_InitFailsWhenPortTaken(t *testing.T) {
	first := httpmod.New("127.0.0.1:0", http.NotFoundHandler(), time.Second)
	if err := first.Init(); err != nil {
		t.Fatal(err)
	}
	defer first.Stop() //nolint:errcheck

	second := httpmod.New(first.Addr(), http.NotFoundHandler(), time.Second)
	if err := second.Init(); err == nil {
		t.Error("Init() error = nil, want an error for a taken port")
	}
}

func TestMod_StopForcesCloseWhenHandlerOutlivesTimeout(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	m := httpmod.New("127.0.0.1:0", handler, 50*time.Millisecond)
	if err := m.Init(); err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- m.Run() }()
	go func() {
		resp, err := http.Get("http://" + m.Addr())
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-started

	if err := m.Stop(); err == nil {
		t.Error("Stop() error = nil, want the shutdown deadline error")
	}
	select {
	case err := <-runErr:
		t.Logf("Run() returned: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after forced close")
	}
}
