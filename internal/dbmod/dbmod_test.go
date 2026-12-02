package dbmod_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/dbmod"
)

func TestMod_InitPingStop(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	m := dbmod.New(url, nil)
	if err := m.Init(); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Ping(ctx); err != nil {
		t.Errorf("Ping() error = %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- m.Run() }()
	if err := m.Stop(); err != nil {
		t.Errorf("Stop() error = %v", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Errorf("Run() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after Stop")
	}
}
