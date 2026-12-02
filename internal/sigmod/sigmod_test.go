package sigmod_test

import (
	"syscall"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/sigmod"
)

func runAsync(m *sigmod.Mod) <-chan error {
	done := make(chan error, 1)
	go func() { done <- m.Run() }()
	return done
}

func waitReturned(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
}

func TestRun_ReturnsOnSignal(t *testing.T) {
	m := sigmod.New(syscall.SIGUSR1)
	if err := m.Init(); err != nil {
		t.Fatal(err)
	}
	defer m.Stop() //nolint:errcheck
	done := runAsync(m)

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	waitReturned(t, done)
}

func TestRun_ReturnsOnStop(t *testing.T) {
	m := sigmod.New(syscall.SIGUSR1)
	if err := m.Init(); err != nil {
		t.Fatal(err)
	}
	done := runAsync(m)

	if err := m.Stop(); err != nil {
		t.Fatal(err)
	}
	waitReturned(t, done)
}
