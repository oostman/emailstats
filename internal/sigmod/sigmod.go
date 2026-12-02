// Package sigmod is a runner module that returns when the process receives a termination signal.
package sigmod

import (
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// Mod waits for a signal so the rest of the service can shut down gracefully.
type Mod struct {
	signals []os.Signal
	ch      chan os.Signal
	done    chan struct{}
	once    sync.Once
}

// New returns a module listening for SIGINT and SIGTERM, or the given signals.
func New(signals ...os.Signal) *Mod {
	if len(signals) == 0 {
		signals = []os.Signal{os.Interrupt, syscall.SIGTERM}
	}
	return &Mod{signals: signals, ch: make(chan os.Signal, 1), done: make(chan struct{})}
}

func (m *Mod) ID() string { return "signal" }

func (m *Mod) Init() error {
	signal.Notify(m.ch, m.signals...)
	return nil
}

// Run blocks until a signal arrives or Stop is called.
func (m *Mod) Run() error {
	select {
	case <-m.ch:
	case <-m.done:
	}
	return nil
}

func (m *Mod) Stop() error {
	signal.Stop(m.ch)
	m.once.Do(func() { close(m.done) })
	return nil
}
