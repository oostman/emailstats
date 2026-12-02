package runner_test

import (
	"errors"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/runner"
)

type events struct {
	mu   sync.Mutex
	list []string
}

func (e *events) add(s string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, s)
}

func (e *events) get() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.list...)
}

// fakeMod blocks in Run until Stop, unless runErr/runPanic make it return straight away.
type fakeMod struct {
	id        string
	ev        *events
	initErr   error
	runErr    error
	returnNow bool
	runPanic  bool
	stopPanic bool
	ignore    bool // Run never returns, even after Stop
	stopHangs bool // Stop never returns
	done      chan struct{}
	once      sync.Once
}

func newMod(ev *events, id string) *fakeMod {
	return &fakeMod{id: id, ev: ev, done: make(chan struct{})}
}

func (m *fakeMod) ID() string { return m.id }
func (m *fakeMod) Init() error {
	m.ev.add("init " + m.id)
	return m.initErr
}

func (m *fakeMod) Run() error {
	m.ev.add("run " + m.id)
	if m.runPanic {
		panic("boom")
	}
	if m.returnNow {
		return m.runErr
	}
	if m.ignore {
		select {}
	}
	<-m.done
	return m.runErr
}

func (m *fakeMod) Stop() error {
	m.ev.add("stop " + m.id)
	if m.stopHangs {
		select {}
	}
	if m.stopPanic {
		panic("stop boom")
	}
	m.once.Do(func() { close(m.done) })
	return nil
}

var quiet = runner.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), ShutdownTimeout: 200 * time.Millisecond}

func TestRun_Lifecycle(t *testing.T) {
	boom := errors.New("run failed")
	initFail := errors.New("init failed")

	tests := []struct {
		name      string
		setup     func(a, b, c *fakeMod)
		wantErrIs error
		// wantOrder checks only init and stop events, whose order is deterministic.
		wantOrder []string
	}{
		{
			name:      "first Run returning stops all modules in reverse order",
			setup:     func(a, b, c *fakeMod) { b.returnNow = true },
			wantOrder: []string{"init a", "init b", "init c", "stop c", "stop b", "stop a"},
		},
		{
			name:      "Run error is returned",
			setup:     func(a, b, c *fakeMod) { c.returnNow, c.runErr = true, boom },
			wantErrIs: boom,
			wantOrder: []string{"init a", "init b", "init c", "stop c", "stop b", "stop a"},
		},
		{
			name:      "Init failure stops only initialized modules",
			setup:     func(a, b, c *fakeMod) { b.initErr = initFail },
			wantErrIs: initFail,
			wantOrder: []string{"init a", "init b", "stop a"},
		},
		{
			name:      "Run panic is recovered and others still stop",
			setup:     func(a, b, c *fakeMod) { a.runPanic = true },
			wantErrIs: runner.ErrModulePanic,
			wantOrder: []string{"init a", "init b", "init c", "stop c", "stop b", "stop a"},
		},
		{
			name:      "Stop panic is recovered and remaining modules still stop",
			setup:     func(a, b, c *fakeMod) { a.returnNow, c.stopPanic = true, true },
			wantErrIs: runner.ErrModulePanic,
			wantOrder: []string{"init a", "init b", "init c", "stop c", "stop b", "stop a"},
		},
		{
			name:      "module ignoring Stop hits the shutdown timeout",
			setup:     func(a, b, c *fakeMod) { a.returnNow, c.ignore = true, true },
			wantErrIs: runner.ErrShutdownTimeout,
			wantOrder: []string{"init a", "init b", "init c", "stop c", "stop b", "stop a"},
		},
		{
			name:      "Stop that never returns hits the shutdown timeout",
			setup:     func(a, b, c *fakeMod) { a.returnNow, c.stopHangs = true, true },
			wantErrIs: runner.ErrShutdownTimeout,
			wantOrder: []string{"init a", "init b", "init c", "stop c"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev := &events{}
			a, b, c := newMod(ev, "a"), newMod(ev, "b"), newMod(ev, "c")
			tt.setup(a, b, c)

			err := runner.Run(quiet, a, b, c)

			if tt.wantErrIs == nil && err != nil {
				t.Errorf("Run() error = %v, want nil", err)
			}
			if tt.wantErrIs != nil && !errors.Is(err, tt.wantErrIs) {
				t.Errorf("Run() error = %v, want it to wrap %v", err, tt.wantErrIs)
			}
			var got []string
			for _, e := range ev.get() {
				if len(e) >= 4 && (e[:4] == "init" || e[:4] == "stop") {
					got = append(got, e)
				}
			}
			if !reflect.DeepEqual(got, tt.wantOrder) {
				t.Errorf("events = %v, want %v", got, tt.wantOrder)
			}
		})
	}
}

func TestIdleMod(t *testing.T) {
	var inited, stopped bool
	idle := runner.IdleMod("idle", func() error { inited = true; return nil }, func() error { stopped = true; return nil })
	trigger := newMod(&events{}, "trigger")
	trigger.returnNow = true

	if err := runner.Run(quiet, idle, trigger); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if !inited || !stopped {
		t.Errorf("init called = %v, stop called = %v, want both true", inited, stopped)
	}
}

func TestRun_NoModules(t *testing.T) {
	if err := runner.Run(quiet); err != nil {
		t.Errorf("Run() error = %v, want nil", err)
	}
}

func TestRun_DuplicateIDsAreAllWaitedFor(t *testing.T) {
	ev := &events{}
	trigger := newMod(ev, "same")
	trigger.returnNow = true
	stuck := newMod(ev, "same")
	stuck.ignore = true

	err := runner.Run(quiet, trigger, stuck)

	if !errors.Is(err, runner.ErrShutdownTimeout) {
		t.Errorf("Run() error = %v, want it to wrap ErrShutdownTimeout", err)
	}
}
