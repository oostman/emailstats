// Package runner runs a set of service modules through a deterministic lifecycle.
//
// Init is called in order. Each module's Run then starts in its own goroutine.
// When the first Run returns, Stop is called on every initialized module in
// reverse order, and Run waits for all remaining Run calls to return.
// The idea is borrowed from github.com/go-srvc/srvc.
package runner

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// ErrModulePanic wraps a panic recovered from a module.
var ErrModulePanic = errors.New("runner: module panicked")

// ErrShutdownTimeout is returned when modules are still running after Options.ShutdownTimeout.
var ErrShutdownTimeout = errors.New("runner: shutdown timed out")

// Module is one long-running part of a service, such as an HTTP server or a database pool.
type Module interface {
	// ID is a stable name used in logs and errors.
	ID() string
	// Init prepares the module. It is called sequentially in registration order.
	Init() error
	// Run blocks until the module is stopped or fails. Returning at all shuts the service down.
	Run() error
	// Stop must make Run return. It is called in reverse registration order.
	Stop() error
}

// Options tunes Run.
type Options struct {
	// ShutdownTimeout bounds how long Run waits for modules to return after shutdown starts.
	// Zero means wait forever.
	ShutdownTimeout time.Duration
	// Logger receives lifecycle events. Defaults to slog.Default().
	Logger *slog.Logger
}

// Run executes the module lifecycle and returns the joined Init, Run and Stop errors.
func Run(opts Options, mods ...Module) error {
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}

	if len(mods) == 0 {
		return nil
	}

	var initialized []Module
	for _, m := range mods {
		log.Info("module init", "module", m.ID())
		if err := safely(m.ID(), "init", m.Init); err != nil {
			return errors.Join(err, stopAll(log, initialized))
		}
		initialized = append(initialized, m)
	}

	type result struct {
		idx int
		err error
	}
	results := make(chan result, len(initialized))
	for i, m := range initialized {
		go func() {
			log.Info("module run", "module", m.ID())
			results <- result{i, safely(m.ID(), "run", m.Run)}
		}()
	}

	var errs []error
	first := <-results
	log.Info("module returned, shutting down", "module", initialized[first.idx].ID(), "error", first.err)
	errs = append(errs, first.err)

	// One deadline covers both the Stop calls and the wait for Run to return,
	// so a Stop that never returns cannot hang the shutdown either.
	var timeout <-chan time.Time
	if opts.ShutdownTimeout > 0 {
		timer := time.NewTimer(opts.ShutdownTimeout)
		defer timer.Stop()
		timeout = timer.C
	}
	stopped := make(chan error, 1)
	go func() { stopped <- stopAll(log, initialized) }()

	pending := make(map[int]struct{})
	for i := range initialized {
		pending[i] = struct{}{}
	}
	delete(pending, first.idx)

	stopping := true
	for stopping || len(pending) > 0 {
		select {
		case err := <-stopped:
			errs = append(errs, err)
			stopping = false
		case r := <-results:
			delete(pending, r.idx)
			errs = append(errs, r.err)
		case <-timeout:
			var stuck []string
			if stopping {
				stuck = append(stuck, "(stop phase)")
			}
			for i, m := range initialized {
				if _, ok := pending[i]; ok {
					stuck = append(stuck, m.ID())
				}
			}
			errs = append(errs, fmt.Errorf("%w: still running: %s", ErrShutdownTimeout, strings.Join(stuck, ", ")))
			return errors.Join(errs...)
		}
	}
	return errors.Join(errs...)
}

func stopAll(log *slog.Logger, mods []Module) error {
	var errs []error
	for i := len(mods) - 1; i >= 0; i-- {
		m := mods[i]
		log.Info("module stop", "module", m.ID())
		errs = append(errs, safely(m.ID(), "stop", m.Stop))
	}
	return errors.Join(errs...)
}

// safely calls fn, converting a panic into an error so other modules can still shut down.
func safely(id, phase string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %s %s: %v", ErrModulePanic, id, phase, r)
		}
	}()
	if err := fn(); err != nil {
		return fmt.Errorf("%s %s: %w", id, phase, err)
	}
	return nil
}

// IdleMod adapts init and stop functions into a Module whose Run just blocks until Stop is called.
// Either function may be nil.
func IdleMod(id string, init, stop func() error) Module {
	return &idleMod{id: id, init: init, stop: stop, done: make(chan struct{})}
}

type idleMod struct {
	id         string
	init, stop func() error
	once       sync.Once
	done       chan struct{}
}

func (m *idleMod) ID() string { return m.id }

func (m *idleMod) Init() error {
	if m.init == nil {
		return nil
	}
	return m.init()
}

func (m *idleMod) Run() error {
	<-m.done
	return nil
}

func (m *idleMod) Stop() error {
	defer m.once.Do(func() { close(m.done) })
	if m.stop == nil {
		return nil
	}
	return m.stop()
}
