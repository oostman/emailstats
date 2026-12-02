// Package httpmod is a runner module that serves an http.Handler.
package httpmod

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

// Mod runs an HTTP server.
type Mod struct {
	srv             *http.Server
	addr            string
	shutdownTimeout time.Duration
	ln              net.Listener
}

// New returns a module serving handler on addr. Stop drains in-flight requests for up to shutdownTimeout.
func New(addr string, handler http.Handler, shutdownTimeout time.Duration) *Mod {
	return &Mod{
		addr:            addr,
		shutdownTimeout: shutdownTimeout,
		srv: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
}

func (m *Mod) ID() string { return "http" }

// Init binds the port, so address problems fail startup instead of the Run phase.
func (m *Mod) Init() error {
	ln, err := net.Listen("tcp", m.addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", m.addr, err)
	}
	m.ln = ln
	return nil
}

// Addr returns the bound address, valid after Init.
func (m *Mod) Addr() string { return m.ln.Addr().String() }

func (m *Mod) Run() error {
	if err := m.srv.Serve(m.ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (m *Mod) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), m.shutdownTimeout)
	defer cancel()
	err := m.srv.Shutdown(ctx)
	if err != nil {
		// Drain timed out: drop remaining connections so Run can return.
		err = errors.Join(err, m.srv.Close())
	}
	_ = m.ln.Close() // no-op if Serve already closed it; frees the port if Run never started
	return err
}
