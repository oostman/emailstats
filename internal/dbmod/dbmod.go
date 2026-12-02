// Package dbmod is a runner module that owns the Postgres connection pool.
package dbmod

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
)

// Migrate prepares the schema once the database is reachable.
type Migrate func(ctx context.Context, db *sql.DB) error

// Mod opens the pool in Init, waiting for the database to accept connections, and closes it in Stop.
type Mod struct {
	url            string
	migrate        Migrate
	connectTimeout time.Duration

	db   *sql.DB
	once sync.Once
	done chan struct{}
}

// New returns a module for the given connection URL. migrate may be nil.
func New(url string, migrate Migrate) *Mod {
	return &Mod{url: url, migrate: migrate, connectTimeout: 30 * time.Second, done: make(chan struct{})}
}

func (m *Mod) ID() string { return "database" }

// DB returns the pool, valid after Init.
func (m *Mod) DB() *sql.DB { return m.db }

// Ping reports whether the database is reachable, for readiness probes.
func (m *Mod) Ping(ctx context.Context) error { return m.db.PingContext(ctx) }

func (m *Mod) Init() error {
	db, err := sql.Open("pgx", m.url)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), m.connectTimeout)
	defer cancel()
	if err := waitForPing(ctx, db); err != nil {
		_ = db.Close()
		return err
	}
	if m.migrate != nil {
		if err := m.migrate(ctx, db); err != nil {
			_ = db.Close()
			return err
		}
	}
	m.db = db
	return nil
}

// waitForPing retries so the service can start while Postgres is still booting, as in docker compose.
func waitForPing(ctx context.Context, db *sql.DB) error {
	var err error
	for {
		if err = db.PingContext(ctx); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("database not reachable: %w", err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (m *Mod) Run() error {
	<-m.done
	return nil
}

func (m *Mod) Stop() error {
	m.once.Do(func() { close(m.done) })
	if m.db == nil {
		return nil
	}
	return m.db.Close()
}
