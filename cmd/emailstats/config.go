package main

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strconv"
	"time"
)

// config is the service configuration, read from environment variables.
type config struct {
	HTTPAddr    string
	DatabaseURL string
	DatasetPath string
	LogLevel    slog.Level

	// Workers is the number of parser goroutines.
	Workers int
	// BatchSize is the number of files written to the database per transaction.
	BatchSize int
	// HeartbeatInterval is how often a running ingestion proves it is alive.
	HeartbeatInterval time.Duration
	// StaleAfter is how long without a heartbeat before a run is considered dead.
	StaleAfter time.Duration
	// ShutdownTimeout is how long in-flight HTTP requests get to finish on shutdown.
	ShutdownTimeout time.Duration
}

// loadConfig reads the configuration using getenv, usually os.Getenv. An empty value counts as unset.
// It reports every problem at once instead of stopping at the first one.
func loadConfig(getenv func(string) string) (config, error) {
	get := func(key, def string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return def
	}
	var errs []error
	integer := func(key string, def int) int {
		v := get(key, "")
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("%s must be a positive integer, got %q", key, v))
			return def
		}
		return n
	}
	duration := func(key string, def time.Duration) time.Duration {
		v := get(key, "")
		if v == "" {
			return def
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration, got %q", key, v))
			return def
		}
		return d
	}

	cfg := config{
		HTTPAddr:          get("HTTP_ADDR", ":8080"),
		DatabaseURL:       get("DATABASE_URL", ""),
		DatasetPath:       get("EMAIL_DATASET_PATH", ""),
		Workers:           integer("INGEST_WORKERS", runtime.NumCPU()),
		BatchSize:         integer("INGEST_BATCH_SIZE", 1000),
		HeartbeatInterval: duration("HEARTBEAT_INTERVAL", 5*time.Second),
		StaleAfter:        duration("STALE_AFTER", 30*time.Second),
		ShutdownTimeout:   duration("SHUTDOWN_TIMEOUT", 20*time.Second),
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	if cfg.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if cfg.DatasetPath == "" {
		errs = append(errs, errors.New("EMAIL_DATASET_PATH is required"))
	}
	if cfg.StaleAfter <= cfg.HeartbeatInterval {
		errs = append(errs, errors.New("STALE_AFTER must be longer than HEARTBEAT_INTERVAL"))
	}
	if len(errs) > 0 {
		return config{}, errors.Join(errs...)
	}
	return cfg, nil
}
