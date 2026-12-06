package app

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strconv"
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

	cfg := config{
		HTTPAddr:    get("HTTP_ADDR", ":8080"),
		DatabaseURL: get("DATABASE_URL", ""),
		DatasetPath: get("EMAIL_DATASET_PATH", ""),
		Workers:     integer("INGEST_WORKERS", runtime.NumCPU()),
		BatchSize:   integer("INGEST_BATCH_SIZE", 1000),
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
	if len(errs) > 0 {
		return config{}, errors.Join(errs...)
	}
	return cfg, nil
}
