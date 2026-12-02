package config_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/config"
)

func lookupFrom(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
}

func TestLoad(t *testing.T) {
	required := map[string]string{"DATABASE_URL": "postgres://x", "ENRON_DATASET_PATH": "/data/e.tar.gz"}
	with := func(extra map[string]string) map[string]string {
		out := map[string]string{}
		for k, v := range required {
			out[k] = v
		}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}

	tests := []struct {
		name    string
		env     map[string]string
		wantErr bool
		check   func(t *testing.T, c config.Config)
	}{
		{
			name: "defaults",
			env:  required,
			check: func(t *testing.T, c config.Config) {
				if c.HTTPAddr != ":8080" || c.BatchSize != 1000 || c.LogLevel != slog.LevelInfo || c.StaleAfter != 30*time.Second {
					t.Errorf("unexpected defaults: %+v", c)
				}
			},
		},
		{
			name: "overrides",
			env:  with(map[string]string{"HTTP_ADDR": ":9", "INGEST_WORKERS": "3", "LOG_LEVEL": "debug", "HEARTBEAT_INTERVAL": "1s", "STALE_AFTER": "4s"}),
			check: func(t *testing.T, c config.Config) {
				if c.HTTPAddr != ":9" || c.Workers != 3 || c.LogLevel != slog.LevelDebug || c.HeartbeatInterval != time.Second {
					t.Errorf("unexpected config: %+v", c)
				}
			},
		},
		{name: "missing database url", env: map[string]string{"ENRON_DATASET_PATH": "/x"}, wantErr: true},
		{name: "missing dataset path", env: map[string]string{"DATABASE_URL": "x"}, wantErr: true},
		{name: "workers not a number", env: with(map[string]string{"INGEST_WORKERS": "many"}), wantErr: true},
		{name: "workers zero", env: with(map[string]string{"INGEST_WORKERS": "0"}), wantErr: true},
		{name: "bad duration", env: with(map[string]string{"SHUTDOWN_TIMEOUT": "soon"}), wantErr: true},
		{name: "bad log level", env: with(map[string]string{"LOG_LEVEL": "loud"}), wantErr: true},
		{name: "stale not longer than heartbeat", env: with(map[string]string{"HEARTBEAT_INTERVAL": "10s", "STALE_AFTER": "10s"}), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := config.Load(lookupFrom(tt.env))
			if (err != nil) != tt.wantErr {
				t.Fatalf("Load() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.check != nil {
				tt.check(t, got)
			}
		})
	}
}
