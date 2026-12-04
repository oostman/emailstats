# Observability

`emailstats` exports metrics, traces, and structured logs over **OpenTelemetry (OTLP/HTTP)**. Everything is configured with standard `OTEL_*` environment variables and is **off by default** unless an OTLP endpoint is set—so the service runs with no collector and zero export overhead.

## How it is wired

- `internal/telemetry/telemetry.go` checks `OTEL_SDK_DISABLED` and `OTEL_EXPORTER_OTLP_*ENDPOINT`. When enabled, it installs global meter, tracer, and logger providers exporting over OTLP/HTTP, with `service.name` defaulting to `emailstats` (overridable via `OTEL_SERVICE_NAME`).
- On shutdown, `run()` flushes all three providers last, with a 5-second timeout (`flushTimeout`).
- Pointing `OTEL_EXPORTER_OTLP_ENDPOINT` at any OTLP-compatible backend requires no code changes.

## Metrics

Ingestion instruments live in `internal/ingest/instrument.go`:

| Metric | Type | Unit | Description |
|---|---|---|---|
| `emailstats.files.processed` | Counter | `{file}` | Archive files processed |
| `emailstats.files.skipped` | Counter | `{file}` | Archive files that were not usable emails |
| `emailstats.emails.inserted` | Counter | `{email}` | Unique emails stored |
| `emailstats.emails.duplicate` | Counter | `{email}` | Usable emails already present in Postgres |
| `emailstats.ingest.running` | UpDownCounter | `{run}` | Active ingestion runs |
| `emailstats.batch.duration` | Histogram | `s` | Time to write one batch transaction |
| `emailstats.ingest.duration` | Histogram | `s` | Total run duration (tagged with `outcome`: `finished`, `failed`, `interrupted`, `lost`) |

HTTP request metrics are recorded automatically by `otelhttp` in `cmd/emailstats/server.go`, excluding `/healthz` and `/readyz` so liveness/readiness probes do not drown out real traffic.

## Traces

- **Ingestion**: each run opens a root `ingest.run` span (`run_id`, `outcome`), with one child `ingest.batch` span per database transaction (`files`, `skipped`, `inserted`). Errors are recorded on the span with status `Error`.
- **HTTP**: `otelhttp` creates one span per request (excluding `/healthz` and `/readyz`). Span names use the registered route pattern (e.g. `GET /status`, or `unmatched route`), never raw user-supplied paths, to avoid unbounded cardinality.

## Logs & trace correlation

- Logs are written as JSON via `log/slog` to stdout at `LOG_LEVEL`.
- When OTLP export is enabled, `telemetry.LogHandler` fans records out to both stdout and `otelslog` (applying `LOG_LEVEL` to both outputs).
- Log records emitted with a span context—such as during an ingestion run or a failed HTTP request—automatically carry the trace ID, letting you jump directly between logs and traces in Grafana.

## Local stack (Grafana LGTM)

`make up` starts `grafana/otel-lgtm` alongside the app and Postgres, providing Prometheus (metrics), Tempo (traces), Loki (logs), and Grafana in one container.

- Open Grafana at <http://localhost:3000>.
- The files in `grafana/` replace the image's default dashboards and unused Pyroscope datasource, making the `emailstats` dashboard the home page.
- The dashboard shows ingestion totals and throughput, batch latency, HTTP traffic, recent run traces, and correlated service logs.
