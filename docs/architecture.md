# Architecture

## Overview

```
POST /start ─▶ API ─▶ Postgres ◀─ lease heartbeat ── ingestion goroutine
GET  /status        runs, emails, sender_counts              │
GET  /top-senders                                            ▼
                                      archive reader ─▶ parse workers ─▶ batch writer
                                      (tar.gz stream)   (clean + hash)   (1 tx / 1000 files)
```

The HTTP API is stateless and reads directly from Postgres. `POST /start` acquires a database-backed run lease and launches a background ingestion pipeline that streams the archive, parses and hashes emails in parallel, and commits results in batches.

## Input contract

- **Format**: a `.tar.gz` archive containing one raw RFC 822 email per regular file, in any directory layout.
- **Streaming**: the archive is read as a stream and never extracted to disk.
- **Safety bounds**: member paths must be archive-relative, and individual files are capped at 32 MiB.
- **Two passes**: the current `FileSource` reader requires a seekable file. Pass 1 counts regular files (so `GET /status` can report `total_files`) and hashes the compressed archive; pass 2 streams and ingests the emails. Keep the archive unchanged for the duration of a run.
- **Resume guard**: if committed emails already exist when retrying a failed run, the service verifies the archive's SHA-256 fingerprint before writing another batch. Switching archives requires `reset-db` first.

## Ingestion pipeline

1. **Archive reader** streams tar entries from the gzip reader into a bounded channel.
2. **Parse workers** (`INGEST_WORKERS`, default `runtime.NumCPU()`) read raw bytes, parse headers, normalize the body, and compute the identity hash:
   - Normalize CRLF to LF before splitting headers from body.
   - Decode quoted-printable transfer encoding.
   - Strip trailing whitespace per line and trim leading/trailing whitespace on the body.
   - Hash **normalized sender + `Date` + `Subject` + cleaned body** (details and Enron measurements in [dataset.md](dataset.md)).
3. **Batch writer** groups results into transactions of `INGEST_BATCH_SIZE` files (default `1000`). Because channels are bounded, a slow database naturally applies backpressure to the reader, keeping memory usage low (21–38 MB on the Enron archive).

Inside each batch transaction, the writer:
1. Verifies the run still holds its lease.
2. Inserts emails with `INSERT ... ON CONFLICT DO NOTHING RETURNING ...`.
3. Increments `sender_counts` only for rows that were actually inserted.
4. Updates `runs` (`files_processed`, `skipped`, `unique_emails`) atomically in the same transaction.

Because deduplication and counting happen in one transaction, retried batches can never double-count.

## Storage & multi-replica safety

Migrations live in `internal/store/migrations/` and run on startup.

| Table | Role |
|---|---|
| `sources` | Registered dataset URIs (`id`, `uri`). |
| `emails` | One row per unique email: `hash` (PK), `sender`, `sent_at`, `subject`, `source_id`, `path`. No bodies stored (~75 MB for Enron). |
| `sender_counts` | Materialized unique email counts per sender, indexed by `(emails DESC, sender)` for fast `GET /top-senders`. |
| `runs` | Ingestion attempts: `state` (`running`, `finished`, `failed`), `lease_until`, `archive_hash`, `total_files`, `files_processed`, `unique_emails`, `skipped`, `error`. |

Concurrency and run admission are enforced in Postgres (`StartRun`):
- **Ingest once**: `POST /start` is accepted only when no run exists (`idle`) or the latest run `failed`. Once a run reaches `finished`, further `POST /start` requests are refused with `409 Conflict` until `reset-db` clears the imported data.
- A unique partial index (`runs_one_running`) allows at most one `running` row across all instances; concurrent `POST /start` calls while a run is active also return `409 Conflict`.
- The active worker periodically extends `lease_until` (`HEARTBEAT_INTERVAL`).
- If an instance crashes and its lease expires (`STALE_AFTER`), the next `POST /start` marks the stale run failed and takes over.
- Every batch checks lease ownership before committing, so a partitioned or slow worker that lost its lease stops writing cleanly.
- `GET /status` reads progress and `unique_emails` from a single `runs` row and never mutates state.

## Lifecycle & graceful shutdown

`main` delegates to `run(ctx, getenv, logOut)` in `cmd/emailstats/run.go`. Setup resources are cleaned up with `defer` in reverse order. Because `run` receives its environment and log sink as arguments, end-to-end tests start the full service in-process and exercise it over real HTTP and Postgres.

On `SIGINT` or `SIGTERM`:
1. The context cancels, interrupting any active ingestion.
2. The HTTP server drains in-flight requests and the ingestion worker records `interrupted by shutdown` within the shared `SHUTDOWN_TIMEOUT` budget.
3. The database pool closes (skipped if the shutdown budget already expired so exit does not block).
4. OpenTelemetry providers flush buffered signals last (up to 5s).

## Code layout

```text
cmd/emailstats       main, run (wiring & shutdown), config, routes, handlers, reset-db CLI
internal/email       RFC 822 parsing, body cleaning, identity hashing
internal/ingest      archive reader, bounded worker pipeline, ingestion service & instrumentation
internal/store       SQL queries, migrations, lease & batch transactions
internal/telemetry   OTLP/HTTP setup and slog bridge
```

## Configuration

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | required | Postgres connection URL |
| `EMAIL_DATASET_PATH` | required | Path to the `.tar.gz` archive |
| `HTTP_ADDR` | `:8080` | HTTP listen address |
| `INGEST_WORKERS` | `runtime.NumCPU()` | Parallel parser goroutines |
| `INGEST_BATCH_SIZE` | `1000` | Files committed per database transaction |
| `HEARTBEAT_INTERVAL` | `5s` | How often an active run renews its lease |
| `STALE_AFTER` | `30s` | Lease TTL before a dead run can be taken over (must exceed `HEARTBEAT_INTERVAL`) |
| `SHUTDOWN_TIMEOUT` | `20s` | Shared budget for HTTP drain and ingestion cleanup (telemetry gets up to 5s after) |
| `LOG_LEVEL` | `info` | `slog` level (`debug`, `info`, `warn`, `error`) |

OpenTelemetry configuration uses standard `OTEL_*` variables; see [observability.md](observability.md).

## Benchmarks

Measured on Apple M3 Max with Postgres 17 in Docker against the full Enron archive:

| Metric | Value |
|---|---|
| Initial file count pass (included in total) | ~6 s |
| Whole ingestion (local binary) | 23 s |
| Whole ingestion (`docker compose`) | 25–29 s |
| Files / unique emails | 517,401 / 254,459 |
| Duplicates skipped | 262,942 |
| Batches written | 518 |
| Peak memory | 21–38 MB |
| Database size | 75 MB |

The top-10 sender results were verified against an independent Python implementation of the same rules.
