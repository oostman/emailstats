# Architecture

## Overview

```mermaid
flowchart LR
    client([Client])
    db[("Postgres<br/>runs, emails, sender_counts")]
    archive[/"archive .tar.gz"/]

    subgraph ingestion ["Background ingestion"]
        reader[Archive reader]
        workers["Parse workers<br/>clean and hash"]
        writer["Batch writer<br/>1 transaction per 1000 files"]
        heartbeat["Heartbeat<br/>renews the lease"]
    end

    client -- "POST /start" --> reader
    client -- "GET /status, /top-senders" --> db
    archive --> reader
    reader -- queue --> workers
    workers -- queue --> writer
    writer --> db
    heartbeat --> db
    writer -. backpressure .-> reader
```

The HTTP API is stateless and reads directly from Postgres. `POST /start` acquires a database-backed run lease and launches a background ingestion pipeline that streams the archive, parses and hashes emails in parallel, and commits results in batches.

## Input contract

- **Format**: a `.tar.gz` archive containing one raw RFC 822 email per regular file, in any directory layout.
- **Safety bounds**: archives with absolute, `..` or otherwise malformed file names are rejected, and each file is capped at 32 MiB.
- **Two passes**: the archive must be a seekable local file. Pass 1 counts regular files (so `GET /status` can report `total_files`); pass 2 streams and ingests the emails. Keep the archive unchanged for the duration of a run.
- **Resume guard**: if committed emails already exist when retrying a failed run, the retry must read the same dataset path; otherwise `POST /start` returns `409`. Switching datasets requires `reset-db` first.

## Ingestion pipeline

1. **Archive reader** streams tar entries from the gzip reader into a fixed-size queue (a bounded channel), waiting whenever the queue is full.
2. **Parse workers** (one per CPU core by default, `INGEST_WORKERS`) each take raw emails from the queue, clean them, and compute their hash, in parallel (rules in [dataset.md](dataset.md)).
3. **Batch writer** groups results into transactions of `INGEST_BATCH_SIZE` files (default `1000`). Because the queues have a fixed size, a slow database makes the workers and then the reader wait (backpressure), so memory stays small.

Inside each batch transaction, the writer:
1. Checks that the run still holds its lease (its time-limited claim on the ingestion slot, renewed by heartbeats), so a stalled worker that has been replaced cannot write.
2. Inserts emails with `INSERT ... ON CONFLICT DO NOTHING RETURNING ...`.
3. Updates `runs` (`files_processed`, `skipped`, `unique_emails`) atomically in the same transaction.

Because deduplication and the progress counters commit in one transaction, retried batches can never double-count.

When a run finishes, `FinishRun` refreshes the `sender_counts` materialized view in the same transaction, so `GET /top-senders` reflects the last finished run and stays empty or stale while an ingestion is running.

### A run end to end

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant DB as Postgres
    participant I as Ingestion

    C->>A: POST /start
    A->>DB: StartRun, claim the slot and set lease_until
    A-->>C: 202 Accepted with the run id
    A->>I: launch the run in the background

    par Ingest
        I->>DB: count files, store total_files
        loop each batch of 1000 files
            I->>DB: check lease, insert emails, update progress (one transaction)
        end
        I->>DB: FinishRun, mark finished and refresh sender_counts
    and Heartbeat
        loop every 5 seconds
            I->>DB: push lease_until forward
        end
    end

    C->>A: GET /status
    A->>DB: read the latest run row
    A-->>C: state and progress
```

## Storage & multi-replica safety

Migrations live in `internal/store/migrations/` and run on startup.

| Table | Role |
|---|---|
| `sources` | Registered dataset URIs (`id`, `uri`). |
| `emails` | One row per unique email: `hash` (PK), `sender`, `sent_at`, `subject`, `source_id`, `path`. No bodies stored. |
| `sender_counts` | Materialized view: unique emails per sender, recomputed from `emails` on `FinishRun` and `reset-db` and indexed by `(emails DESC, sender)` for fast `GET /top-senders`. Because it is derived, one refresh repairs it after manual edits to `emails`. |
| `runs` | Ingestion attempts: `state` (`running`, `finished`, `failed`), `lease_until`, `total_files`, `files_processed`, `unique_emails`, `skipped`, `error`. |

Concurrency and run admission are enforced in Postgres (`StartRun`). A run moves through these states:

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> running: POST /start
    running --> finished: all batches committed
    running --> failed: error, shutdown or lease expired
    failed --> running: POST /start retries
    finished --> idle: reset-db
    failed --> idle: reset-db
```

Rules:
- **Ingest once**: `POST /start` is accepted only when no run exists (`idle`) or the latest run `failed`. Once a run reaches `finished`, further `POST /start` requests are refused with `409 Conflict` until `reset-db` clears the imported data.
- A unique partial index (`runs_one_running`) allows at most one `running` row across all instances; concurrent `POST /start` calls while a run is active also return `409 Conflict`.
- The active worker renews its lease with a heartbeat every 5 seconds: a small update that pushes `lease_until` 30 seconds into the future.
- If an instance crashes and its lease expires (30 seconds without a heartbeat), the next `POST /start` marks the stale run failed and takes over.
- Every batch checks lease ownership before committing, so a partitioned or slow worker that lost its lease stops writing cleanly.
- `GET /status` reads progress and `unique_emails` from a single `runs` row and never mutates state.

## Lifecycle & graceful shutdown

`main` delegates to `app.Run(ctx, getenv, logOut)` in `internal/app/run.go`, which cleans up resources with `defer` in reverse order of setup.

On `SIGINT` (Ctrl+C) or `SIGTERM` (`docker stop`):
1. The context cancels, interrupting any active ingestion.
2. The HTTP server drains in-flight requests and the ingestion worker records `interrupted by shutdown` within the 20 second shutdown budget.
3. The database pool closes (skipped if the shutdown budget already expired so exit does not block).
4. OpenTelemetry providers flush buffered signals last (up to 5s).

## Code layout

```text
cmd/emailstats       main only
internal/app         run (wiring & shutdown), config, routes, handlers, reset-db CLI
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
| `LOG_LEVEL` | `info` | `slog` level (`debug`, `info`, `warn`, `error`) |

The lease timings (5 s heartbeat, 30 s stale threshold) and the 20 s shutdown budget are fixed in code.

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
