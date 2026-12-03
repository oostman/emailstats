# emailstats

A cloud-native service that ingests a collection of emails and reports statistics about them over HTTP: how far the
ingestion has got, and who sends the most mail. Duplicate copies of the same email are counted once.

It was built and tested against the [Enron Email 2015 dataset](https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz),
the reference dataset used in the examples and numbers below.

## Input format

The service reads a **`.tar.gz` archive with one raw RFC 822 email per file**, in any folder layout. The archive is streamed,
never extracted. Member paths must be archive-relative and each file must be at most 32 MiB. Keep the archive unchanged
throughout ingestion. The current reader needs a seekable input for its two passes.

| Endpoint | Description |
|---|---|
| `POST /start` | Start the ingestion. `202` on acceptance; `409` if an ingestion is running or already finished. |
| `GET /status` | Whether ingestion finished and how many files were processed out of the total, plus the unique email count. |
| `GET /top-senders` | The 10 senders with the most unique sent emails. |
| `GET /healthz`, `GET /readyz` | Liveness, and readiness (database reachable). |

On the full Enron dataset the ingestion takes about **25 seconds** and finds **254,459 unique emails** in 517,401 files.

## Run it

You need Docker and an email archive. For the Enron dataset (not included, about 423 MB):

```sh
mkdir -p data && curl -o data/enron_mail_20150507.tar.gz https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz
make up
```

```sh
curl -X POST localhost:8080/start
curl localhost:8080/status
curl localhost:8080/top-senders
```

Set `DATASET_PATH` if the archive lives elsewhere. It must exist and be readable by the non-root container user. Both ports
are bound to localhost. You can override `POSTGRES_PORT`, `HTTP_PORT`, and `POSTGRES_PASSWORD`. Changing the password setting
does not change the password in an already-initialized PostgreSQL volume.

`make up` starts the app, PostgreSQL, and the OpenTelemetry stack. Open Grafana at <http://localhost:3000>; its home page
is the emailstats dashboard (ingestion totals and throughput, batch latency, HTTP traffic, recent run traces, and service
logs). Log records written during a run carry its trace ID, so you can jump between a log line and its trace. The image's
sample dashboards and its unused Pyroscope data source are replaced by the files in `grafana/`. Stop the stack with
`docker compose down`.

```jsonc
// GET /status while running
{"run_id":1,"state":"running","finished":false,"files_processed":260000,"total_files":517401,"unique_emails":135588,"skipped":0}
// GET /status when done
{"run_id":1,"state":"finished","finished":true,"files_processed":517401,"total_files":517401,"unique_emails":254459,"skipped":0}
// GET /top-senders
[{"sender":"jeff.dasovich@enron.com","emails":5529},{"sender":"kay.mann@enron.com","emails":4887}, ...]
```

States are `idle`, `running`, `finished` and `failed`. `total_files` is `null` for the first few seconds, while the archive is being counted.

### Reset the imported data

```sh
make reset-db
curl -X POST http://localhost:8080/start
```

`make reset-db` runs in the app container and uses its database connection. It clears emails, sender counts, and run
history. It preserves the archive, schema, and registered source locations, and refuses to reset while an active run holds
the ingestion slot. If the app container is stopped, set `DATABASE_URL` and run `go run ./cmd/emailstats reset-db` against
the reachable database instead.
`POST /start?force=true` is no longer supported.

To retry a failed run without clearing partial results, call `POST /start` with the same archive. If there are already
committed emails, the service checks the compressed archive's SHA-256 before writing another batch. Reset before switching
archives, or if retrying a partial import written by an older version that did not record its archive fingerprint.

## What is "a message"?

Archives of real mailboxes can contain copies of the same email in different folders and mailboxes. In the Enron export,
`Message-ID` differs between copies. Under this service's dedupe rule, the 517,401 files represent **254,459 unique emails**.
Top senders are counted over unique emails, otherwise
the ranking mostly measures how much someone filed. Without deduplication `kay.mann` comes first with 16,735 files; with it,
`jeff.dasovich` does with 5,529 emails.

An email is identified by a hash of **sender + `Date` + `Subject` + cleaned body**. Cleaning normalizes line endings,
decodes quoted-printable, strips line-end whitespace, and trims whitespace at both ends of the body. The rule is validated
on Enron: it ignores recipients and export-specific headers, so otherwise identical sends to different recipients can
merge. Equivalent timestamps with differently formatted `Date` headers can remain distinct. Different cleaned bodies
remain distinct, as with recurring meeting invites.

`files_processed` is the number of archive files in committed batches, which answers "total messages processed" and gives progress against
`total_files`. `unique_emails` counts all currently stored emails, including those retained from a failed attempt. See [docs/dataset.md](docs/dataset.md) for the analysis of the
Enron dataset behind these rules, with the numbers for each alternative.

For the Enron dataset, top senders mean senders **as seen from its 150 mailboxes**. It is a sample, not a full mail log.

## Design

```
POST /start ─▶ API ─▶ Postgres ◀─ heartbeat ── ingestion goroutine
GET  /status        runs, emails, sender_counts          │
GET  /top-senders                                        ▼
                                  archive reader ─▶ parse workers ─▶ batch writer
                                  (tar.gz stream)   (clean + hash)   (1 transaction / 1000 files)
```

- **Postgres is the source of truth.** Deduplication is a primary key on the email hash: `INSERT ... ON CONFLICT DO NOTHING`
  and only rows that were really inserted are counted per sender, in the same transaction. A retried batch can therefore
  never double count, and a crashed run can simply be started again.
- **No email bodies are stored.** `emails` keeps the hash, sender, date, subject and the path of one copy inside the archive,
  about 75 MB for the whole dataset. The tarball is the raw data, and a full pass over it costs only seconds.
- **Streaming pipeline with bounded channels.** The archive is read as a stream, never extracted. A slow database slows the
  reader down. The reference run used about 20 to 40 MB; memory also depends on message size and worker count.
- **Safe with several replicas.** A unique partial index allows one `running` run across all of them. The running process
  heartbeats into the database, and a run whose heartbeat is stale is taken over by the next `POST /start`. A worker that lost
  its lease stops writing, because every batch checks ownership before writing. Run progress and the unique count are
  committed together; `/status` reads them from one row and does not change run state. Stop older app instances before
  upgrading to the database migration that introduces persisted leases.
- **Plain `run()` instead of a framework.** `main` only calls `run(ctx, getenv, logOut)`, which sets everything up and cleans
  up with `defer` in reverse order (the structure follows Mat Ryer's
  [How I write HTTP services in Go](https://grafana.com/blog/how-i-write-http-services-in-go-after-13-years/)). On `SIGTERM`
  the API drains, a running ingestion is recorded as `interrupted by shutdown`, the database closes, and telemetry is flushed
  last. Because `run` takes its environment as arguments, the tests start the whole program and call it over HTTP.
- **Standard library first.** Only the Postgres driver (pgx) and OpenTelemetry are dependencies.

### Code layout

```
cmd/emailstats       main, run (wiring and shutdown), config, routes, handlers
internal/email       parse one email, clean it and hash it
internal/ingest      archive reader, pipeline, ingestion service and its metrics
internal/store       all SQL and the migrations
internal/telemetry   OTLP setup
```

### Observability

OpenTelemetry over OTLP, configured with the standard `OTEL_*` variables and **off unless
`OTEL_EXPORTER_OTLP_ENDPOINT` is set**. Metrics: `emailstats.files.processed`, `emailstats.files.skipped`, `emailstats.emails.inserted`,
`emailstats.emails.duplicate`, `emailstats.ingest.running`, `emailstats.batch.duration`, `emailstats.ingest.duration`, plus HTTP request
metrics. Traces: one `ingest.run` trace with a span per batch, and one per HTTP request. The health probes are
left out of the HTTP metrics and traces. Logs are JSON on stdout and, when export is enabled, also sent over OTLP; records
logged during a run or a failed request include the trace ID.
Pointing the endpoint at any other OTLP backend needs no code change.

### Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | required | Postgres connection URL |
| `EMAIL_DATASET_PATH` | required | Path of the `.tar.gz` |
| `HTTP_ADDR` | `:8080` | |
| `INGEST_WORKERS` | number of CPUs | Parser goroutines |
| `INGEST_BATCH_SIZE` | `1000` | Files per database transaction |
| `HEARTBEAT_INTERVAL` / `STALE_AFTER` | `5s` / `30s` | When a run counts as dead |
| `SHUTDOWN_TIMEOUT` | `20s` | Shared budget for HTTP drain and ingestion cleanup; telemetry can take up to 5s more |
| `LOG_LEVEL` | `info` | |

## Benchmark

Apple M3 Max, Postgres 17 in Docker, the full archive:

| | |
|---|---|
| Counting the files up front (part of the total below) | about 6 s |
| Whole ingestion, local binary | 23 s |
| Whole ingestion, docker compose | 25 to 29 s |
| Files / unique emails | 517,401 / 254,459 |
| Duplicates skipped | 262,942 |
| Batches written | 518 |
| Memory | 21 to 38 MB |
| Database size | 75 MB |

The top 10 matches an independent Python implementation of the same rules.

## Develop

```sh
docker compose up -d --wait postgres
TEST_DATABASE_URL='postgres://postgres:emailstats@localhost:5432/emailstats?sslmode=disable' go test -race ./...
golangci-lint run ./...
EMAIL_DATASET_PATH="$PWD/data/enron_mail_20150507.tar.gz" go test ./internal/email -run Dataset
```

Database tests run in an isolated schema and are skipped when `go test` runs without `TEST_DATABASE_URL`. Adjust the URL
if you override the Compose database port or password. CI uses small fixtures; the full Enron parser
check is opt-in. End-to-end tests in `cmd/emailstats` call `run()` against a generated archive and real Postgres.

## Trade-offs and next steps

- **No fuzzy dedupe.** A quoted reply or a mailing-list footer changes the cleaned body. About 270 `Date` headers do not
  parse, which affects the stored send time; the header value is still included in the hash.
- **A run reads the whole archive again after a failure.** It is cheap here (seconds) and the database skips what it already
  has. For very large inputs I would checkpoint progress per archive member.
- **One gzip stream cannot be split**, so a single archive is read by one reader and parsed in parallel. More data would arrive
  as many objects, each its own task. The `Source` interface is where object storage (S3) would plug in, and a task queue
  (`FOR UPDATE SKIP LOCKED`) would let several workers share the load. The API stays stateless either way.
- **One dataset at a time.** Use the reset command to replace the imported data. Serving several datasets side by side
  would need a dataset ID on the tables and in the routes.
- **No authentication**: the service is meant to run behind a gateway, and compose binds it to localhost.
