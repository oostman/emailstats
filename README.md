# emailstats

A cloud-native service that ingests a `.tar.gz` archive of RFC 822 emails and reports ingestion progress and top senders over HTTP. Duplicate copies of the same email are counted once.

Built and tested against the [Enron Email 2015 dataset](https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz), where a full ingestion takes about **25 seconds** and finds **254,459 unique emails** across 517,401 files.

## Quick start

You need Docker and an email archive. Download the Enron dataset (not included, ~423 MB) and start the stack:

```sh
mkdir -p data && curl -o data/enron_mail_20150507.tar.gz https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz
make up
```

Trigger an ingestion and query the results:

```sh
curl -X POST localhost:8080/start
curl localhost:8080/status
curl localhost:8080/top-senders
```

```jsonc
// GET /status while running
{"run_id":1,"state":"running","finished":false,"files_processed":260000,"total_files":517401,"unique_emails":135588,"skipped":0}
// GET /status when done
{"run_id":1,"state":"finished","finished":true,"files_processed":517401,"total_files":517401,"unique_emails":254459,"skipped":0}
// GET /top-senders
[{"sender":"jeff.dasovich@enron.com","emails":5529},{"sender":"kay.mann@enron.com","emails":4887}, ...]
```

`total_files` is `null` for the first few seconds while the archive is being counted.

`make up` runs the app, PostgreSQL, and a local OpenTelemetry + Grafana stack. Open Grafana at <http://localhost:3000> to see the preloaded `emailstats` dashboard. Stop everything with `docker compose down`.

Override `DATASET_PATH` if the archive lives elsewhere (it must be readable by the non-root container user). Ports are bound to `127.0.0.1` and can be overridden with `HTTP_PORT`, `POSTGRES_PORT`, `GRAFANA_PORT`, and `POSTGRES_PASSWORD`.

## Endpoints

| Endpoint | Description |
|---|---|
| `POST /start` | Start ingestion. Returns `202` on acceptance; `409` if already running or finished. |
| `GET /status` | Current state (`idle`, `running`, `finished`, `failed`), progress (`files_processed` / `total_files`), `unique_emails`, and `skipped`. |
| `GET /top-senders` | Top 10 senders by unique sent emails, as of the last finished ingestion. |
| `GET /healthz`, `GET /readyz` | Liveness and readiness (database reachable). |

## Reset & retry

Clear imported data (emails, sender counts, and run history) before re-running or switching archives:

```sh
make reset-db
curl -X POST http://localhost:8080/start
```

`make reset-db` refuses to run while an ingestion is active. If the app container is stopped, set `DATABASE_URL` and run `go run ./cmd/emailstats reset-db`. To retry a failed run against the **same** archive without clearing partial results, call `POST /start` again.

## Develop & test

```sh
docker compose up -d --wait postgres
TEST_DATABASE_URL='postgres://postgres:emailstats@localhost:5432/emailstats?sslmode=disable' go test -race ./...
golangci-lint run ./...
EMAIL_DATASET_PATH="$PWD/data/enron_mail_20150507.tar.gz" go test ./internal/email -run Dataset
```

Database tests run in an isolated schema and are skipped when `TEST_DATABASE_URL` is unset. The full Enron parser check is opt-in.

## Documentation

| Document | Covers |
|---|---|
| [docs/architecture.md](docs/architecture.md) | System diagram, streaming pipeline, Postgres schema & leases, shutdown lifecycle, config, benchmarks |
| [docs/decisions.md](docs/decisions.md) | From assignment to design: deduplication rules, key choices, trade-offs, and scaling path |
| [docs/observability.md](docs/observability.md) | OpenTelemetry metrics, traces, log correlation, and local Grafana setup |
| [docs/dataset.md](docs/dataset.md) | Enron dataset structure and measurements behind the deduplication rules |
