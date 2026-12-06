# Design Decisions

How `emailstats` evolved from the assignment requirements into its current design, along with the trade-offs we accepted.

## 1. Interpreting the assignment

The core requirement is straightforward: build a cloud-native HTTP service that ingests an email dataset, reports ingestion progress, and returns the top senders.

The main ambiguity is **"what is a message?"** Real mailbox exports contain many copies of the same email across folders (`all_documents`, `sent_items`, `deleted_items`) and across recipients' mailboxes. In the Enron archive, `Message-ID` is rewritten per file, so it cannot be used to detect duplicates.

Counting raw files would mostly measure how aggressively someone filed mail rather than how much they sent:
- **Without deduplication**: `kay.mann` ranks first with 16,735 files.
- **With deduplication**: `jeff.dasovich` ranks first with 5,529 unique emails (254,459 unique emails across 517,401 files).

To resolve this, we measured the dataset first and defined email identity as a hash of **normalized sender + `Date` + `Subject` + cleaned body** (see [dataset.md](dataset.md) for the cleaning rules and the numbers behind them).

This also clarified the status fields:
- `files_processed` / `total_files` tracks archive progress ("how far along is the run?").
- `unique_emails` reports deduplicated emails currently stored (including partial progress retained from a failed run).
- Top senders reflect senders **as seen from the 150 custodian mailboxes**—a sample, not a full corporate mail log.

## 2. Key design decisions

### External SQL database (Postgres) as the single source of truth
- **Decision**: Keep app instances stateless and store all state in Postgres—emails, deduplication (`emails.hash` primary key), the derived `sender_counts` view, and run coordination.
- **Why**: Because the assignment calls for a **cloud-native** service, keeping state in memory or on local disk (e.g. SQLite) would prevent scaling out to multiple replicas and lose state on container restarts. An external SQL database keeps every replica stateless and ready to scale horizontally, while putting `INSERT ... ON CONFLICT DO NOTHING` and the run's progress counters in one transaction guarantees idempotency on retries without a separate coordinator.

### Top senders as a materialized view
- **Decision**: `sender_counts` is a Postgres materialized view over `emails`, refreshed when a run finishes and on `reset-db`, instead of a table the application increments.
- **Why**: A hand-maintained aggregate drifts as soon as anything changes `emails` outside the ingest path. A derived view can always be recomputed, and the refresh takes about 80 ms for 254k emails. The trade-off is that `GET /top-senders` shows the last finished run, not live counts during an ingestion.

### Do not store email bodies
- **Decision**: Store only metadata (`hash`, `sender`, `sent_at`, `subject`, `source_id`, `path`) in `emails`.
- **Why**: No endpoint returns bodies, so storing them only makes the database bigger. The `.tar.gz` archive remains the raw source of truth, and a full re-read takes seconds.

### Stream the `.tar.gz`, never extract
- **Decision**: Read entries directly from the gzip/tar stream into bounded Go channels.
- **Why**: Extracting 517k tiny files to disk is slow, wastes container storage, and complicates cleanup. Bounded channels give backpressure from Postgres and keep memory low and predictable.

### Run coordination with database leases
- **Decision**: Coordinate active runs with a unique partial index, a heartbeat-renewed lease, and a lease check in every batch transaction (details in [architecture.md](architecture.md#storage--multi-replica-safety)).
- **Why**: Coordination lives in the same database, so multiple replicas and crash recovery need no Redis, etcd, or other extra infrastructure.

### Plain `run()` and standard library first
- **Decision**: Follow Mat Ryer's `run(ctx, getenv, logOut)` pattern with `net/http` and `log/slog`. Only `pgx` and OpenTelemetry are external dependencies.
- **Why**: Keeps the codebase small, readable, and easy to reason about. Passing environment and I/O into `run()` lets tests boot the entire application and verify real HTTP + Postgres behavior without mocking frameworks.

### Ingest once, then refuse (`409`) until explicit `reset-db`
- **Decision**: A finished dataset is final. `POST /start` returns `409` until an explicit `reset-db` (a CLI command, not a `POST /start?force=true` flag).
- **Why**: Accidental or retried `POST /start` calls cannot trigger redundant re-reads or silently mix two archives, and destructive resets stay off the unauthenticated HTTP API.

## 3. Trade-offs & next steps

- **No fuzzy deduplication**: Quoted replies or mailing-list footers change the cleaned body and stay distinct. Identical sends to different recipients can merge because recipients are excluded from the hash, and ~270 unparseable `Date` headers leave `sent_at` null (though the raw header is still hashed).
- **Full archive re-read on retry**: Re-reading after a failure is cheap at this size and Postgres skips existing hashes. For much larger datasets, we would checkpoint progress per archive member.
- **Single gzip stream bottleneck**: One `.tar.gz` cannot be split across readers, so a single reader feeds parallel parsers. At larger scale, inputs would arrive as separate objects (e.g., S3, behind a small source abstraction) distributed across workers with a `FOR UPDATE SKIP LOCKED` queue while keeping the API stateless.
- **One dataset at a time**: Serving multiple datasets concurrently would require a `dataset_id` column on the tables and scoping the routes.
- **No built-in authentication**: The service assumes it runs behind an API gateway; `docker-compose.yml` binds ports to `127.0.0.1` only.
