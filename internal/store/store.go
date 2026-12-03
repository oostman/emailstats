package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
)

var (
	// ErrRunActive means an ingestion is already running.
	ErrRunActive = errors.New("store: an ingestion is already running")
	// ErrAlreadyFinished means the latest ingestion finished.
	ErrAlreadyFinished = errors.New("store: ingestion already finished")
	// ErrArchiveChanged means a retry would mix data from different archives.
	ErrArchiveChanged = errors.New("store: archive changed; reset the database before importing it")
	// ErrRunLost means the run is no longer in the running state, for example its heartbeat expired and it was taken over.
	ErrRunLost = errors.New("store: run is no longer running")
)

// ReasonHeartbeatLost is recorded when a run is expired for missing heartbeats.
const ReasonHeartbeatLost = "heartbeat lost"

// Run states.
const (
	StateRunning  = "running"
	StateFinished = "finished"
	StateFailed   = "failed"
)

// Store runs all SQL for the service.
type Store struct{ db *sql.DB }

// New returns a Store using an already prepared connection pool.
func New(db *sql.DB) *Store { return &Store{db: db} }

// connectTimeout bounds how long Open waits for Postgres to accept connections and to migrate.
const connectTimeout = 30 * time.Second

// Open connects to Postgres and applies the migrations. It retries the connection for a while,
// so the service can start next to a database that is still booting, as in docker compose.
func Open(ctx context.Context, url string) (*Store, error) {
	db, err := sql.Open("pgx", url)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxIdleTime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	for {
		if err = db.PingContext(ctx); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			_ = db.Close()
			return nil, fmt.Errorf("database not reachable: %w", err)
		case <-time.After(500 * time.Millisecond):
		}
	}
	if err := Migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

// Close releases the connection pool.
func (s *Store) Close() error { return s.db.Close() }

// Ping reports whether the database is reachable, for readiness probes.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// Run is one ingestion attempt.
type Run struct {
	ID             int64
	State          string
	StartedAt      time.Time
	FinishedAt     *time.Time
	TotalFiles     *int64
	FilesProcessed int64
	Skipped        int64
	UniqueEmails   int64
	Error          string
}

// EnsureSource registers the dataset URI and returns its id.
func (s *Store) EnsureSource(ctx context.Context, uri string) (int64, error) {
	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO sources (uri) VALUES ($1)
		 ON CONFLICT (uri) DO UPDATE SET uri = EXCLUDED.uri
		 RETURNING id`, uri).Scan(&id)
	return id, err
}

// Start and reset take the same transaction lock before touching the run or data tables.
const runGuard = 727275

func lockRunChanges(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, runGuard); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx,
		`UPDATE runs SET state = 'failed', finished_at = clock_timestamp(), error = $1
		 WHERE state = 'running' AND lease_until <= clock_timestamp()`, ReasonHeartbeatLost)
	return err
}

// StartRun claims the single ingestion slot and carries forward unique emails from a failed attempt.
func (s *Store) StartRun(ctx context.Context, sourceID int64, staleAfter time.Duration) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck
	if err := lockRunChanges(ctx, tx); err != nil {
		return 0, err
	}

	var latest string
	var priorSource, unique int64
	var archiveHash []byte
	switch err := tx.QueryRowContext(ctx,
		`SELECT state, source_id, unique_emails, archive_hash FROM runs ORDER BY id DESC LIMIT 1`).Scan(&latest, &priorSource, &unique, &archiveHash); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return 0, err
	case latest == StateRunning:
		return 0, ErrRunActive
	case latest == StateFinished:
		return 0, ErrAlreadyFinished
	case unique > 0 && priorSource != sourceID:
		return 0, ErrArchiveChanged
	}

	var id int64
	err = tx.QueryRowContext(ctx, `INSERT INTO runs (state, source_id, unique_emails, lease_until, archive_hash)
		 VALUES ('running', $1, $2, clock_timestamp() + make_interval(secs => $3), $4) RETURNING id`,
		sourceID, unique, staleAfter.Seconds(), archiveHash).Scan(&id)
	if err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

// Reset deletes imported data and run history. Source IDs remain valid for running API instances.
func (s *Store) Reset(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if err := lockRunChanges(ctx, tx); err != nil {
		return err
	}
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE state = 'running')`).Scan(&active); err != nil {
		return err
	}
	if active {
		return ErrRunActive
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM runs`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `TRUNCATE emails, sender_counts`); err != nil {
		return err
	}
	return tx.Commit()
}

// Heartbeat renews the lease of an ingestion that still owns its slot.
func (s *Store) Heartbeat(ctx context.Context, runID int64, staleAfter time.Duration) error {
	return requireRunning(s.db.ExecContext(ctx,
		`UPDATE runs SET lease_until = clock_timestamp() + make_interval(secs => $2)
		 WHERE id = $1 AND state = 'running' AND lease_until > clock_timestamp()`, runID, staleAfter.Seconds()))
}

// SetArchive records the pre-pass result. If committed emails exist, require a known,
// matching fingerprint before the retry can write any batches.
func (s *Store) SetArchive(ctx context.Context, runID, total int64, hash [32]byte) error {
	var result string
	err := s.db.QueryRowContext(ctx, `WITH saved AS (
		UPDATE runs SET total_files = $2, archive_hash = $3
		WHERE id = $1 AND state = 'running' AND lease_until > clock_timestamp()
		  AND (unique_emails = 0 OR archive_hash = $3)
		RETURNING 1
	)
	SELECT CASE WHEN EXISTS (SELECT 1 FROM saved) THEN 'saved'
	            WHEN EXISTS (SELECT 1 FROM runs WHERE id = $1 AND state = 'running' AND lease_until > clock_timestamp())
	            THEN 'changed' ELSE 'lost' END`, runID, total, hash[:]).Scan(&result)
	if err != nil {
		return err
	}
	switch result {
	case "saved":
		return nil
	case "changed":
		return ErrArchiveChanged
	default:
		return ErrRunLost
	}
}

// FinishRun marks the run finished.
func (s *Store) FinishRun(ctx context.Context, runID int64) error {
	return requireRunning(s.db.ExecContext(ctx,
		`UPDATE runs SET state = 'finished', finished_at = now() WHERE id = $1 AND state = 'running' AND lease_until > clock_timestamp()`, runID))
}

// FailRun marks the run failed with a reason. It does nothing if the run already ended.
func (s *Store) FailRun(ctx context.Context, runID int64, reason string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE runs SET state = 'failed', finished_at = now(), error = $2 WHERE id = $1 AND state = 'running'`, runID, reason)
	return err
}

func requireRunning(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return ErrRunLost
	}
	return nil
}

// LatestRun returns the most recent run, or nil if there is none.
func (s *Store) LatestRun(ctx context.Context) (*Run, error) {
	var (
		r   Run
		msg sql.NullString
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT id, CASE WHEN expired THEN 'failed' ELSE state END, started_at,
		        CASE WHEN expired THEN lease_until ELSE finished_at END,
		        total_files, files_processed, skipped, unique_emails,
		        CASE WHEN expired THEN $1 ELSE error END
		 FROM (SELECT *, state = 'running' AND lease_until <= statement_timestamp() AS expired
		       FROM runs ORDER BY id DESC LIMIT 1) AS latest`, ReasonHeartbeatLost).
		Scan(&r.ID, &r.State, &r.StartedAt, &r.FinishedAt, &r.TotalFiles, &r.FilesProcessed, &r.Skipped, &r.UniqueEmails, &msg)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r.Error = msg.String
	return &r, nil
}

// UniqueEmails returns how many unique emails are stored.
func (s *Store) UniqueEmails(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM emails`).Scan(&n)
	return n, err
}

// SenderCount is the number of unique emails sent by one address.
type SenderCount struct {
	Sender string `json:"sender"`
	Emails int64  `json:"emails"`
}

// TopSenders returns the n senders with the most unique emails, ties broken by address.
func (s *Store) TopSenders(ctx context.Context, n int) ([]SenderCount, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT sender, emails FROM sender_counts ORDER BY emails DESC, sender LIMIT $1`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck
	out := []SenderCount{}
	for rows.Next() {
		var c SenderCount
		if err := rows.Scan(&c.Sender, &c.Emails); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Item is a parsed email ready to store.
type Item struct {
	Hash    [32]byte
	Sender  string // empty when unknown
	SentAt  time.Time
	Subject string
	Path    string
}

// insertBatchSQL inserts in hash order and counts in sender order. Concurrent batches then always take
// row locks in the same order, so overlapping batches wait for each other instead of deadlocking.
const insertBatchSQL = `
WITH input AS (
    SELECT * FROM unnest($1::bytea[], $2::text[], $3::timestamptz[], $4::text[], $5::text[])
        AS t(hash, sender, sent_at, subject, path)
), ins AS (
    INSERT INTO emails (hash, sender, sent_at, subject, source_id, path)
    SELECT hash, NULLIF(sender, ''), sent_at, subject, $6, path FROM input ORDER BY hash
    ON CONFLICT (hash) DO NOTHING
    RETURNING sender
), agg AS (
    SELECT sender, count(*) AS n FROM ins WHERE sender IS NOT NULL GROUP BY sender ORDER BY sender
), upsert AS (
    INSERT INTO sender_counts (sender, emails)
    SELECT sender, n FROM agg
    ON CONFLICT (sender) DO UPDATE SET emails = sender_counts.emails + EXCLUDED.emails
    RETURNING 1
)
SELECT count(*) FROM ins`

// InsertBatch stores the items that are new, counts them per sender and advances the run's progress,
// all in one transaction. Emails already stored (same hash) are skipped, so retries never double count.
// files is the number of archive files the batch covers and skipped how many of them were unusable.
// It returns the number of newly stored emails, or ErrRunLost, in which case nothing is written.
func (s *Store) InsertBatch(ctx context.Context, runID, sourceID int64, items []Item, files, skipped int) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck

	// Lock the run before writing emails, in the same order as Reset. A worker
	// whose lease was lost cannot write into a reset or replacement run.
	var owner int64
	err = tx.QueryRowContext(ctx, `SELECT source_id FROM runs
		WHERE id = $1 AND state = 'running' AND lease_until > clock_timestamp() FOR UPDATE`, runID).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && owner != sourceID) {
		return 0, ErrRunLost
	}
	if err != nil {
		return 0, err
	}

	var inserted int64
	if len(items) > 0 {
		hashes := make([][]byte, len(items))
		senders := make([]string, len(items))
		sentAt := make([]*time.Time, len(items))
		subjects := make([]string, len(items))
		paths := make([]string, len(items))
		for i := range items {
			hashes[i] = items[i].Hash[:]
			senders[i] = items[i].Sender
			if !items[i].SentAt.IsZero() {
				sentAt[i] = &items[i].SentAt
			}
			subjects[i] = items[i].Subject
			paths[i] = items[i].Path
		}
		if err := tx.QueryRowContext(ctx, insertBatchSQL, hashes, senders, sentAt, subjects, paths, sourceID).Scan(&inserted); err != nil {
			return 0, fmt.Errorf("insert batch: %w", err)
		}
	}

	if err := requireRunning(tx.ExecContext(ctx,
		`UPDATE runs SET files_processed = files_processed + $2, skipped = skipped + $3, unique_emails = unique_emails + $4
		 WHERE id = $1 AND state = 'running'`, runID, files, skipped, inserted)); err != nil {
		return 0, err
	}
	return inserted, tx.Commit()
}
