-- The per-sender counts are derived from emails, so Postgres recomputes them instead of the application
-- keeping a running total that a manual delete could leave wrong.
DROP TABLE sender_counts;

CREATE MATERIALIZED VIEW sender_counts AS
    SELECT sender, count(*) AS emails
    FROM emails
    WHERE sender IS NOT NULL
    GROUP BY sender;

-- Required for REFRESH ... CONCURRENTLY, which refreshes without blocking readers.
CREATE UNIQUE INDEX sender_counts_sender ON sender_counts (sender);
CREATE INDEX sender_counts_top ON sender_counts (emails DESC, sender);
