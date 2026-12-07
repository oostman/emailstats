-- Unique emails per sender, derived from emails and refreshed when a run finishes and on reset-db.
CREATE MATERIALIZED VIEW sender_counts AS
    SELECT sender, count(*) AS emails
    FROM emails
    WHERE sender IS NOT NULL
    GROUP BY sender;

-- Required for REFRESH ... CONCURRENTLY, which refreshes without blocking readers.
CREATE UNIQUE INDEX sender_counts_sender ON sender_counts (sender);
CREATE INDEX sender_counts_top ON sender_counts (emails DESC, sender);
