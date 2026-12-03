ALTER TABLE runs
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN unique_emails bigint NOT NULL DEFAULT 0,
    ADD COLUMN archive_hash bytea;

UPDATE runs SET lease_until = heartbeat_at + interval '30 seconds';
ALTER TABLE runs ALTER COLUMN lease_until SET NOT NULL;
ALTER TABLE runs DROP COLUMN heartbeat_at;

-- Historical runs did not record their unique counts. Only the latest run
-- represents the current contents of the email table.
UPDATE runs SET unique_emails = (SELECT count(*) FROM emails)
WHERE id = (SELECT max(id) FROM runs);
