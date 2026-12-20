-- Retries of read-only requests after a transient failure: per batch, and per run (which also
-- counts those made outside any batch, such as during the health check before the first one).
ALTER TABLE batch ADD COLUMN retries integer NOT NULL DEFAULT 0;
ALTER TABLE run ADD COLUMN retries integer NOT NULL DEFAULT 0;
