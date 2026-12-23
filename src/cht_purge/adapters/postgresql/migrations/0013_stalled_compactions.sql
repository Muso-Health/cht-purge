-- For a compaction a run ignored because it had stalled (listed, but without progress for
-- the configured duration): the longest time without progress it was seen with.
ALTER TABLE run_compaction ADD COLUMN stalled_seconds double precision;

CREATE OR REPLACE VIEW report_compactions AS
    SELECT list, target, run_id, kind, shard,
           regexp_replace(shard, '^.*/([^/.]+)(\.[0-9]+)?$', '\1') AS database,
           nullif(design_document, '') AS design_document,
           first_seen, last_seen,
           extract(epoch FROM last_seen - first_seen)::double precision AS seconds_seen,
           phase, progress, changes_done, total_changes, stalled_seconds
    FROM run_compaction;
