-- Where the time goes. A batch: its duration (pause excluded) split into fetch, purge, index
-- catch-up (before and after the purge), health checks, state recording and the rest. A run:
-- its wall-clock duration split the same way plus pauses and waits for a window; the parts add
-- up to the whole. Older rows have NULL here.
ALTER TABLE batch ADD COLUMN duration_seconds double precision;
ALTER TABLE batch ADD COLUMN purge_seconds double precision;
ALTER TABLE batch ADD COLUMN catch_up_seconds double precision;
ALTER TABLE batch ADD COLUMN health_seconds double precision;
ALTER TABLE batch ADD COLUMN state_seconds double precision;
ALTER TABLE batch ADD COLUMN other_seconds double precision;

ALTER TABLE run ADD COLUMN wall_seconds double precision;
ALTER TABLE run ADD COLUMN fetch_seconds double precision;
ALTER TABLE run ADD COLUMN purge_seconds double precision;
ALTER TABLE run ADD COLUMN catch_up_seconds double precision;
ALTER TABLE run ADD COLUMN pause_seconds double precision;
ALTER TABLE run ADD COLUMN state_seconds double precision;
ALTER TABLE run ADD COLUMN health_seconds double precision;
ALTER TABLE run ADD COLUMN waiting_seconds double precision;
ALTER TABLE run ADD COLUMN other_seconds double precision;

CREATE OR REPLACE VIEW report_runs AS
    SELECT list, target, run_id, mode, started_at, finished_at,
           extract(epoch FROM coalesce(finished_at, now()) - started_at) AS duration_seconds,
           coalesce(run_end, 'running') AS run_end, stop_reason, stop_detail, alert,
           batches, purged,
           retries, wall_seconds, fetch_seconds, purge_seconds, catch_up_seconds, pause_seconds,
           state_seconds, health_seconds, waiting_seconds, other_seconds,
           purged * 3600 / nullif(wall_seconds, 0) AS documents_per_hour,
           batches * 3600 / nullif(wall_seconds, 0) AS batches_per_hour
    FROM run;

CREATE OR REPLACE VIEW report_batch_timing AS
    SELECT b.finished_at AS time, b.list, b.target, b.mode, b.run_id, b.batch_number,
           b.partition, b.window_name, b.purged,
           coalesce(b.duration_seconds::numeric,
                    extract(epoch FROM b.finished_at - b.started_at)) AS total_seconds,
           b.fetch_seconds,
           coalesce(b.purge_seconds, b.purge_latency_ms / 1000.0) AS purge_seconds,
           coalesce(b.catch_up_seconds, c.catch_up_seconds) AS catch_up_seconds,
           coalesce(b.other_seconds::numeric,
               greatest(0, extract(epoch FROM b.finished_at - b.started_at)
                   - coalesce(b.fetch_seconds, 0) - coalesce(b.purge_latency_ms / 1000.0, 0)
                   - coalesce(c.catch_up_seconds, 0))) AS other_seconds,
           coalesce(b.health_seconds, 0) AS health_seconds,
           coalesce(b.state_seconds, 0) AS state_seconds,
           b.retries
    FROM batch b
    LEFT JOIN LATERAL (
        SELECT max(seconds) AS catch_up_seconds FROM batch_index_catch_up
        WHERE list = b.list AND target = b.target AND run_id = b.run_id
          AND batch_number = b.batch_number AND b.catch_up_seconds IS NULL
    ) c ON true;
