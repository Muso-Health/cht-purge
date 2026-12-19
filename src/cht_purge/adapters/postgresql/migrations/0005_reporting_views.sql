-- Reporting views: one per question a dashboard asks, the public, read-only contract for any
-- dashboard tool. Every view reads counters, running totals or index ranges, never a full scan.

-- The window open when a run was recorded, or else the next one.
ALTER TABLE run ADD COLUMN outlook_window text;
ALTER TABLE run ADD COLUMN outlook_opens_at timestamptz;
ALTER TABLE run ADD COLUMN outlook_closes_at timestamptz;
ALTER TABLE run ADD COLUMN purged bigint NOT NULL DEFAULT 0;

-- Running totals over the executed batches of a target, in batch order. The target row keeps
-- the latest totals, so recording a batch costs the same at any size.
ALTER TABLE batch ADD COLUMN purged_total bigint;
ALTER TABLE batch ADD COLUMN consumed_total bigint;
ALTER TABLE target ADD COLUMN purged_total bigint NOT NULL DEFAULT 0;
ALTER TABLE target ADD COLUMN consumed_total bigint NOT NULL DEFAULT 0;

UPDATE batch b SET purged_total = t.purged_total, consumed_total = t.consumed_total
FROM (
    SELECT list, target, run_id, batch_number,
           sum(purged) OVER w AS purged_total, sum(consumed) OVER w AS consumed_total
    FROM batch WHERE mode = 'execute'
    WINDOW w AS (PARTITION BY list, target ORDER BY batch_number)
) t
WHERE (b.list, b.target, b.run_id, b.batch_number) = (t.list, t.target, t.run_id, t.batch_number);

UPDATE target t SET purged_total = s.purged, consumed_total = s.consumed
FROM (
    SELECT list, target, sum(purged) AS purged, sum(consumed) AS consumed FROM batch
    WHERE mode = 'execute' GROUP BY 1, 2
) s
WHERE (t.list, t.name) = (s.list, s.target);

UPDATE run r SET purged = s.purged
FROM (SELECT list, target, run_id, sum(purged) AS purged FROM batch GROUP BY 1, 2, 3) s
WHERE (r.list, r.target, r.run_id) = (s.list, s.target, s.run_id);

CREATE FUNCTION batch_running_totals() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.mode = 'execute' THEN
        UPDATE target SET purged_total = purged_total + NEW.purged,
                          consumed_total = consumed_total + NEW.consumed
        WHERE list = NEW.list AND name = NEW.target
        RETURNING purged_total, consumed_total INTO NEW.purged_total, NEW.consumed_total;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER batch_running_totals BEFORE INSERT ON batch
    FOR EACH ROW EXECUTE FUNCTION batch_running_totals();

CREATE FUNCTION run_purged() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE run SET purged = purged + NEW.purged
    WHERE list = NEW.list AND target = NEW.target AND run_id = NEW.run_id;
    RETURN NULL;
END $$;

CREATE TRIGGER run_purged AFTER INSERT ON batch FOR EACH ROW EXECUTE FUNCTION run_purged();

CREATE INDEX batch_time_idx ON batch (list, target, finished_at);
CREATE INDEX batch_executed_time_idx ON batch (list, target, finished_at) WHERE mode = 'execute';
CREATE INDEX health_snapshot_time_idx ON health_snapshot (list, target, taken_at);
CREATE INDEX run_finished_idx ON run (list, target, finished_at);

-- Targets, for choosing one.
CREATE VIEW report_targets AS
    SELECT list, name AS target, database, requires, registered_at, purged_total FROM target;

-- Where are we, per partition.
CREATE VIEW report_progress AS
    SELECT list, target, partition, total, purged, absent, skipped, pending,
           total - pending AS done,
           round(100.0 * (total - pending) / nullif(total, 0), 2) AS percent_done
    FROM progress;

-- Where are we, per target.
CREATE VIEW report_target_progress AS
    SELECT list, target,
           sum(total)::bigint AS total, sum(purged)::bigint AS purged,
           sum(absent)::bigint AS absent, sum(skipped)::bigint AS skipped,
           sum(pending)::bigint AS pending, sum(total - pending)::bigint AS done,
           round(100.0 * sum(total - pending) / nullif(sum(total), 0), 2) AS percent_done
    FROM progress GROUP BY list, target;

-- Documents purged over time: one point per executed batch, with running totals.
CREATE VIEW report_purge_timeline AS
    SELECT finished_at AS time, list, target, run_id, batch_number, partition,
           purged, purged_total, consumed, consumed_total
    FROM batch WHERE mode = 'execute';

-- When does it finish: rates from the running totals, completion from what is pending.
-- Candidates per hour averages the last 7 days of calendar time, closed windows included.
CREATE VIEW report_forecast AS
    SELECT t.list, t.name AS target, p.total, p.pending, p.percent_done,
           last.finished_at AS last_batch_at,
           coalesce(last.purged_total, 0) AS purged_total,
           coalesce(last.purged_total - coalesce(day.purged_total, 0), 0) AS purged_last_24h,
           rate.documents_per_hour, rate.candidates_per_hour,
           CASE
               WHEN p.pending = 0 THEN last.finished_at
               WHEN rate.candidates_per_hour > 0
                   THEN now() + make_interval(secs => p.pending / rate.candidates_per_hour * 3600)
           END AS estimated_completion
    FROM target t
    JOIN report_target_progress p ON p.list = t.list AND p.target = t.name
    LEFT JOIN LATERAL (
        SELECT finished_at, purged_total, consumed_total FROM batch
        WHERE list = t.list AND target = t.name AND mode = 'execute'
        ORDER BY batch_number DESC LIMIT 1
    ) last ON true
    LEFT JOIN LATERAL (
        SELECT started_at FROM batch
        WHERE list = t.list AND target = t.name AND mode = 'execute'
        ORDER BY batch_number LIMIT 1
    ) first ON true
    LEFT JOIN LATERAL (
        SELECT purged_total FROM batch
        WHERE list = t.list AND target = t.name AND mode = 'execute'
          AND finished_at <= now() - interval '24 hours'
        ORDER BY finished_at DESC LIMIT 1
    ) day ON true
    LEFT JOIN LATERAL (
        SELECT consumed_total FROM batch
        WHERE list = t.list AND target = t.name AND mode = 'execute'
          AND finished_at <= now() - interval '7 days'
        ORDER BY finished_at DESC LIMIT 1
    ) week ON true
    LEFT JOIN LATERAL (
        SELECT
            (last.purged_total - coalesce(day.purged_total, 0))
                / nullif(least(24.0, extract(epoch FROM now() - first.started_at) / 3600), 0)
                AS documents_per_hour,
            (last.consumed_total - coalesce(week.consumed_total, 0))
                / nullif(least(168.0, extract(epoch FROM now() - first.started_at) / 3600), 0)
                AS candidates_per_hour
    ) rate ON true;

-- Is it getting slower: where the time of each batch goes.
CREATE VIEW report_batch_timing AS
    SELECT b.finished_at AS time, b.list, b.target, b.mode, b.run_id, b.batch_number,
           b.partition, b.window_name, b.purged,
           extract(epoch FROM b.finished_at - b.started_at) AS total_seconds,
           b.fetch_seconds,
           b.purge_latency_ms / 1000.0 AS purge_seconds,
           c.catch_up_seconds,
           greatest(0, extract(epoch FROM b.finished_at - b.started_at)
               - coalesce(b.fetch_seconds, 0) - coalesce(b.purge_latency_ms / 1000.0, 0)
               - coalesce(c.catch_up_seconds, 0)) AS other_seconds
    FROM batch b
    LEFT JOIN LATERAL (
        SELECT max(seconds) AS catch_up_seconds FROM batch_index_catch_up
        WHERE list = b.list AND target = b.target AND run_id = b.run_id
          AND batch_number = b.batch_number
    ) c ON true;

-- Which index is the bottleneck: catch-up time per index and batch. OFFSET 0 keeps the lookup
-- per batch, so a time range reads only its own batches.
CREATE VIEW report_index_catch_up AS
    SELECT b.finished_at AS time, b.list, b.target, b.mode, b.run_id, b.batch_number,
           c.index_label, c.seconds, c.caught_up
    FROM batch b
    CROSS JOIN LATERAL (
        SELECT index_label, seconds, caught_up FROM batch_index_catch_up
        WHERE list = b.list AND target = b.target AND run_id = b.run_id
          AND batch_number = b.batch_number
        OFFSET 0
    ) c;

-- Are users affected: application health after each batch.
CREATE VIEW report_application_health AS
    SELECT taken_at AS time, list, target, run_id, batch_number, median_latency_ms,
           error_rate, sentinel_backlog, nodes_expected, nodes_missing, nodes_unreachable
    FROM health_snapshot;

-- Database document counts after each batch. Database size is not recorded.
CREATE VIEW report_database AS
    SELECT finished_at AS time, list, target, mode, run_id, batch_number,
           doc_count_after AS doc_count,
           (record -> 'database_after' ->> 'doc_del_count')::bigint AS doc_del_count
    FROM batch WHERE doc_count_after IS NOT NULL;

-- Runs: start, end, how they ended and why.
CREATE VIEW report_runs AS
    SELECT list, target, run_id, mode, started_at, finished_at,
           extract(epoch FROM coalesce(finished_at, now()) - started_at) AS duration_seconds,
           coalesce(run_end, 'running') AS run_end, stop_reason, stop_detail, alert,
           batches, purged
    FROM run;

-- What stopped and why: one event per finished run.
CREATE VIEW report_stops AS
    SELECT finished_at AS time, list, target, run_id, mode, run_end, stop_reason, stop_detail,
           alert
    FROM run WHERE finished_at IS NOT NULL;

-- The state of each target now, for alerting: last run, last progress, expected window.
CREATE VIEW report_target_status AS
    SELECT t.list, t.name AS target,
           r.run_id AS last_run_id, r.mode AS last_run_mode,
           r.started_at AS last_run_started_at, r.finished_at AS last_run_finished_at,
           CASE WHEN r.run_id IS NULL THEN NULL
                WHEN r.finished_at IS NULL THEN 'running' ELSE r.run_end END AS last_run_end,
           r.stop_reason AS last_stop_reason, r.stop_detail AS last_stop_detail,
           (r.run_end = 'alarm')::integer AS last_run_alarm,
           b.finished_at AS last_progress_at,
           r.outlook_window AS window_name, r.outlook_opens_at AS window_opens_at,
           r.outlook_closes_at AS window_closes_at,
           s.run_open, s.window_open_now, s.expecting_progress,
           CASE WHEN s.expecting_progress THEN
               extract(epoch FROM now() - greatest(
                   b.finished_at,
                   CASE WHEN s.window_open_now THEN r.outlook_opens_at END,
                   CASE WHEN s.run_open THEN r.started_at END)) / 60
           ELSE 0 END AS minutes_without_progress
    FROM target t
    LEFT JOIN LATERAL (
        SELECT * FROM run WHERE list = t.list AND target = t.name
        ORDER BY started_at DESC, run_id DESC LIMIT 1
    ) r ON true
    LEFT JOIN LATERAL (
        SELECT finished_at FROM batch
        WHERE list = t.list AND target = t.name AND mode = 'execute'
        ORDER BY batch_number DESC LIMIT 1
    ) b ON true
    LEFT JOIN LATERAL (
        SELECT run_open, window_open_now,
               coalesce(r.mode = 'execute' AND (run_open OR window_open_now), false)
                   AS expecting_progress
        FROM (SELECT coalesce(r.run_id IS NOT NULL AND r.finished_at IS NULL, false) AS run_open,
                     coalesce(now() >= r.outlook_opens_at AND now() < r.outlook_closes_at, false)
                         AS window_open_now) flags
    ) s ON true;
