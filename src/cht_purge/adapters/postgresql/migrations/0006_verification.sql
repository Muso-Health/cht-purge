-- Verification passes: purged candidates checked again for documents that came back.
-- Only reappeared documents get a row; a candidate behind a pass cursor and in its scope with
-- no finding was found absent. Counts are kept with every write, so no question scans outcomes.

CREATE TABLE verification_pass (
    list               text NOT NULL,
    target             text NOT NULL,
    pass_id            text NOT NULL,
    scope_key          text NOT NULL,
    partitions         text[] NOT NULL DEFAULT '{}',
    purged_after       timestamptz,
    purged_before      timestamptz,
    sample_percent     double precision,
    sample_size        integer,
    sampling_fraction  double precision,
    sampling_seed      bigint,
    sampling_limit     integer,
    started_at         timestamptz NOT NULL,
    finished_at        timestamptz,
    cursor_partition   text,
    cursor_position    text,
    batches            integer NOT NULL DEFAULT 0,
    checked            bigint NOT NULL DEFAULT 0,
    reappeared         bigint NOT NULL DEFAULT 0,
    repaired           bigint NOT NULL DEFAULT 0,
    left_alone         bigint NOT NULL DEFAULT 0,
    check_method       text,
    PRIMARY KEY (list, target, pass_id),
    FOREIGN KEY (list, target) REFERENCES target (list, name)
);

CREATE INDEX verification_pass_scope_idx ON verification_pass (list, target, scope_key, started_at);
CREATE INDEX verification_pass_started_idx ON verification_pass (list, target, started_at);

CREATE TABLE verification_run (
    list          text NOT NULL,
    target        text NOT NULL,
    run_id        text NOT NULL,
    pass_id       text NOT NULL,
    repair        text CHECK (repair IN ('dry_run', 'execute')),
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    stop_reason   text,
    stop_detail   text,
    alert         boolean NOT NULL DEFAULT false,
    checked       bigint NOT NULL DEFAULT 0,
    reappeared    bigint NOT NULL DEFAULT 0,
    repaired      bigint NOT NULL DEFAULT 0,
    run_end       text GENERATED ALWAYS AS (
        CASE
            WHEN finished_at IS NULL THEN NULL
            WHEN alert THEN 'alarm'
            WHEN stop_reason = 'candidates_exhausted' THEN 'finished'
            ELSE 'stopped'
        END
    ) STORED,
    PRIMARY KEY (list, target, run_id),
    FOREIGN KEY (list, target, pass_id) REFERENCES verification_pass (list, target, pass_id)
);

CREATE INDEX verification_run_open_idx ON verification_run (list, target)
    WHERE finished_at IS NULL;
CREATE INDEX verification_run_finished_idx ON verification_run (list, target, finished_at);

CREATE TABLE verification_batch (
    list              text NOT NULL,
    target            text NOT NULL,
    pass_id           text NOT NULL,
    batch_number      integer NOT NULL,
    run_id            text NOT NULL,
    partition         text NOT NULL,
    started_at        timestamptz NOT NULL,
    finished_at       timestamptz NOT NULL,
    checked           integer NOT NULL,
    reappeared        integer NOT NULL,
    check_seconds     double precision NOT NULL,
    check_method      text NOT NULL,
    cursor_partition  text NOT NULL,
    cursor_position   text NOT NULL,
    median_latency_ms double precision,
    sentinel_backlog  bigint,
    stop_reason       text,
    stop_detail       text,
    alert             boolean NOT NULL DEFAULT false,
    PRIMARY KEY (list, target, pass_id, batch_number),
    FOREIGN KEY (list, target, run_id) REFERENCES verification_run (list, target, run_id)
);

CREATE INDEX verification_batch_time_idx ON verification_batch (list, target, finished_at);

CREATE TABLE verification_count (
    list        text NOT NULL,
    target      text NOT NULL,
    pass_id     text NOT NULL,
    partition   text NOT NULL,
    checked     bigint NOT NULL DEFAULT 0,
    reappeared  bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (list, target, pass_id, partition),
    FOREIGN KEY (list, target, pass_id) REFERENCES verification_pass (list, target, pass_id)
);

CREATE TABLE verification_finding (
    list            text NOT NULL,
    target          text NOT NULL,
    pass_id         text NOT NULL,
    candidate_id    text NOT NULL,
    partition       text NOT NULL,
    document_id     text NOT NULL,
    revision        text NOT NULL,
    deleted         boolean NOT NULL,
    found_at        timestamptz NOT NULL,
    run_id          text NOT NULL,
    repair          text CHECK (repair IN ('repaired', 'left_alone')),
    repair_detail   text,
    repaired_at     timestamptz,
    PRIMARY KEY (list, target, pass_id, candidate_id),
    FOREIGN KEY (list, target, pass_id) REFERENCES verification_pass (list, target, pass_id)
);

CREATE INDEX verification_finding_time_idx ON verification_finding (list, target, found_at);
CREATE INDEX verification_finding_open_idx ON verification_finding (list, target, pass_id)
    WHERE repair IS NULL;

-- Verification passes: scope, sampling and counts.
CREATE VIEW report_verification_passes AS
    SELECT list, target, pass_id, scope_key, partitions, purged_after, purged_before,
           sample_percent, sample_size, sampling_fraction, sampling_limit,
           started_at, finished_at, finished_at IS NOT NULL AS complete,
           extract(epoch FROM coalesce(finished_at, now()) - started_at) AS duration_seconds,
           batches, checked, checked - reappeared AS absent, reappeared, repaired, left_alone,
           reappeared - repaired - left_alone AS open_reappeared, check_method,
           cursor_partition, cursor_position
    FROM verification_pass;

-- Per pass and partition: candidates checked, still absent and reappeared.
CREATE VIEW report_verification_partitions AS
    SELECT list, target, pass_id, partition, checked, checked - reappeared AS absent, reappeared,
           round(100.0 * reappeared / nullif(checked, 0), 4) AS percent_reappeared
    FROM verification_count;

-- Reappeared documents, one row each, at the time they were found.
CREATE VIEW report_reappeared AS
    SELECT found_at AS time, list, target, pass_id, run_id, partition, candidate_id,
           document_id, revision, deleted, coalesce(repair, 'open') AS repair, repair_detail,
           repaired_at
    FROM verification_finding;

-- Checks over time: one point per verification batch.
CREATE VIEW report_verification_checks AS
    SELECT finished_at AS time, list, target, pass_id, run_id, batch_number, partition,
           checked, reappeared, check_seconds, check_method, median_latency_ms, sentinel_backlog,
           stop_reason, alert
    FROM verification_batch;

-- Verification runs: start, end, how they ended and why.
CREATE VIEW report_verification_runs AS
    SELECT list, target, run_id, pass_id, repair, started_at, finished_at,
           extract(epoch FROM coalesce(finished_at, now()) - started_at) AS duration_seconds,
           coalesce(run_end, 'running') AS run_end, stop_reason, stop_detail, alert,
           checked, reappeared, repaired
    FROM verification_run;

-- The latest verification pass of each target, for status panels and alerting.
CREATE VIEW report_verification_status AS
    SELECT t.list, t.name AS target, p.pass_id AS last_pass_id, p.scope_key AS last_scope_key,
           p.started_at AS last_pass_started_at, p.finished_at AS last_pass_finished_at,
           p.finished_at IS NOT NULL AS last_pass_complete,
           coalesce(p.checked, 0) AS checked, coalesce(p.reappeared, 0) AS reappeared,
           coalesce(p.repaired, 0) AS repaired, coalesce(p.left_alone, 0) AS left_alone,
           coalesce(p.reappeared - p.repaired - p.left_alone, 0) AS open_reappeared,
           r.finished_at AS last_run_finished_at,
           CASE WHEN r.run_id IS NULL THEN NULL
                WHEN r.finished_at IS NULL THEN 'running' ELSE r.run_end END AS last_run_end,
           r.stop_reason AS last_stop_reason
    FROM target t
    LEFT JOIN LATERAL (
        SELECT * FROM verification_pass WHERE list = t.list AND target = t.name
        ORDER BY started_at DESC, pass_id DESC LIMIT 1
    ) p ON true
    LEFT JOIN LATERAL (
        SELECT * FROM verification_run
        WHERE list = t.list AND target = t.name AND pass_id = p.pass_id
        ORDER BY started_at DESC, run_id DESC LIMIT 1
    ) r ON true;
