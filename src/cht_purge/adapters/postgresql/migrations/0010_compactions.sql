-- Compactions of the target database seen during a run: of the database itself (one row per
-- shard) or of one of its indexes (one row per shard and design document), with when the run
-- first and last saw each and the latest progress reported. Written when the run ends.
CREATE TABLE run_compaction (
    list             text NOT NULL,
    target           text NOT NULL,
    run_id           text NOT NULL,
    kind             text NOT NULL CHECK (kind IN ('index', 'database')),
    shard            text NOT NULL,
    design_document  text NOT NULL DEFAULT '',
    first_seen       timestamptz NOT NULL,
    last_seen        timestamptz NOT NULL,
    phase            text,
    progress         integer,
    changes_done     bigint,
    total_changes    bigint,
    PRIMARY KEY (list, target, run_id, kind, shard, design_document),
    FOREIGN KEY (list, target, run_id) REFERENCES run (list, target, run_id)
);

CREATE INDEX run_compaction_time_idx ON run_compaction (list, target, first_seen);

CREATE VIEW report_compactions AS
    SELECT list, target, run_id, kind, shard,
           regexp_replace(shard, '^.*/([^/.]+)(\.[0-9]+)?$', '\1') AS database,
           nullif(design_document, '') AS design_document,
           first_seen, last_seen,
           extract(epoch FROM last_seen - first_seen)::double precision AS seconds_seen,
           phase, progress, changes_done, total_changes
    FROM run_compaction;
