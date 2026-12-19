-- Pending becomes implicit: a candidate without an outcome row for a target is pending.
-- Registering a target no longer writes a row per candidate, and progress is read from counters.

DELETE FROM outcome WHERE status = 'pending';
DROP INDEX outcome_pending_idx;
ALTER TABLE outcome DROP CONSTRAINT IF EXISTS outcome_status_check;
ALTER TABLE outcome DROP CONSTRAINT IF EXISTS outcome_check;
ALTER TABLE outcome ALTER COLUMN status DROP DEFAULT;
ALTER TABLE outcome ADD CONSTRAINT outcome_final CHECK (status IN ('purged', 'absent', 'skipped'));
ALTER TABLE outcome ALTER COLUMN recorded_at SET NOT NULL;
CREATE INDEX outcome_order_idx ON outcome (list, target, partition, candidate_id);

CREATE INDEX candidate_order_idx ON candidate (list, partition, candidate_id);

-- Every candidate strictly before (frontier_partition, frontier_candidate) has an outcome.
ALTER TABLE target ADD COLUMN frontier_partition text;
ALTER TABLE target ADD COLUMN frontier_candidate text;
ALTER TABLE target ADD CONSTRAINT target_frontier
    CHECK ((frontier_partition IS NULL) = (frontier_candidate IS NULL));

CREATE TABLE partition_size (
    list        text NOT NULL REFERENCES candidate_list (name),
    partition   text NOT NULL,
    candidates  bigint NOT NULL CHECK (candidates >= 0),
    PRIMARY KEY (list, partition)
);

INSERT INTO partition_size (list, partition, candidates)
    SELECT list, partition, count(*) FROM candidate GROUP BY list, partition;

CREATE TABLE outcome_count (
    list       text NOT NULL,
    target     text NOT NULL,
    partition  text NOT NULL,
    status     text NOT NULL CHECK (status IN ('purged', 'absent', 'skipped')),
    n          bigint NOT NULL CHECK (n >= 0),
    PRIMARY KEY (list, target, partition, status),
    FOREIGN KEY (list, target) REFERENCES target (list, name)
);

INSERT INTO outcome_count (list, target, partition, status, n)
    SELECT list, target, partition, status, count(*)
    FROM outcome GROUP BY list, target, partition, status;

DROP VIEW progress;

CREATE VIEW progress AS
    SELECT t.list, t.name AS target, s.partition,
           s.candidates AS total,
           coalesce(c.purged, 0) AS purged,
           coalesce(c.absent, 0) AS absent,
           coalesce(c.skipped, 0) AS skipped,
           s.candidates - coalesce(c.purged + c.absent + c.skipped, 0) AS pending
    FROM target t
    JOIN partition_size s ON s.list = t.list
    LEFT JOIN (
        SELECT list, target, partition,
               coalesce(sum(n) FILTER (WHERE status = 'purged'), 0)::bigint AS purged,
               coalesce(sum(n) FILTER (WHERE status = 'absent'), 0)::bigint AS absent,
               coalesce(sum(n) FILTER (WHERE status = 'skipped'), 0)::bigint AS skipped
        FROM outcome_count GROUP BY list, target, partition
    ) c ON c.list = t.list AND c.target = t.name AND c.partition = s.partition;
