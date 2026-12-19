CREATE TABLE candidate_list (
    name        text PRIMARY KEY,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE candidate_import (
    id              bigserial PRIMARY KEY,
    list            text NOT NULL REFERENCES candidate_list (name),
    source          text NOT NULL,
    file_sha256     text NOT NULL,
    rows_read       bigint,
    rows_inserted   bigint,
    rows_unchanged  bigint,
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz
);

CREATE TABLE candidate (
    list          text NOT NULL REFERENCES candidate_list (name),
    candidate_id  text NOT NULL CHECK (candidate_id <> ''),
    form          text,
    partition     text NOT NULL CHECK (partition <> ''),
    import_id     bigint NOT NULL REFERENCES candidate_import (id),
    PRIMARY KEY (list, candidate_id)
);

CREATE INDEX candidate_import_idx ON candidate (import_id);

CREATE TABLE target (
    list                  text NOT NULL REFERENCES candidate_list (name),
    name                  text NOT NULL,
    database              text NOT NULL,
    document_id_template  text NOT NULL,
    requires              text,
    registered_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (list, name),
    FOREIGN KEY (list, requires) REFERENCES target (list, name),
    CHECK (requires IS DISTINCT FROM name)
);

CREATE TABLE outcome (
    list          text NOT NULL,
    target        text NOT NULL,
    candidate_id  text NOT NULL,
    partition     text NOT NULL,
    status        text NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'purged', 'absent', 'skipped')),
    reason        text,
    run_id        text,
    batch_number  integer,
    recorded_at   timestamptz,
    PRIMARY KEY (list, target, candidate_id),
    FOREIGN KEY (list, target) REFERENCES target (list, name),
    FOREIGN KEY (list, candidate_id) REFERENCES candidate (list, candidate_id),
    CHECK ((status = 'pending') = (recorded_at IS NULL))
);

CREATE INDEX outcome_pending_idx ON outcome (list, target, partition, candidate_id)
    WHERE status = 'pending';

CREATE TABLE run (
    list                text NOT NULL,
    target              text NOT NULL,
    run_id              text NOT NULL,
    mode                text NOT NULL CHECK (mode IN ('dry_run', 'execute')),
    max_batches         integer,
    started_at          timestamptz NOT NULL,
    finished_at         timestamptz,
    source_fingerprint  text NOT NULL,
    stop_reason         text,
    stop_detail         text,
    alert               boolean NOT NULL DEFAULT false,
    batches             integer NOT NULL DEFAULT 0,
    PRIMARY KEY (list, target, run_id),
    FOREIGN KEY (list, target) REFERENCES target (list, name)
);

CREATE INDEX run_started_idx ON run (list, target, started_at);

CREATE TABLE batch (
    list                text NOT NULL,
    target              text NOT NULL,
    run_id              text NOT NULL,
    batch_number        integer NOT NULL,
    mode                text NOT NULL,
    partition           text NOT NULL,
    window_name         text,
    started_at          timestamptz NOT NULL,
    finished_at         timestamptz NOT NULL,
    requested           integer NOT NULL,
    purged              integer NOT NULL,
    discarded           integer NOT NULL,
    consumed            integer NOT NULL,
    purge_status        text NOT NULL,
    purge_http_status   integer,
    purge_latency_ms    double precision,
    doc_count_before    bigint,
    doc_count_after     bigint,
    update_seq_before   text,
    update_seq_after    text,
    purge_seq_before    text,
    purge_seq_after     text,
    stop_reason         text,
    stop_detail         text,
    alert               boolean NOT NULL DEFAULT false,
    record              jsonb NOT NULL,
    PRIMARY KEY (list, target, run_id, batch_number),
    FOREIGN KEY (list, target, run_id) REFERENCES run (list, target, run_id)
);

CREATE INDEX batch_executed_idx ON batch (list, target, batch_number) WHERE mode = 'execute';

CREATE TABLE batch_index_catch_up (
    list          text NOT NULL,
    target        text NOT NULL,
    run_id        text NOT NULL,
    batch_number  integer NOT NULL,
    index_label   text NOT NULL,
    seconds       double precision,
    caught_up     boolean NOT NULL,
    PRIMARY KEY (list, target, run_id, batch_number, index_label),
    FOREIGN KEY (list, target, run_id, batch_number)
        REFERENCES batch (list, target, run_id, batch_number)
);

CREATE TABLE health_snapshot (
    list               text NOT NULL,
    target             text NOT NULL,
    run_id             text NOT NULL,
    batch_number       integer NOT NULL,
    taken_at           timestamptz NOT NULL,
    median_latency_ms  double precision,
    error_rate         double precision NOT NULL,
    sentinel_backlog   bigint,
    nodes_expected     integer NOT NULL,
    nodes_missing      integer NOT NULL,
    nodes_unreachable  integer NOT NULL,
    snapshot           jsonb NOT NULL,
    PRIMARY KEY (list, target, run_id, batch_number),
    FOREIGN KEY (list, target, run_id, batch_number)
        REFERENCES batch (list, target, run_id, batch_number)
);

CREATE VIEW alert AS
    SELECT list, target, run_id, NULL::integer AS batch_number,
           coalesce(finished_at, started_at) AS at, mode, stop_reason, stop_detail
    FROM run WHERE alert
    UNION ALL
    SELECT list, target, run_id, batch_number, finished_at AS at, mode, stop_reason, stop_detail
    FROM batch WHERE alert;

CREATE VIEW progress AS
    SELECT list, target, partition,
           count(*) AS total,
           count(*) FILTER (WHERE status = 'purged') AS purged,
           count(*) FILTER (WHERE status = 'absent') AS absent,
           count(*) FILTER (WHERE status = 'skipped') AS skipped,
           count(*) FILTER (WHERE status = 'pending') AS pending
    FROM outcome
    GROUP BY list, target, partition;
