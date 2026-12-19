-- Import runs: one import-candidates command over every file of a source. Each file loaded is a
-- candidate_import row of its run, with what it brought to each partition; a file already
-- loaded is recognised by its location, size and checksum, and skipped.

CREATE TABLE candidate_import_run (
    id               bigserial PRIMARY KEY,
    list             text NOT NULL REFERENCES candidate_list (name),
    source           text NOT NULL,
    expected_rows    bigint CHECK (expected_rows >= 0),
    started_at       timestamptz NOT NULL,
    finished_at      timestamptz,
    files_listed     integer,
    files_empty      integer,
    files_earlier    integer,
    files_loaded     integer,
    source_rows      bigint,
    rows_read        bigint,
    rows_inserted    bigint,
    rows_unchanged   bigint,
    result           text CHECK (result IN ('loaded', 'matched', 'mismatch', 'failed')),
    failure          text,
    CHECK ((finished_at IS NULL) = (result IS NULL))
);

CREATE INDEX candidate_import_run_list_idx ON candidate_import_run (list, id);

ALTER TABLE candidate_import
    ADD COLUMN run_id bigint REFERENCES candidate_import_run (id),
    ADD COLUMN source_size bigint,
    ADD COLUMN source_checksum text;

CREATE INDEX candidate_import_source_idx ON candidate_import (list, source, id);
CREATE INDEX candidate_import_run_idx ON candidate_import (run_id);

CREATE TABLE candidate_import_partition (
    import_id       bigint NOT NULL REFERENCES candidate_import (id),
    partition       text NOT NULL,
    rows_read       bigint NOT NULL,
    rows_inserted   bigint NOT NULL,
    rows_unchanged  bigint NOT NULL,
    PRIMARY KEY (import_id, partition)
);
