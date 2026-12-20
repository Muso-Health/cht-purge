-- Sizes of the target database and of each watched index, as the server reported them when a
-- run started and when it ended. subject is database:<name> or an index label such as
-- view:medic or nouveau:medic/contacts_by_freetext. active_bytes is the live data; the rest of
-- the file is what a compaction can give back. Nouveau reports no active size.
CREATE TABLE run_size (
    list          text NOT NULL,
    target        text NOT NULL,
    run_id        text NOT NULL,
    moment        text NOT NULL CHECK (moment IN ('start', 'end')),
    subject       text NOT NULL,
    position      integer NOT NULL,
    taken_at      timestamptz NOT NULL,
    file_bytes    bigint,
    active_bytes  bigint,
    PRIMARY KEY (list, target, run_id, moment, subject),
    FOREIGN KEY (list, target, run_id) REFERENCES run (list, target, run_id)
);

CREATE INDEX run_size_time_idx ON run_size (list, target, taken_at);

CREATE VIEW report_sizes AS
    SELECT taken_at AS time, list, target, run_id, moment, subject,
           split_part(subject, ':', 1) AS kind, file_bytes, active_bytes,
           file_bytes - active_bytes AS reclaimable_bytes
    FROM run_size;

-- Positive when the run ended smaller than it started.
CREATE VIEW report_space_reclaimed AS
    SELECT e.taken_at AS time, s.list, s.target, s.run_id, s.subject,
           split_part(s.subject, ':', 1) AS kind,
           s.file_bytes AS file_bytes_start, e.file_bytes AS file_bytes_end,
           s.file_bytes - e.file_bytes AS file_bytes_reclaimed,
           s.active_bytes AS active_bytes_start, e.active_bytes AS active_bytes_end,
           s.active_bytes - e.active_bytes AS active_bytes_reclaimed
    FROM run_size s
    JOIN run_size e ON e.list = s.list AND e.target = s.target AND e.run_id = s.run_id
                   AND e.subject = s.subject AND e.moment = 'end'
    WHERE s.moment = 'start';
