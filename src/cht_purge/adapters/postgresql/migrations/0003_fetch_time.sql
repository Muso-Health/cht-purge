-- Time spent fetching the batch's documents, with every leaf revision.
ALTER TABLE batch ADD COLUMN fetch_seconds double precision;
