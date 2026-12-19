-- How each run ended, for whoever started it: finished (nothing left), stopped (a routine end)
-- or alarm. NULL while the run is open. Every normal ending exits 0, so this is where they differ.
ALTER TABLE run ADD COLUMN run_end text GENERATED ALWAYS AS (
    CASE
        WHEN finished_at IS NULL THEN NULL
        WHEN alert THEN 'alarm'
        WHEN stop_reason = 'candidates_exhausted' THEN 'finished'
        ELSE 'stopped'
    END
) STORED;
