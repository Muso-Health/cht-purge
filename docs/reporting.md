# Reporting views

The PostgreSQL system of record exposes one read-only view per question a dashboard asks. These
views are the public contract for any dashboard tool: columns are only ever added, never renamed
or removed, and each view is shaped so a panel needs no further calculation. Everything else in
the schema is internal and may change between versions.

Every view carries `list` (the candidate list) and, except `report_targets`, `target`. Time series
have a `time` column. All of them answer in milliseconds whatever the size of the purge: they read
counters, running totals and index ranges, never a full scan of candidates, outcomes or batches.
Filter time series on `time` and on `list` and `target`, as a dashboard does.

| View | Question | Grain |
|---|---|---|
| `report_targets` | Which targets exist, in which database, after which other target? | target |
| `report_progress` | Where are we, per partition? | partition and target |
| `report_target_progress` | Where are we, overall? | target |
| `report_forecast` | How fast is it going and when does it finish? | target |
| `report_purge_timeline` | How many documents were purged over time? | executed batch |
| `report_batch_timing` | Is it getting slower, and where does the time go? | batch |
| `report_index_catch_up` | Which index is the bottleneck? | batch and index |
| `report_application_health` | Are users affected? | batch |
| `report_database` | How does the database document count evolve? | batch |
| `report_runs` | Which runs happened, how did each end and why? | run |
| `report_stops` | What stopped, when, and was it an alarm? | finished run |
| `report_target_status` | What is the state of each target right now? | target |
| `report_verification_passes` | Which verification passes ran, over what scope, with what result? | verification pass |
| `report_verification_partitions` | Per partition, how many purged candidates were checked and how many came back? | pass and partition |
| `report_verification_checks` | How fast do verification checks go, and what did each find? | verification check |
| `report_verification_runs` | Which verify runs happened, how did each end and why? | verify run |
| `report_reappeared` | Which purged documents came back, when, and what became of them? | reappeared document |
| `report_verification_status` | What did the last verification pass of each target find? | target |
| `report_compactions` | What did the server compact during runs, and for how long? | run and compaction |
| `report_sizes` | How large are the database and its indexes, over time? | run, reading and object |
| `report_space_reclaimed` | How much space did each run give back? | run and object |

## Columns

**report_targets**: `target`, `database`, `requires` (the target whose outcome must be purged or
absent first, or null), `registered_at`, `purged_total`.

**report_progress** and **report_target_progress**: `partition` (progress only), `total`,
`purged`, `absent`, `skipped`, `pending`, `done` (= total − pending), `percent_done`.

**report_forecast**: `total`, `pending`, `percent_done`, `last_batch_at`, `purged_total`,
`purged_last_24h`, `documents_per_hour` (documents purged per hour over the last 24 hours),
`candidates_per_hour` (candidates settled per hour over the last 7 days, closed windows
included), `estimated_completion` (now + pending ÷ candidates_per_hour; the last batch time when
nothing is pending; null before any rate exists). Since the rate averages calendar time, the
estimate already accounts for the hours outside operating windows.

**report_purge_timeline**: `time`, `run_id`, `batch_number`, `partition`, `purged`,
`purged_total`, `consumed`, `consumed_total`. Totals are cumulative per target over executed
batches.

**report_batch_timing**: `time`, `mode`, `run_id`, `batch_number`, `partition`, `window_name`,
`purged`, `total_seconds`, `fetch_seconds`, `purge_seconds`, `catch_up_seconds` (both index
waits, before and after the purge), `health_seconds` (the snapshot after the batch),
`state_seconds` (recording outcomes), `other_seconds` (the rest), `retries`, and the pace the
batch ran with: `batch_size`, `pause_seconds`, `fetch_concurrency` (null for batches recorded
before the pace was kept). The time parts add up to `total_seconds`. Batches recorded before these columns existed show the slowest index as
catch-up and the remainder as other.

**report_index_catch_up**: `time`, `mode`, `run_id`, `batch_number`, `index_label` (for example
`view:medic` or `nouveau:medic/contacts`), `seconds`, `caught_up`.

**report_application_health**: `time`, `run_id`, `batch_number`, `median_latency_ms`,
`error_rate`, `sentinel_backlog`, `nodes_expected`, `nodes_missing`, `nodes_unreachable`.

**report_database**: `time`, `mode`, `run_id`, `batch_number`, `doc_count`, `doc_del_count`,
read after each batch. Sizes are in `report_sizes`.

**report_runs**: `run_id`, `mode` (`execute` or `dry_run`), `started_at`, `finished_at`,
`duration_seconds` (up to now while running), `run_end` (`finished`, `stopped`, `alarm` or
`running`), `stop_reason`, `stop_detail`, `alert`, `batches` (every batch made, an alarm batch
included), `purged`, `retries` (read requests retried after a transient failure), `wall_seconds`
and its breakdown `fetch_seconds`, `purge_seconds`, `catch_up_seconds`, `pause_seconds`,
`state_seconds` (every write and read of run state, batch records included), `health_seconds`
(health checks before and after batches, size readings at the start and end, reading the
running tasks while waiting for a compaction), `waiting_seconds` (sleeping until a window opens
or a compaction ends), `other_seconds`, which add up to `wall_seconds`; `documents_per_hour`,
`batches_per_hour` (over the run's wall-clock time). The times are null for a run still open or
recorded before they existed. `paces` lists every pace the run's batches used, in the order
first used, as JSON objects with `batch_size`, `pause_seconds` and `fetch_concurrency`;
`option_batch_size`, `option_pause_seconds` and `option_fetch_concurrency` are the values given
on the command line for that run only, null when not given.

**report_stops**: `time`, `run_id`, `mode`, `run_end`, `stop_reason`, `stop_detail`, `alert`.

**report_target_status**: `last_run_id`, `last_run_mode`, `last_run_started_at`,
`last_run_finished_at`, `last_run_end`, `last_stop_reason`, `last_stop_detail`,
`last_run_alarm` (1 or 0), `last_progress_at` (the last executed batch), `window_name`,
`window_opens_at`, `window_closes_at` (the operating window open when the last run was recorded,
or else the next one), `run_open`, `window_open_now`, `expecting_progress` (an executing run is
open, or the last run executed and its window is open now), `minutes_without_progress` (since
the latest of the last batch, the window opening and the run start; 0 when no progress is
expected).

**report_verification_passes**: `pass_id`, `scope_key`, `partitions` (empty for all),
`purged_after`, `purged_before`, `sample_percent`, `sample_size`, `sampling_fraction`,
`sampling_limit`, `started_at`, `finished_at`, `complete`, `duration_seconds`, `batches`,
`checked`, `absent`, `reappeared`, `repaired` (purged again), `left_alone`, `open_reappeared`
(neither), `check_method` (`bulk` or `per_document`), `cursor_partition`, `cursor_position`.

**report_verification_partitions**: `pass_id`, `partition`, `checked`, `absent`, `reappeared`,
`percent_reappeared`.

**report_verification_checks**: `time`, `pass_id`, `run_id`, `batch_number`, `partition`,
`checked`, `reappeared`, `check_seconds`, `check_method`, `median_latency_ms`,
`sentinel_backlog`, `stop_reason`, `alert`.

**report_verification_runs**: `run_id`, `pass_id`, `repair` (null, `dry_run` or `execute`),
`started_at`, `finished_at`, `duration_seconds`, `run_end`, `stop_reason`, `stop_detail`,
`alert`, `checked`, `reappeared`, `repaired`.

**report_reappeared**: `time` (when the document was found), `pass_id`, `run_id`, `partition`,
`candidate_id`, `document_id`, `revision`, `deleted`, `repair` (`open`, `repaired` or
`left_alone`), `repair_detail` (the reason a document was left alone), `repaired_at`.

**report_verification_status**: `last_pass_id`, `last_scope_key`, `last_pass_started_at`,
`last_pass_finished_at`, `last_pass_complete`, `checked`, `reappeared`, `repaired`,
`left_alone`, `open_reappeared`, `last_run_finished_at`, `last_run_end`, `last_stop_reason`.
A target without a pass has zero counts and null pass columns.

**report_compactions**: `run_id`, `kind` (`index` or `database`), `shard` (for example
`shards/e0000000-ffffffff/medic.1700000000`), `database`, `design_document` (null for a database
compaction), `first_seen`, `last_seen`, `seconds_seen` (between the first and the last time the
run saw it, so 0 when seen once), `phase`, `progress` (percent), `changes_done`,
`total_changes`, as last seen, and `stalled_seconds`: for a compaction a `wait` rule ignored
because it had stalled, the longest time without progress it was seen with (null when it never
was). One row per compaction of the target database or of one of its
indexes, per shard, per run; written when the run ends, so a run still open or abandoned has
none. Filter on `first_seen` for a period.

**report_sizes**: `time` (when read), `run_id`, `moment` (`start` or `end` of the run),
`subject` (`database:<name>` or an index label such as `view:medic`), `kind` (`database`,
`view` or `nouveau`), `file_bytes`, `active_bytes` (live data; null for Nouveau indexes),
`reclaimable_bytes` (file minus live data: what a compaction can give back). Sizes are those
the server reports, read once at the start and once at the end of every run.

**report_space_reclaimed**: `time` (when the run's end was read), `run_id`, `subject`, `kind`,
`file_bytes_start`, `file_bytes_end`, `file_bytes_reclaimed`, `active_bytes_start`,
`active_bytes_end`, `active_bytes_reclaimed`. Reclaimed is start minus end: positive when the
run ended smaller. A purge lowers live data at once; the file shrinks only with a compaction.

The window columns come from the configuration as it was at the last run. After changing the
windows, they are right again from the next run on.

## Giving a dashboard access

See [Read-only access for dashboards](operations.md#read-only-access-for-dashboards).
