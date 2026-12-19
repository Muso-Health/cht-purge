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
`purged`, `total_seconds`, `fetch_seconds`, `purge_seconds`, `catch_up_seconds` (the slowest
watched index), `other_seconds` (the rest: reading database info, health checks).

**report_index_catch_up**: `time`, `mode`, `run_id`, `batch_number`, `index_label` (for example
`view:medic` or `nouveau:medic/contacts`), `seconds`, `caught_up`.

**report_application_health**: `time`, `run_id`, `batch_number`, `median_latency_ms`,
`error_rate`, `sentinel_backlog`, `nodes_expected`, `nodes_missing`, `nodes_unreachable`.

**report_database**: `time`, `mode`, `run_id`, `batch_number`, `doc_count`, `doc_del_count`,
read after each batch. Database size on disk is not recorded.

**report_runs**: `run_id`, `mode` (`execute` or `dry_run`), `started_at`, `finished_at`,
`duration_seconds` (up to now while running), `run_end` (`finished`, `stopped`, `alarm` or
`running`), `stop_reason`, `stop_detail`, `alert`, `batches`, `purged`.

**report_stops**: `time`, `run_id`, `mode`, `run_end`, `stop_reason`, `stop_detail`, `alert`.

**report_target_status**: `last_run_id`, `last_run_mode`, `last_run_started_at`,
`last_run_finished_at`, `last_run_end`, `last_stop_reason`, `last_stop_detail`,
`last_run_alarm` (1 or 0), `last_progress_at` (the last executed batch), `window_name`,
`window_opens_at`, `window_closes_at` (the operating window open when the last run was recorded,
or else the next one), `run_open`, `window_open_now`, `expecting_progress` (an executing run is
open, or the last run executed and its window is open now), `minutes_without_progress` (since
the latest of the last batch, the window opening and the run start; 0 when no progress is
expected).

The window columns come from the configuration as it was at the last run. After changing the
windows, they are right again from the next run on.

## Giving a dashboard access

See [Read-only access for dashboards](operations.md#read-only-access-for-dashboards).
