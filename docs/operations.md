# Operations

## Before anything

- Take a backup of the database, or make sure a recent one exists and can be
  restored. A purge cannot be undone.
- Use a CouchDB admin account. `_purge` and the node endpoints require it.
- Keep the configuration, the candidate file and the audit directory on a
  machine you control, readable by you only. The audit log lists document ids
  and the field values that made documents ineligible.
- Do not edit or replace the candidate file once a real purge has started. A
  changed file is refused (`candidate_source_changed`). To purge a different
  list, use a new job `name`, which starts a new audit log.

## Running a pilot

Run the whole sequence on a test instance first, then on production with a
handful of batches, and only then at larger scale.

1. **Validate.** `cht-purge validate --config target.yaml` checks the
   configuration, that the credential variables are set, and the candidate file
   (partition sizes and fingerprint). No request is sent.
2. **Look.** `cht-purge plan --config target.yaml` shows progress and the ids of
   the next batch. No request is sent.
3. **Health.** `cht-purge health --config target.yaml` shows every node, the
   application response time and error rate, the sentinel backlog, the database
   sequences and the lag of each watched index. Run it a few times at the hour
   you intend to purge, to learn what normal looks like, and set the thresholds
   from it.
4. **Dry run.** `cht-purge run --config target.yaml --max-batches 5` fetches and
   checks real documents without purging them. Read the discard reasons in the
   output and the audit log. If eligible documents are being discarded, or
   ineligible ones are not, fix the rules before going further.
5. **One real batch.**
   `cht-purge run --config target.yaml --execute --confirm-host <host>`.
   Check the output: every eligible id purged, catch-up time per index, health
   after the batch. Check the application yourself.
6. **A few more.** Increase `--max-batches` step by step (5, 20, 100), watching
   catch-up times and application response time. Tune `batch.size` and
   `batch.pause_seconds` so that catch-up stays short and the application does
   not notice.
7. **Steady state.** Run in a terminal multiplexer (tmux, screen) and follow
   with `cht-purge status`. Prefer quiet hours.

`Ctrl+C` is safe at any time. A batch interrupted before its record was written
is redone by the next run; documents it had already purged are then reported as
missing.

## Choosing watched indexes

Watch every design document of the target database whose views the
application uses, and every Nouveau index on it. List the design documents with
`GET /{db}/_design_docs`. Each view index is shared by all views of one design
document, so a design document is watched once.

Indexes are kept up to date in the background by CouchDB. The tool only reads
their state; it never queries a view.

## Reading the audit log

The audit log is `<audit.directory>/<instance.name>--<name>.jsonl`: one JSON
object per batch, appended after the batch, never rewritten.

| Field | Meaning |
|---|---|
| `run_id`, `mode` | The run the batch belongs to; `dry_run` or `execute`. |
| `partition`, `batch_number`, `offset` | Where the batch sits in the candidate file. |
| `consumed` | Candidates this batch finished with. `0` means they will be retried. |
| `started_at`, `finished_at` | UTC timestamps. |
| `source_fingerprint` | Fingerprint of the candidate file. |
| `requested` | Candidate ids taken by the batch. |
| `purged` | Document ids the purge response confirmed. |
| `discarded` | Candidates not purged, with `kind` (`missing`, `deleted`, `ineligible`, `duplicate`, `reserved`) and `detail`. |
| `purge` | `status`, `http_status`, `latency_ms`, `detail`. |
| `database_before`, `database_after` | `doc_count`, `doc_del_count`, `update_seq`, `purge_seq`. |
| `catch_up` | Per index: caught up or not, seconds to catch up, remaining lag. |
| `health` | Nodes, indexer tasks, probe samples, median latency, error rate, sentinel backlog. |
| `stop` | `reason`, `detail`, `alert`; present on the last batch of a run. |

Useful one-liners with `jq`:

```sh
jq -c '{batch: .batch_number, purged: (.purged|length), latency: .purge.latency_ms}' audit/*.jsonl
jq -c 'select(.stop.alert) | {at: .finished_at, stop}' audit/*.jsonl
jq -r '.discarded[] | select(.kind=="ineligible") | .detail' audit/*.jsonl | sort | uniq -c
jq -c '{batch: .batch_number, catch_up: [.catch_up[] | {index, seconds}]}' audit/*.jsonl
```

Progress counts only `execute` records. Dry-run records are kept for reference.

## Reacting to stop reasons

| Reason | What happened | What to do |
|---|---|---|
| `max_batches_reached` | Normal end. | Nothing. Rerun to continue. |
| `candidates_exhausted` | Every candidate has been handled. | Done. See after the purge below. |
| `purge_failed` | `_purge` returned an error or no usable response. Nothing in the batch is counted as done. | Read `purge.detail`. Check CouchDB logs and health. Rerun once understood: purged documents will show as missing, the rest are retried. |
| `partial_purge` | Some requested revisions were not confirmed. | Usually a document changed between fetch and purge, so the revision sent was no longer a leaf. Rerun: the document is fetched again and rechecked. If it repeats for the same ids, inspect them. |
| `index_catch_up_timeout` | A watched index did not catch up in time, before or after a purge. | Check `_active_tasks` and the index with `health`. Wait until it catches up. Raise `catch_up_timeout_seconds` only if catching up is slow but steady; lower `batch.size` or raise `pause_seconds` otherwise. If normal traffic keeps a few changes pending, set `caught_up_tolerance` slightly above that. |
| `index_rebuild_alarm` | An index, or an indexer task on the database, has more pending changes than `rebuild_pending_changes`. | Something is rebuilding an index, such as a design document change, a deployment or an index reset. Do not purge until it has finished. Check `_active_tasks`. |
| `application_slow` | Median probe response time above `max_response_time_ms`. | Check the application and its load. Resume at a quieter time, with smaller batches or longer pauses. |
| `application_error_rate` | Too many probes failed. | Check the application. Do not resume until it is healthy. |
| `sentinel_backlog` | The sentinel backlog is above `max_sentinel_backlog`. | Let sentinel catch up before resuming. |
| `node_missing` | A cluster node is absent from membership, unreachable, or fewer nodes than `expected_nodes` are up. | Do not resume until every node is back. With one copy per shard, a missing node means missing data. |
| `unexpected_response` | A response did not match the expected API: HTTP error, authentication failure, non-JSON body, missing field, or a candidate file that changed during the run. | Read the detail. Check credentials, URL, proxy and versions. |
| `candidate_source_changed` | The candidate file differs from the one the progress refers to. | Restore the original file, or start a new job `name` for the new list. |

A health check that fails before the first batch of a run is printed with its
stop reason. No batch is attempted and nothing is recorded.

## After the purge

- Disk space is returned only after **compaction** of the database and of its
  indexes. Plan compaction separately, at a quiet time, and watch disk space: a
  compaction needs free space while it runs.
- Documents already on devices stay there: a purge is not replicated. Use the
  CHT purge configuration (client-side purging) for data on devices.

## Known limits

- **Devices may send purged documents back.** A device that still holds a
  purged document can upload it again if the document changes on the device or
  the device's replication restarts from scratch. Purge data that devices no
  longer hold, or purge it on devices first.
- **Disk space is not monitored.** It is not available through the API. Watch
  it with your own tooling, especially before compaction.
- **One copy per shard assumed.** Sequence numbers are compared as reported by
  CouchDB. On clusters keeping several copies of each shard, verify that the
  index catch-up check behaves as expected on a test instance first; set
  `compare_purge_seq: false` if index `purge_seq` values never match.
- **Sequential fetches.** Each document is fetched with its own request, to get
  every leaf revision. A batch of 100 means 100 small reads.
- **Deleted documents are skipped.** Documents whose every leaf is deleted
  (tombstones) are not purged.
- **CSV format.** One record per line, UTF-8, no line breaks inside fields,
  partitions contiguous.
- **POSIX only.** The audit log lock uses `flock`.
