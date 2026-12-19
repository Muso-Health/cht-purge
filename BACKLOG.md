# Backlog

Deliberately left out, or unresolved.

## Candidate sources

- **BigQuery candidate source.** Either a `CandidateSource` over a stable
  snapshot (a table, or an export) that also keeps outcomes, or, simpler, an
  import path from a BigQuery export into the PostgreSQL candidate list.
- Other sources as needed. Each one is a new adapter, selected by
  `candidates.type`.
- **Explicit partition order.** Partitions are processed in ascending text
  order in PostgreSQL. An explicit order column would allow any naming.
- **Import formats.** `import-candidates` reads CSV only.
- **Removing candidates from a list.** Not offered; a list only grows.

## PostgreSQL

- **Blocked related candidates.** When a candidate's own document is skipped,
  its related document stays pending and is scanned again by every run of the
  related target. Very large numbers of such candidates would slow the start of
  each run; a dedicated status or index could avoid it.
- **Progress on very large lists.** `status` counts outcomes with a full scan
  of the target's rows. For tens of millions of candidates, counters maintained
  on write would make it instant.
- **Connection loss during a run.** The run cannot record its end; `status`
  then shows it as unfinished. Reconnecting and retrying record writes would
  let a run finish cleanly.
- **Deployment packaging.** A container image and examples for scheduled jobs
  on cloud platforms, with a managed PostgreSQL.

## Database

- **Other CouchDB versions.** Only CouchDB 3.x is implemented
  (`adapters/couchdb3`). CouchDB 2.x and later majors need their own adapter
  packages and contract tests.
- **Several copies per shard.** Index catch-up compares sequence numbers as
  reported. Verify on a cluster with `n > 1` that index `purge_seq` and Nouveau
  `update_seq` can be compared with the database values, or adapt the
  comparison.
- **Bulk fetch.** Documents are fetched one request each (`open_revs=all`),
  concurrently. `_bulk_get` could fetch a batch in one request, if the CHT proxy
  passes it through and it returns every leaf; not verified.
- **Tombstones.** Documents whose every leaf is deleted are skipped. An option
  to purge them could free more space.
- **Compaction.** Not triggered by the tool. Could be offered as a separate,
  monitored command.

## Monitoring

- **Disk-space monitoring.** Not available through the CouchDB or CHT API.
  Would need another source (host metrics, a monitoring system).
- **Node thresholds.** `run_queue`, memory and process counts are recorded but
  do not stop a run.
- **Health snapshots of failed pre-flight checks.** The stop reason is recorded
  on the run, but the snapshot itself is only printed.
- **Machine-readable output.** `--json` for `health` and `status`.
- **Notifications.** Webhook or e-mail on alert stops.
- **Resurrected documents.** Detect purged ids that reappear (for example
  uploaded again by a device).

## Operation

- **Windows across several time zones.** A schedule has a single time zone.
- **Daylight-saving gaps.** A window boundary inside a skipped or repeated
  local hour follows Python's `zoneinfo` resolution; avoid such boundaries.
- **JSON Lines audit log rotation** for very long purges.
- **Windows support.** The JSON Lines audit lock uses POSIX `flock`.
- **CSV records spanning several lines** are not supported.
- **Live integration tests** against a disposable CouchDB 3 and CHT in CI.

## Project

- **Copyright notice.** Confirm the exact legal name of the copyright holder
  for `NOTICE`, `CITATION.cff` and `pyproject.toml`.
- Publish the package and add the repository URL to `CITATION.cff` and
  `pyproject.toml`.
