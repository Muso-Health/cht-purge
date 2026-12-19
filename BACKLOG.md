# Backlog

Deliberately left out, or unresolved.

## Candidate sources

- **BigQuery candidate source.** Implement `CandidateSource` over a query
  result, materialised to a stable snapshot (a table, or an export) so that
  partitions and fingerprint do not change during a purge.
- **PostgreSQL candidate source.** Same requirements, for example over a
  materialised table with an explicit partition and ordering column.
- Other sources as needed. Each one is a new adapter, selected by
  `candidates.type`.

## Database

- **Other CouchDB versions.** Only CouchDB 3.x is implemented
  (`adapters/couchdb3`). CouchDB 2.x and later majors need their own adapter
  packages and contract tests.
- **Several copies per shard.** Index catch-up compares sequence numbers as
  reported. Verify on a cluster with `n > 1` that index `purge_seq` and Nouveau
  `update_seq` can be compared with the database values, or adapt the
  comparison.
- **Bulk fetch.** Documents are fetched one request each (`open_revs=all`) to
  get every leaf revision. Evaluate `_bulk_get` or `_all_docs` with conflicts,
  plus deleted-leaf handling, to reduce requests.
- **Tombstones.** Documents whose every leaf is deleted are skipped. An option
  to purge them could free more space.
- **Compaction.** Not triggered by the tool. Could be offered as a separate,
  monitored command.

## Monitoring

- **Disk-space monitoring.** Not available through the CouchDB or CHT API.
  Would need another source (host metrics, a monitoring system).
- **Node thresholds.** `run_queue`, memory and process counts are recorded but
  do not stop a run.
- **Pre-flight failures in the audit log.** A health check that fails before
  the first batch is printed but not recorded, so `status` does not list it.
- **Machine-readable output.** `--json` for `health` and `status`.
- **Notifications.** Webhook or e-mail on alert stops.
- **Resurrected documents.** Detect purged ids that reappear (for example
  uploaded again by a device).

## Operation

- **Time windows.** Run only within configured hours.
- **Audit log rotation** for very long purges.
- **Windows support.** The audit lock uses POSIX `flock`.
- **CSV records spanning several lines** are not supported.
- **Live integration tests** against a disposable CouchDB 3 and CHT in CI.

## Project

- **Copyright notice.** Confirm the exact legal name of the copyright holder
  for `NOTICE`, `CITATION.cff` and `pyproject.toml`.
- Publish the package and add the repository URL to `CITATION.cff` and
  `pyproject.toml`.
