# Backlog

Deliberately left out, or unresolved.

## Candidate sources

- **BigQuery candidate source.** A BigQuery export to Cloud Storage (JSON Lines
  or CSV) imports directly. Reading a table without an export would be a new
  `CandidateFiles` or `CandidateSource` adapter.
- Other sources as needed. Each one is a new adapter, selected by
  `candidates.type`.
- **Explicit partition order.** Partitions are processed in ascending text
  order in PostgreSQL. An explicit order column would allow any naming.
- **Import formats.** `import-candidates` reads CSV and JSON Lines, optionally
  gzip-compressed. Parquet and Avro would be new readers in the domain's
  candidate file parsing (with a dependency each).
- **Other object stores.** Only local files and Cloud Storage; S3 or Azure Blob
  Storage would be new `CandidateFiles` adapters chosen by location.
  Requester-pays buckets are not supported.
- **Import throughput.** About 14,000 rows per second measured on a laptop
  container; the time goes to inserting into the candidate table, its indexes
  and its foreign key checks. A first load of a very large list could load
  without them and build them afterwards.
- **Moved exports are loaded again.** Files are recognised by location, size
  and checksum; the same export copied to another prefix is read again (its
  candidates count as already known, nothing changes).
- **Import runs on the dashboard.** Import runs are kept in
  `candidate_import_run` but have no reporting view or panel.
- **Removing candidates from a list.** Not offered; a list only grows.

## PostgreSQL

- **Cloud SQL IAM authentication.** The job authenticates to Cloud SQL with a
  password from Secret Manager. IAM database authentication would remove that
  secret.
- **Several lists or schemas per database.** Supported, but `status` reports
  one target at a time; a summary over every target of a list is a SQL query
  only.

## Deployment

- **Image built in CI.** The Dockerfile and the hash-locked requirements are
  checked by tests that replay the install, not by building the image in CI.
- **Base image digest.** The example builds from a tag; pin `BASE_IMAGE` by
  digest for reproducible builds, and refresh it for security updates.
- **One-time setup as code.** Project services, Artifact Registry, Cloud SQL,
  service accounts, IAM bindings and secrets are created by hand (documented in
  `docs/operations.md`); Terraform or a setup script would make them repeatable.
- **Pausing when finished.** A run that finds nothing left exits `0` with run
  end `finished`; the scheduler is paused by hand (or with
  `SCHEDULER_STATE=paused`). It could pause itself, given the permission.
- **Release records are local.** `releases/<env>.log` lives where `release.sh`
  runs. The deployed digest is also in the job definition, but a shared,
  append-only record (a bucket, a table) would serve a team better.
- **Promotion across projects pulls from the test repository.** Copying the
  image into the production repository by digest would remove that
  cross-project read access.
- **Image provenance.** Promotion checks the digest exists; it does not verify
  a signature or attestation (Binary Authorization).
- **Graceful termination.** Cancelling an execution sends `SIGTERM`, which ends
  the process without recording the run's end; the next run closes it as
  `abandoned`. Handling `SIGTERM` like `Ctrl+C` would record `interrupted`.
- **Sharing checks see local files only.** release.sh compares the
  environment files present in `config/`; an environment defined elsewhere is
  not checked.
- **Old configuration versions.** Each release adds a secret version and leaves
  the previous ones; disable or destroy them as you see fit.
- **Other platforms.** Only Google Cloud is scripted. The image runs anywhere
  a container can be scheduled, given the same environment variables and file.
- **Reading an execution's output.** The runbook reads job output with
  `gcloud logging read`, filtered on the latest execution; a `release.sh`
  subcommand, or `run jobs execute` printing the logs, would be simpler.
- **A schedule per target.** A file holding several targets deploys one job,
  whose own arguments (and so the schedule) run `JOB_TARGET`; the other targets
  are run by hand with `--args`. A schedule per target, or a run that takes
  the targets in order, would automate the related documents too.
- **Alerting.** Failed executions are visible on the platform; alert policies
  and notification channels are left to the operator.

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
- **Machine-readable status.** `--log-format json` gives structured `batch`,
  `run_stopped` and `health` events; `status` and `plan` are still text lines
  inside JSON events.
- **Notifications without Grafana.** The Grafana alert rules notify on alarm
  stops, stalls, slow index catch-up and reappeared documents; without Grafana, the tool itself sends
  nothing (no webhook or e-mail).
- **Grafana panels with Watchdog metrics.** Panels combining purge progress with
  the CHT metrics CHT Watchdog already collects (API response times, CouchDB
  request rates, Sentinel backlog over time), to see the purge's effect on the
  application in one place. Needs the Watchdog data source names and metric
  names agreed with the team running it.
- **Database size over time.** `report_database` has document counts only. The
  file and active sizes returned by `_dbs_info` are not recorded yet; recording
  them per batch would show the space a purge frees after compaction.
- **Alert thresholds per environment.** Grafana provisioning files substitute
  environment variables but offer no default values, so the thresholds are YAML
  anchors edited in the file. A rendering step could take them from the
  environment instead.
- **Alert rules for a manually imported data source.** The rules refer to the
  provisioned data source uid `cht-purge-postgresql`; with a data source created
  by hand they must be edited or recreated.
- **Grafana before 10.0.** Not tested; 10.0, 10.4, 11.6 and 12.0 are.
- **Granting views after upgrades.** `grant-reporting` must be run again after a
  `migrate` that adds reporting views; `migrate` could re-grant the roles that
  already hold them.
- **Window shown in the reporting views.** It is the configured window as of
  the last run; after changing the windows it is right again from the next run.
- **Dashboards for the JSON Lines audit log.** The reporting views exist only on
  the PostgreSQL system of record.

## Verification

- **Bulk existence check not tried on a real instance.** `POST /{db}/_all_docs`
  with `keys` follows the CouchDB documentation and is covered by contract
  tests only. The first pass against a real CHT shows whether the proxy passes
  it through (`check_method` says `bulk` or `per_document`).
- **Verification without PostgreSQL.** The CSV and JSON Lines setup keeps no
  verification records; `verify` needs PostgreSQL.
- **Exact sample sizes.** A sized sample checks about the requested number
  (fewer with a purge-time range or a small scope). An exact uniform sample
  would need a second pass or a sorted sample key.
- **Purge-time scopes.** Read in index order of (partition, candidate id) with
  the period as a filter. An index on the purge time would make narrow periods
  cheaper, at the cost of a larger outcome table.
- **Which device sent a document back.** The revision found is recorded, not
  the device or user that uploaded it. Looking it up (from the document's
  history or CHT's audit) would help purge at the source.
- **Repair of a related document.** A reappeared document of a related target
  (`<id>-info`) is repaired on its own; whether its own document also came
  back is checked by a pass on that target.
- **Verification check size per window.** `check_size` and `pause_seconds` are
  global; windows set only the concurrency of per-document checks.
- **Explicit seed.** The sample seed is derived from the pass id; an option to
  choose it would make a sample repeatable across passes.

## Operation

- **Limiting a run to chosen partitions.** A run takes the earliest pending
  partition first; a pilot over chosen years relies on that order, checked
  with `plan`. A `--partition` option for `run`, as `verify` has, would make
  the scope explicit.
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
