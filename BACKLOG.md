# Backlog

Deliberately left out, or unresolved.

## Candidate sources

- **BigQuery candidate source.** A BigQuery export to Cloud Storage (JSON Lines
  or CSV) imports directly. Reading a table without an export would be a new
  `CandidateFiles` or `CandidateSource` adapter.
- Other sources as needed. Each one is a new adapter, selected by
  `candidates.type`.
- **Explicit partition order.** Partitions are processed in ascending text
  order, and `--up-to-partition` follows it. An explicit order column would
  allow any naming.
- **A partition range.** `--up-to-partition` limits a run from the start of the
  list; there is no lower bound, nor a list of chosen partitions as `verify`
  has.
- **Import formats.** `import-candidates` reads CSV and JSON Lines, optionally
  gzip-compressed. Parquet and Avro would be new readers in the domain's
  candidate file parsing (with a dependency each).
- **Other object stores.** Only local files and Cloud Storage; S3 or Azure Blob
  Storage would be new `CandidateFiles` adapters chosen by location.
  Requester-pays buckets are not supported.
- **Import throughput.** A file costs its own rows, but each new candidate is
  an insertion at a random place in two indexes, so once they outgrow the
  database server's memory the import is bound by random disk reads. A first
  load of a very large list could load without indexes and foreign keys and
  build them afterwards.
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
- **A schedule per target: the info target has none.** A file holding several
  targets deploys one job, whose own arguments (and so the schedule) run
  `JOB_TARGET`; the other targets are run by hand with `--args`, one run of
  `max_run_minutes` (50 minutes) at a time. Hand-made loops collide with the
  per-target lock and burn their iterations. To do: let a deployment schedule
  several targets, one schedule per target, and decide the ordering rule: info
  documents of a partition only after the document target has finished that
  partition. Today the prerequisite is checked per document, not per partition.
- **Alerting.** Failed executions are visible on the platform; alert policies
  and notification channels are left to the operator. A production environment
  therefore starts with nobody told when a scheduled run fails: the one-time
  setup should create an alert on failed executions of the job.
- **Shared Cloud SQL instance.** Two environments may keep their databases on
  one instance. They then share its disk, memory and connections: an import or
  an outage on one side affects the other, and each holds a full candidate
  list. `release.sh` checks the database name only, not the free space.
- **Drift between environments.** Twin environments are kept alike by comparing
  their git-ignored files by hand. A command could list the differences and
  flag the unexpected ones.

## Database

- **Other CouchDB versions.** Only CouchDB 3.x is implemented
  (`adapters/couchdb3`). CouchDB 2.x and later majors need their own adapter
  packages and contract tests.
- **Several copies per shard.** Index catch-up compares sequence numbers as
  reported. Verify on a cluster with `n > 1` that index `purge_seq` and Nouveau
  `update_seq` can be compared with the database values, or adapt the
  comparison.
- **Forced index updates with several copies per shard.** Tried only with one
  copy (`n = 1`). With `n > 1`, a query may update a single copy of each shard
  and leave the others to the background indexer. Validate on such a cluster
  that a forced update brings `_info` and `_nouveau_info` up to date.
- **Contract test against a real CouchDB with Nouveau.** The tests use a
  simulated server. An optional suite, left out of the normal one, would run the
  index monitor and updater against a disposable CouchDB 3.5.3 with a Nouveau
  server. Forced updates of views were checked by hand on CouchDB 3.3.3; the
  Nouveau search was not.
- **Purge limits assumed when the server does not set them.** For an unset key
  the tool assumes 100 document ids and 1000 revisions per request, the defaults
  of earlier 3.x versions. CouchDB 3.5.3 no longer reads
  `max_document_id_number`, and its `max_revisions_number` is unlimited by
  default. There, the tool refuses batches over 100 documents that the server
  would accept, until the key is set. Choose the defaults by server version.
- **HTTP 500 from a forced index update.** Upstream apache/couchdb #6132 is
  "view requests fail with a 500 compaction error if queried in between
  purges", which is exactly what forced updates do. Not observed on CouchDB
  3.5.3 so far: every forced result was `updated`. Today a 500 is recorded as
  `failed` in the batch record, and `run_stopped` counts attempts and timeouts
  but not failures. To do: make sure a 500 from a forced update is counted,
  reported in `run_stopped` and visible in the metrics.
- **A suspended compaction blocks forced updates of its index.** Observed on a
  test instance: a view compaction suspended by a strict smoosh window keeps
  `compact_running` true, so the index is never forced and every batch waits
  60 to 77 s for it. To do: apply the same rule as
  `compaction.stalled_after_seconds`, so that a compaction without progress for
  that long does not prevent forcing.
- **Bulk fetch not tried on a real instance.** Revisions are fetched with
  `POST /{db}/_bulk_get` without revisions, which CouchDB answers with every
  leaf as `open_revs=all` does, and fall back to one request per document if
  the proxy refuses it. Check the fetch method and the leaves on the first run
  against an instance, and compare a few documents with `open_revs=all`.
- **Purge limits through the CHT proxy.** Reading `_node/{node}/_config/purge`
  needs a server administrator and has not been tried through the proxy; with
  an ordinary account the limits are unknown and an oversized batch is refused
  by the server with `purge_failed` instead of before the run.
- **Purge history limit.** `_purged_infos_limit` of the database is not read;
  a batch size close to it could force an index rebuild. Read it (where the
  proxy allows) and refuse a batch size above a safe fraction of it.
- **Retrying a purge.** A purge request is never retried, because a purge that
  timed out may have been applied. A safe retry would first refetch the
  documents of the batch and purge only what is still there; not done.
- **Pace options outside `run`.** `--batch-size`, `--pause-seconds` and
  `--fetch-concurrency` exist on `run` only; `verify` takes its pace from the
  configuration, and a scheduled job cannot be given them without changing its
  arguments.
- **Adaptive batch size.** Batch size and pause are configured; they could
  follow measured catch-up time and response time within configured bounds.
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
- **Lock collisions look like failures.** A run that finds its target locked
  exits with code `1` and no `run_stopped` event, so the platform reports a
  failed execution. To do: emit a `run_stopped` event with a dedicated stop
  reason, and decide the exit code.
- **`run_stopped` does not carry the target.** Its JSON payload has no target
  field, so runs of different targets cannot be told apart in log queries. To
  do: add the target and its database to the event.
- **Notifications without Grafana.** The Grafana alert rules notify on alarm
  stops, stalls, slow index catch-up and reappeared documents; without Grafana, the tool itself sends
  nothing (no webhook or e-mail).
- **Grafana panels with Watchdog metrics.** Panels combining purge progress with
  the CHT metrics CHT Watchdog already collects (API response times, CouchDB
  request rates, Sentinel backlog over time), to see the purge's effect on the
  application in one place. Needs the Watchdog data source names and metric
  names agreed with the team running it.
- **Monitoring outside the tool during a campaign.** The dashboard and the
  runbooks should tell operators to watch the restart counts of the CHT API
  and Sentinel, and how many times the load balancer marks a CouchDB node as
  down, and to record those counters before and after each stage. None of
  them is visible to the tool.
- **Checking that CHT's weekly purge completed.** A Sentinel restart cancels
  the purge without a trace, so after a campaign day someone should check
  that a completion record exists for the expected date. Neither the tool nor
  the dashboard does it.
- **Sizes per batch.** Database and index sizes are read at the start and end
  of each run only. Reading them per batch would cost a request per watched
  index per batch; a run that is killed records no end reading.
- **Compactions of an abandoned run.** Compactions seen are written when the
  run ends; a run killed by the task timeout or a lost machine keeps none.
  Writing them as they are seen would keep them.
- **Compactions outside runs.** Compactions are only seen while a run reads the
  server's tasks; one that starts and ends between runs is not recorded.
- **Compaction wait and the health check.** Under a `wait` rule, the tasks are
  read before each batch and while waiting; a compaction that starts during a
  batch is only seen in that batch's health snapshot and delays the next one.
- **Catch-up waits and forced updates on the dashboard.** The lag at the start of
  each wait, the forced updates (attempts, seconds, result) and the long waits
  are in the batch records and the `run_stopped` event only. Showing them in
  Grafana needs reporting views over the stored records, and an alert when
  forcing is given up.
- **Stalled compactions on the dashboard.** `report_compactions.stalled_seconds`
  and the `compaction_stalled` event say when a run ignored a compaction that
  had stopped progressing, but no panel or alert shows it. Open question: what
  the dashboard should show for one (a table of the latest, a count per day, or
  nothing beyond the run's compactions), and whether a compaction left stalled
  for days deserves an alert.
- **The server's compaction window.** Stalled compactions are recognised by
  their lack of progress, not by the window the server compacts in. Reading
  the window from the server's configuration would need admin rights; open
  question whether that is worth it.
- **Compaction policy for related databases.** A run only waits for
  compactions of its own target database; a compaction of another database on
  the same nodes, for example while purging `medic` next to `medic-sentinel`,
  never makes it wait. A list of databases to wait for would cover it.
- **Recognising a stuck Nouveau index.** It shows as `index_catch_up_timeout`;
  a dedicated stop reason (one pending change, no indexer task, for minutes)
  would point at the cause directly.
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
- **Small samples of a large scope.** A sample is a hash filter applied while
  the outcome index is read, so a pass reads every purged candidate of its
  scope once, whatever the sample size: with 3 million outcomes, a batch of a
  1000-candidate sample read about 27,000 blocks (0.5 s), with no temporary
  space. A stored random key with its own index would make a sample cost its
  own size.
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

- **Windows across several time zones.** A schedule has a single time zone.
- **Daylight-saving gaps.** A window boundary inside a skipped or repeated
  local hour follows Python's `zoneinfo` resolution; avoid such boundaries.
- **JSON Lines audit log rotation** for very long purges.
- **Windows support.** The JSON Lines audit lock uses POSIX `flock`.
- **CSV records spanning several lines** are not supported.
- **Live integration tests** against a disposable CouchDB 3 and CHT in CI.
- **Before any CHT upgrade of a purged instance (required).** Upstream cht-core
  #11456, "Syncing issues with rebuilt Nouveau index after archiving": after
  documents were removed with `_purge`, rebuilding a Nouveau index from scratch
  (for example when an upgrade changes a design document) failed with
  `invalid_start_purge_seq`, and users could not sync. CHT 5.3.0 and 5.3.1 are
  affected. The root causes, apache/couchdb #6118 and #6132, are fixed by
  CouchDB 3.5.3 (cht-core #11495). To do:
  - before upgrading a purged production instance, run the upgrade on a purged
    test instance, and verify that every Nouveau index rebuilds and that a
    device can sync;
  - document in `docs/operations.md` the manual workaround described in the
    issue: setting the real purge sequence in Nouveau for a stuck index;
  - confirm whether the "ancillary problems" mentioned in the upstream issues
    are all included in CouchDB 3.5.3.
- **Markers left by CHT's server-side purge.** Out of the tool's scope, to
  describe in `docs/operations.md`. CHT's server-side purge keeps one
  `purged:<id>` marker per purged document and role combination in its purge
  databases, and never removes the marker of a document that no longer exists,
  so the markers remain after a `_purge` campaign. Note the documented options:
  purge databases of role combinations with no users can be deleted; deleting
  an active one makes the next server-side purge rebuild it, with a window
  where initial syncs are unfiltered and devices read the purged-id list again.
- **No hold after a serious alarm.** A run that stops on an alarm
  (`partial_purge`, `purge_failed`, `node_missing`, `index_rebuild_alarm`)
  does not prevent the next one: the schedule starts it at the next hour, and
  it purges again if its first health check passes. For production, a serious
  alarm should hold the target until a person clears it. Until then, the
  operator pauses the schedule by hand.
- **Repeating runs up to a partition limit.** A run ends at `max_run_minutes`,
  so finishing a partition by hand takes a shell loop around the job that
  continues after `max_duration_reached` and stops on anything else.
- **Origin of a candidate list.** The tool cannot tell which instance a list
  was exported from. A list from another instance shows only as many `absent`
  candidates; the eligibility rules still protect every document found.
- **Cause of the pilot's miscounted summary.** A run summary once counted 4
  batches and 346 documents where 5 and 446 had been purged, after a batch
  that ended with `index_catch_up_timeout`. Counts now come from the run itself
  rather than from the batch records kept, and a record that cannot be written
  is reported; the exact cause on the pilot was not reproduced.
- **Fixed cost per batch on a distant database.** Every batch still writes its
  record and outcomes and reads the next candidates in separate round trips
  (about four). Grouping them further, or running the job in the database's
  region, would save about one round trip each.
- **Recognising a stuck Nouveau index.** An index that stays at one pending
  change is reported only as `index_catch_up_timeout`; a dedicated stop reason,
  naming the likely lost CouchDB-Nouveau exchange, would save diagnosis time.
- **Excluding CHT's scheduled purge automatically.** The exclusion is
  configured by hand; reading the app's purge schedule, or detecting the purge
  in `_active_tasks`, would keep it right when the schedule changes. Since the
  restarts below, the exclusion is a requirement, not an option: state it as
  such in the operations guide the next time that guide is edited.
- **CHT API and Sentinel restarts under the combined load (observed).** On a
  real instance, the load balancer in front of CouchDB had no backend
  available for an instant (HTTP 503 "No server is available to handle this
  request"). The CHT API and CHT Sentinel both exited by design ("Error
  watching changes, restarting") and the orchestrator restarted them. CouchDB
  did not restart and logged no error. An API restart is a short interruption
  for users; a Sentinel restart silently cancels a weekly CHT purge in
  progress, which then writes neither a completion nor an error record. The
  load at that moment was CHT's weekly purge, in its tasks phase, plus this
  tool's batches, on undersized hardware.
- **Observed throughput.** On the same instance, undersized test hardware,
  the tool removed about 19,000 to 21,000 documents per hour of work while
  CHT's weekly purge was reading contacts, about 12,000 while it was purging
  tasks, and about 30,000 once it was no longer running. Orders of magnitude
  observed there, not targets.
- **Observed production throughput, to add to the documentation.** Orders of
  magnitude from one production instance, not targets. Runs last 50 minutes.

  | Target | Batch size | Pause | Forced updates | Documents purged |
  |---|---|---|---|---|
  | document, 9 indexes | 100 | 6 s | off | 22,000 per run-hour on average |
  | document, 9 indexes | 500 | 6 s | off | 63,000 to 86,000 per run |
  | document, 9 indexes | 500 | 6 s | on, `after_seconds` 5 | 109,000 per run |
  | document, 9 indexes | 500 | 2 s | on, `after_seconds` 1 | 40,000 in 80 batches (about 9.7 s per batch) |
  | info, 1 index | 500 | 2 s | not stated | 300,000 to 400,000 per run |

  During the nightly compaction window, one run of the document target waited
  the whole hour; the others purged 66,000 to 99,000.

## Project

- **Deployment-specific runbook.** `docs/runbooks/test-environment.md` names
  one organisation's project, Cloud SQL instance, CHT host and candidate
  bucket in a tracked file. Replace them by placeholders, or move the runbook
  out of the repository, before it is published.
- **Copyright notice.** Confirm the exact legal name of the copyright holder
  for `NOTICE`, `CITATION.cff` and `pyproject.toml`.
- Publish the package and add the repository URL to `CITATION.cff` and
  `pyproject.toml`.

## Done

- **Waiting only for compactions that progress.** Under a `wait` rule, a
  listed compaction without progress for `stalled_after_seconds` (600 by
  default), such as one CouchDB suspended when its compaction window closed,
  no longer holds batches; it is waited for again once it progresses.

## Questions to decide

- **Pacing instead of stopping.** Should a run that finds the application slow
  or the server busy (response time, Sentinel backlog, an index slow to catch
  up) wait and resume by itself, within its window and maximum duration,
  instead of stopping? A scheduled job would then pace itself; the open
  question is which conditions stay alarms that stop the run.
- **Archiving task documents.** After the reports, should task documents be
  purged too: tasks in a terminal state whose end date is more than 60 days
  ago, checked on the document at purge time? That needs an eligibility rule
  on a date stored in the document relative to the time of the purge, and a
  decision on which states count as terminal.
- **Naming.** "purge" is CHT's scheduled server-side purge, "_purge" is the
  CouchDB operation this tool runs, and "archiving" is the project. The
  command, the package and many identifiers still say "purge". Decide whether
  to rename, and to what, before the repository is published.
- **Detecting a CHT API restart during a run.** The health check measures
  response time; a one-second outage at the load balancer goes unnoticed, and
  the run that caused the restarts above went on. Decide how to detect one
  (a change in the start time or uptime the API reports, or a burst of 502
  and 503 answers), and what to do then: stop the run with a dedicated stop
  reason, and whether a person must clear it before the next run.
- **Batch results in records.** The run summary and the `run_stopped` event
  split batches by result; `status`, `report_runs` and the dashboard keep the
  total only. Decide whether to store the split with the run.
