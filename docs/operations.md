# Operations

## Before anything

- Take a backup of the database, or make sure a recent one exists and can be
  restored. A purge cannot be undone.
- Use a CouchDB admin account. `_purge` and the node endpoints require it.
- Keep the configuration, the candidate files and the audit records on a
  machine or database you control, readable by you only. They list document ids
  and the field values that made documents ineligible.
- With a CSV candidate file, do not edit or replace the file once a real purge
  has started. A changed file is refused (`candidate_source_changed`). To purge
  a different list, use a new job `name`, which starts a new audit log. With
  PostgreSQL, add candidates with `import-candidates` instead.

## Choosing where state lives

| | PostgreSQL | CSV + JSON Lines |
|---|---|---|
| Candidate list | Table, loaded with `import-candidates`, can grow. | A file that must not change. |
| Outcome per candidate | Purged, absent, skipped or pending, per target, queryable. | Derived from the audit log. |
| Related documents (`requires`) | Supported. | Not supported. |
| Run lock | In the database. | Lock file next to the audit log. |
| Audit | Tables and views, queryable with SQL. | One JSON object per line. |

PostgreSQL is the system of record for real purges. CSV and JSON Lines suit
development, small lists, and users without a database.

## Setting up PostgreSQL

1. Create a database and a role that owns it (or a schema in it). The tool
   creates and upgrades its own schema (`cht_purge` by default, set with
   `postgresql.schema`).
2. Put the connection string in the environment variable named by
   `postgresql.dsn_env`, for example
   `postgresql://purger:<password>@db.example.org:5432/purge?sslmode=require`.
   It is never printed. To keep the password out of the connection string, set
   `postgresql.password_env` and put the password in that variable instead.
3. `cht-purge migrate --config document.yaml` applies the schema migrations.
   Run it again after each upgrade of the tool; every other command refuses a
   schema that is not up to date.
4. `cht-purge import-candidates --config document.yaml --source <file, folder or gs:// prefix>`
   loads the list named by `candidates.list`: see
   [Importing candidates](#importing-candidates). Registering a target
   afterwards costs nothing, since every candidate without an outcome is
   pending.

If the connection to PostgreSQL drops during a run, the tool reconnects up to
`postgresql.reconnect_attempts` times, waiting `reconnect_delay_seconds`, then
twice as long each time. A batch in progress either completes its record or is
redone by the next run (its purged documents are then found missing and
recorded as absent). If every attempt fails, the run stops with
`records_unavailable`.

Partitions are processed in ascending text order (years, `2019-01` style
months and zero-padded numbers sort as expected).

## Importing candidates

`import-candidates` adds candidates to the list named by `candidates.list`. It
reads the files as a data warehouse exports them and is meant to be run again
until it reports everything loaded.

### Sources and formats

| `--source` | Reads |
|---|---|
| `candidates.csv`, `part-0.json` | That local file. |
| `export/` | Every file under that local folder, recursively, in name order; hidden files left out. |
| `gs://bucket/export/2018/part-0.json` | That Cloud Storage object. |
| `gs://bucket/export/` (or `gs://bucket/export`) | Every object under that prefix, recursively, in name order. A location naming an existing object reads that object only. |

A file is CSV (`.csv`) or JSON Lines (`.jsonl`, `.ndjson`, `.json`: one JSON
object per line), UTF-8, optionally gzip-compressed (`.gz` added to the name).
Files whose names say no format, such as `000000000000`, need the format in
the configuration. Empty files (0 bytes) are normal in warehouse exports:
they are skipped and counted. Blank lines are skipped.

Which field holds each part of a candidate is configuration; extra fields and
columns are ignored. For an export with lines such as
`{"uuid":"746f...","form":"home_visit","reported":"2018-01-01 02:57:37.52 UTC","reported_year":"2018"}`:

```yaml
candidates:
  type: postgresql
  list: old-reports
  import:
    format: auto              # auto (from each file name), csv or jsonl
    fields:
      id: uuid                # default id
      form: form              # default form; optional in the files
      partition: reported_year  # default partition; a string or an integer
```

Without an `import` section, a CSV header names `id`, `partition` and
optionally `form`, in any order.

### Loading rules

- **One file, one transaction.** A file is loaded whole or not at all.
- **A malformed line fails its file**, with the file name and line number
  (`gs://bucket/export/2019/part-3.json line 1204: not valid JSON`), and ends
  the import there. Files loaded before it stay loaded.
- **Known candidates are never changed.** A candidate already in the list
  with the same form and partition is counted as already known; a file that
  would change the form or partition of a known candidate, or that lists an id
  twice with different values, is refused as a whole.
- **Resumable.** A file already loaded, at the same location with the same
  size and checksum, is recognised and skipped. After a failure or an
  interruption, run the same command again: it resumes after the last loaded
  file. A file that changed at the same location is loaded again; its
  candidates already known are counted as such.
- **One import at a time per list.** A second import of the same list is
  refused while one runs.
- **A file costs its own rows, not the list.** The rows of a file are
  inserted first; only those the insert left alone, already known, are
  compared with the stored candidate, one primary-key lookup each. Partition
  sizes and counts come from the rows just inserted. No statement sorts or
  hashes the candidate table, so the import runs within a small
  `temp_file_limit` (about 1 GB on shared Cloud SQL instances) and `work_mem`,
  whatever the size of the list.
- **Expected total.** `--expected-total ROWS` compares ROWS with the rows of
  every non-empty file of the source, those loaded by earlier imports
  included: for example the `COUNT(*)` of the query that produced the export.
  A mismatch is reported as an error and the command exits `1`; what was
  loaded stays loaded. Rerun with the corrected export or total.

The summary at the end gives the files listed, loaded now, already loaded and
empty, then rows, new and already known candidates per partition and in total
over every file of the source:

```
source gs://bucket/export/ into list old-reports: 61 file(s), 52 loaded now, 3 already loaded, 6 empty skipped
loaded now: rows 21843112, new candidates 21843112, already known 0
every file of the source, per partition:
  2018: rows 4120387, new 4120387, already known 0
  ...
  total: rows 25512334, new 25512334, already known 0
expected total 25512334: matches
```

With `--log-format json`, each file is a `candidate_file` event and the end an
`import_finished` event with the result (`loaded`, `matched`, `mismatch`), the
counts per partition and the exit code.

Every import run is recorded, with what it read and how it ended:

```sql
SET search_path TO cht_purge;
SELECT id, source, started_at, finished_at, files_listed, files_empty, files_earlier,
       files_loaded, source_rows, expected_rows, result, failure
FROM candidate_import_run WHERE list = 'old-reports' ORDER BY id DESC;
SELECT i.source, p.partition, p.rows_read, p.rows_inserted, p.rows_unchanged
FROM candidate_import i JOIN candidate_import_partition p ON p.import_id = i.id
WHERE i.run_id = 12 ORDER BY i.source, p.partition;
```

Memory use does not depend on the size of the files. Time per row grows only
as the candidate table's indexes outgrow the database server's memory: each
new candidate is one insertion at a random place in two indexes. Measured with
files of 150,000 JSON Lines rows on PostgreSQL 14 in a container:

| Candidates already stored | Database container | Rows per second |
|---|---|---|
| none | unconstrained laptop | about 25,000 |
| 5 million | unconstrained laptop | 16,000 to 18,500 |
| 5 million | 1 CPU, 1 GB of memory | 5,200 to 7,300 |

A database server with little memory, a slow disk or a distant client is
slower. A long import can be stopped and run again at any time; it resumes
after the last loaded file.

#### After a failed file

A file that fails leaves nothing behind: its transaction is rolled back, with
its staging table and temporary files. The import run is recorded with result
`failed` and the error. Running the same command again skips the files already
loaded, recognised by location, size and checksum, and loads the failed file
from its first row. No migration or clean-up is needed.

### From a workstation

```sh
pip install -e '.[postgresql,gcs]'
gcloud auth application-default login      # Cloud Storage reads use these credentials
# reach the database, for Cloud SQL through the Auth Proxy (see "Deploying on Google Cloud")
cht-purge migrate --config target.yaml
cht-purge import-candidates --config target.yaml \
  --source gs://my-bucket/export/ --expected-total 25512334
```

Your Google account needs read access to the bucket (`roles/storage.objectViewer`).

### As a Cloud Run Job execution

The image includes the Cloud Storage client. Give the job's service account
read access to the bucket, once (the bucket may belong to another project):

```sh
gcloud storage buckets add-iam-policy-binding gs://my-bucket \
  --member serviceAccount:cht-purge-job@$P.iam.gserviceaccount.com \
  --role roles/storage.objectViewer
```

Then run the job once with other arguments:

```sh
gcloud run jobs execute cht-purge-example --region $R --project $P --wait \
  --args=import-candidates,--config,/config/target.yaml,--log-format,json,--source,gs://my-bucket/export/,--expected-total,25512334
```

The field names come from the target configuration the job mounts: publish
an `import` section with `release.sh <env> --config-only` before. The
execution must fit in the job's task timeout (`TASK_TIMEOUT`); if it does not,
run it again: it resumes after the last loaded file. A failed execution
(malformed line, refused file, mismatch) shows as failed on the platform; the
`error` and `import_finished` events in the logs say why.

## Related documents

Some documents have companions in another database, such as `<id>-info` in
`medic-sentinel`. Purge them with a second target on the same list. The
simplest is one file holding both, with a `targets` list in place of
`target`, `eligibility` and `indexes` (`config/example-targets.yaml`):

```yaml
targets:
  - name: document
    database: medic
    eligibility: {rules: [...]}
    indexes: {views: [medic]}
  - name: info
    database: medic-sentinel
    document_id_template: "{candidate_id}-info"
    requires: document
    eligibility: {rules: [{field: type, equals: info}]}
    indexes: {views: [sentinel]}
```

Every other section is shared. Commands that work on a target take
`--target document` or `--target info` (`validate`, `plan`, `status`,
`health`, `run`, `verify`); `check-config`, `migrate`, `grant-reporting` and
`import-candidates` work on the shared part and need none. A target may only
require one listed before it. One file also means one Cloud Run job and one
configuration secret for both targets (see `JOB_TARGET` below). A second file
per target, as in `config/example-related.yaml`, works too, but on Cloud Run
needs a second environment with its own database. A
candidate's related document is processed only once its own document is
recorded as purged or absent. If its own document was skipped, the related
document is recorded as skipped with the reason
`document skipped by target 'document'`, without being fetched. Run the `document` target first (its first run
registers it); the `info` target can then follow, in a later run or in
parallel.

## Running a pilot

Run the whole sequence on a test instance first, then on production with a
handful of batches, and only then at larger scale.

1. **Validate.** `cht-purge validate --config target.yaml` checks the
   configuration, that the credential variables are set, and the candidates
   (partition sizes, pending counts). No request is sent to CHT.
2. **Look.** `cht-purge plan --config target.yaml` shows progress and the ids of
   the next batch. No request is sent to CHT.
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
7. **Steady state.** Configure operating windows (below), then run with
   `--max-batches unlimited` and follow with `cht-purge status`.

### Batches larger than 100

Index catch-up barely depends on the batch size, so larger batches spread its
cost over more documents. CouchDB accepts at most 100 document ids and 1000
revisions per `_purge` request by default (`[purge] max_document_id_number`
and `max_revisions_number`). The tool never changes a server setting.

At the start of every run, dry runs included, the tool reads both settings on
every cluster node through `GET /_node/{node}/_config/purge/{key}` and keeps the
lowest values. A key that is not set has CouchDB's default. If the largest batch
size configured (the default pace or any window) exceeds the id limit, the run
stops before any batch with `batch_size_over_server_limit`. A batch whose
revisions exceed the revision limit is sent as several consecutive purge
requests, never at once. The limits found are printed in the run summary
(`server purge limits: ...`) and in the `server_purge_limits` field of the
`run_stopped` event. If they cannot be read, typically because the account is
not a server administrator, they show as `unknown` and the run goes on: a
request the server refuses then stops the run with `purge_failed`, purging
nothing of that batch.

To raise the limit, a server administrator sets it on **every node**, for
example to 500:

```sh
for node in $(curl -s -u "$ADMIN" "$COUCH/_membership" | jq -r '.cluster_nodes[]'); do
  curl -s -u "$ADMIN" -X PUT "$COUCH/_node/$node/_config/purge/max_document_id_number" -d '"500"'
done
```

On CHT deployments, `_node/.../_config` is reached through the CHT API with an
administrator account; on Kubernetes the value is better set in the CouchDB
configuration (`local.ini` or the chart's values) so it survives a restart.
Keep `max_revisions_number` at least twice the batch size, or batches are split.

What to watch when raising it:

- **Request time.** One request does more work. Purge latency is in each batch
  line; it must stay well below the request timeout
  (`instance.request_timeout_seconds`), or a purge that completed may be
  reported as failed (it is then recorded as absent on the next run).
- **Index catch-up** per batch, and whether it grows with the size.
- **Application response time and the Sentinel backlog** during batches.
- **Purge history.** Every purged document adds one entry to the database's
  purge history, which keeps `_purged_infos_limit` entries (1000 by default).
  An index that falls further behind than that must be rebuilt from scratch.
  Indexes are caught up before each purge, so one batch is the most they fall
  behind: keep the batch size well below `_purged_infos_limit`, and watch for
  `index_rebuild_alarm`. The tool does not read `_purged_infos_limit`.

Increase in steps (100, 200, 500), with a few batches at each step.

Fetching the revisions of a large batch one document per request would
dominate a batch. By default (`instance.fetch_revisions: auto`) they are fetched
with `POST /{db}/_bulk_get`, 100 documents per request, several requests in
parallel up to the window's `fetch_concurrency`. **This call has not been tried
through the CHT proxy on a real instance.** If the first bulk request of a run is
refused (an HTTP error other than an outage, or a body outside the CouchDB
contract), the run falls back to one `GET /{db}/{id}?open_revs=all` per
document, the method already tried on a real instance. An outage that outlasts
the retries never causes the fallback. Set `fetch_revisions: per_document` to
skip the attempt, or `bulk` to make a refusal stop the run.

### Reading a run's times

Each batch line ends with its total duration and its phases; the run summary
gives the start, the end, the wall-clock time and how it was spent:

```
5 batch(es) (4 purged, 1 stopped before purging), 446 document(s) purged, 1 retries
server purge limits: 100 document ids, 1000 revisions per request
started 2026-03-07T09:00:00+00:00, ended 2026-03-07T09:03:32+00:00, wall-clock 3m32s
time: fetch 20.1s (9%), purge 7.5s (4%), index catch-up 95.0s (45%), pause 40.0s (19%), state recording 3.0s (1%), health checks 46.0s (22%), other 0.4s (0%)
rate: 7574 documents/h, 84.9 batches/h
```

The batches are split by result: *purged* (the batch purged at least one
document, even if the run stopped after it), *nothing to purge* (no candidate
was eligible), *dry run*, *stopped before purging* (the run stopped during the
batch before its purge was sent, for example on a failed index read; nothing
was purged and its candidates stay pending), and *purge failed* (the purge was
sent and nothing was confirmed). The `run_stopped` event carries the same split
as `batch_results`. `status` and `report_runs` keep the total only.

The phases add up to the wall-clock time. *State recording* is every write
and read of run state (outcomes, batch records, the next candidates); *health
checks* are the checks before the first batch and after each batch, the size
readings at the start and end of the run, and reading the running tasks under a
`wait` compaction policy; *waiting* is time outside an operating window or
waiting for a compaction to end; *other* is what no phase covers. The counts include every batch that purged documents,
also a batch that ended in an alarm or whose record could not be written. The
same figures are stored with the run (`report_runs`) and shown by `status`.

**Transient failures.** Read requests (fetching revisions, index and health
probes, database info, existence checks) are retried after a connection error,
a timeout or HTTP 500, 502, 503 or 504, with waits doubling from
`instance.retries.first_delay_seconds`, at most `max_attempts` attempts and
`max_wait_seconds` of waiting per request. Each retry is logged (a `retry`
event in JSON) and counted in the batch line, the summary and the records. A
failure that outlasts them stops the run with `unexpected_response`. A purge
request is never retried: a purge that timed out may have been applied, and
sending it again would make the server report it as not purged. Such a batch
stops with `purge_failed`; the next run finds its documents gone and records
them as absent.

**Index catch-up polling.** While waiting for the indexes, the tool polls every
watched index at once, first after `indexes.first_poll_interval_seconds` (0.5),
then 1.5 times later each time (`poll_backoff`), never more than
`poll_interval_seconds` (5) apart. A wait therefore ends soon after the indexes
catch up, while a long catch-up is polled no more than every 5 seconds.

The summary gives the median and the longest wait of a batch, and how many
batches waited more than 30 seconds:

```
index catch-up per batch: median 7.0s, longest 63.4s, 6 batch(es) over 30s
```

A wait covers both polls of a batch, before and after its purge. The
`run_stopped` event has the same figures as `catch_up_wait`. In each batch
record, every index of `catch_up` has the lag the first poll found
(`initial_pending_changes`, `initial_purge_seq_behind`) besides the last one.
An index that starts with `initial_purge_seq_behind` above 0 and stays there
for about a minute, on batches that otherwise take seconds, is waiting for
CouchDB to start its update, not being updated: see the next section.

### Forcing index updates

CouchDB updates indexes in the background, and puts the update of a whole shard
off for 60 seconds when it cannot start one of that shard's updates at once: for
example when one is still running as a new change arrives, or ran a few seconds
ago on a busy node. Until then, a small index waits as long as a large one. A
query makes CouchDB update the index at once. With forced updates, the tool sends
that query for the indexes still behind, instead of only waiting:

```yaml
indexes:
  forced_update:
    enabled: true      # default false
```

`run --forced-index-update` and `run --no-forced-index-update` replace
`indexes.forced_update.enabled` for one run; `verify --repair` follows the
configuration. Every run says what applies when it starts:

```
pace for this run: batch size 500, pause 6s, fetch concurrency 8
forced index updates for this run: on (after 5s, 2 at once, 20s each, at most 5 per index and wait)
```

| Setting | Default | Meaning |
|---|---|---|
| `after_seconds` | 5 | Time CouchDB is given to do it alone. The first poll after it forces. Must be less than `catch_up_timeout_seconds`. |
| `concurrency` | 2 | Indexes updated at once (1 to 16), the most behind first. |
| `timeout_seconds` | 20 | Longest wait for one update, never beyond the end of the wait itself. |
| `max_attempts` | 5 | Forced updates per index in each wait. |
| `max_pending_changes` | 5000 | An index with more pending changes is not forced. |

**What is sent.** For a view index, a query of one view of the design document
(`_view/{view}?limit=0&reduce=false&update=true`), which updates all of its views;
the view's name is read from the design document once per run. For a Nouveau
index, a search (`_nouveau/{index}?q=*:*&limit=1&update=true`). The account needs
to read design documents and query views. These requests are never retried.

**What does not change.** Only polling says that an index has caught up, so no
batch starts while an index is behind, and `catch_up_timeout_seconds` still
applies. `index_rebuild_alarm` is checked before anything is forced. An index
that falls behind again, because the application wrote meanwhile, is forced
again after the next poll. A dry run never forces. With the feature off, the
tool sends exactly the requests of a plain wait.

**When the tool goes back to plain waiting.** A forced update that fails or
times out is recorded and never fails the batch. The server may still finish an
update that timed out.

| Case | Effect |
|---|---|
| 3 failures or timeouts in a row | No index is forced again in this run. |
| HTTP 401, 403 or 404, or a design document without views | That index is not forced again in this run. |
| `max_attempts` reached | That index is not forced again in this wait. |
| More than `max_pending_changes` pending | That index is not forced while so far behind. |
| The view index is being compacted | It is not forced meanwhile. CouchDB does not report this for Nouveau. |

**Where it shows.** A batch line has `view:medic 7.1s (forced 1, updated)`. In the
batch record, each index has `forced_attempts`, `forced_seconds`, `forced_result`
(`updated`, `timed_out`, `failed`) and `forced_detail`, over both waits of the
batch. The summary ends with `forced index updates: 14 in 7 batch(es), 0 timed
out`, and says if forcing was given up or refused; the `run_stopped` event has the
same as `forced_updates`.

**Load.** CouchDB would do the same indexing later. Forcing does it sooner, beside
the application's own queries, so watch the application's response time and raise
`concurrency` only with care.

#### Comparing runs with and without

Compare 20 batches of each, on the same target and partition, at the same pace and
a similar time of day, outside CHT's scheduled purge and compactions:

```sh
RUN="cht-purge run --config target.yaml --execute --confirm-host cht.example.org \
  --max-batches 20 --batch-size 500 --pause-seconds 6"
$RUN --no-forced-index-update
$RUN --forced-index-update
```

These are real purges: each run removes its own 20 batches. From the two
summaries (or `run_stopped` events), compare:

1. the batches over 30 s and the longest wait: the effect looked for;
2. the median wait, and documents per hour;
3. timeouts, refusals, and whether forcing was given up;
4. the application's response time in the batch lines, which must not grow.

If the first run has no long wait, the comparison only shows that forcing does no
harm. An instance without users may never show one; a shorter pause makes them
more likely. Repeat the pair in the other order before deciding, since 20 batches
are few.

### Limiting a run to some partitions

`--up-to-partition P` keeps `run` and `plan` within the partitions up to and
including `P`, in partition order: the text order of the partition keys, the
order in which candidates are handed out. For years, `--up-to-partition 2016`
covers every year before 2017. Give the key exactly as the partitions are
named: with monthly keys such as `2016-01`, the limit `2016` admits no month of
2016, and `2016-12` admits them all.

```sh
cht-purge plan --config target.yaml --up-to-partition 2016
cht-purge run  --config target.yaml --up-to-partition 2016 --max-batches unlimited
```

`plan` shows the next batch within the limit, or `nothing left to purge up to
partition 2016: the next pending candidate is in partition 2017`. A run never
starts a batch in a partition beyond the limit: when nothing is left within it,
the run stops with `partition_limit_reached`, a normal end (exit code `0`, run
end `stopped`). A run that has nothing left at all stops with
`candidates_exhausted`, as without a limit. The scheduled job takes the same
limit from the constant `UP_TO_PARTITION`.

### Pace for one execution

`--batch-size`, `--pause-seconds` and `--fetch-concurrency` set the pace of one
execution of `run`, for example to try larger batches during a pilot without
publishing a new configuration:

```sh
cht-purge run --config target.yaml --execute --confirm-host cht.example.org \
  --max-batches 10 --batch-size 500 --pause-seconds 0 --fetch-concurrency 16
```

Each option replaces that value in the default pace and in every window's pace,
for that run only; values not given keep the configuration's. The target
configuration stays the default and is what a scheduled job uses. The limits
are those of the configuration (batch size 1 to 1000, pause 0 or more, fetch
concurrency 1 to 32); a value outside them stops the command before it contacts
anything. No option weakens a check: the server's purge limit is still read at
the start of the run (`batch_size_over_server_limit`), the health thresholds,
the operating windows and the compaction policy still apply, and `--execute`
still needs `--confirm-host`.

The values actually used are stored with each batch and with the run, and
shown in the run summary and by `status`:

```
pace for this run: batch size 500, pause 0s, fetch concurrency 16
...
pace used: batch size 500, pause 0s, fetch concurrency 16 (given for this run: batch size, pause, fetch concurrency)
```

The first line is printed at the start of every run, with or without options,
followed by one line for each window whose pace differs. A run that crossed windows with different paces lists one `pace used` line per
pace. In PostgreSQL, `report_batch_timing` has the pace of every batch, and
`report_runs` the paces of a run (`paces`) and the options given
(`option_batch_size`, `option_pause_seconds`, `option_fetch_concurrency`, NULL
when not given).

### Compactions during a run

CouchDB compacts databases and view indexes by itself (its compaction daemon),
shard after shard. A small index compacts in seconds; a large one can take
hours. A compaction is not a rebuild: the index stays usable and up to date,
and the server log shows `Compaction started for db: ... idx: _design/...`, not
an index reset. The tool reads every task in `_active_tasks` and only
`indexer` and `search_indexer` tasks (an index being built or updated) can
raise `index_rebuild_alarm`. `view_compaction`, `database_compaction`,
`replication` and task types it does not know are shown as observed (the
`health` command lists them all) and never treated as a rebuild.

Compactions of the target database, or of one of its indexes, seen during a run
are recorded: kind, shard, design document, when first and last seen, and the
latest phase and progress. They show:

- at the end of each batch line, for compactions running when the batch's
  health was taken: `| compacting index medic _design/medic-client 0%`;
- in the run summary and in `status`, one line per compaction:

  ```
  compactions seen: 1
    index compaction of _design/medic-client on shards/e0000000-ffffffff/medic.1700000000, phase ids, 347604/55988339 (0%), seen 2026-03-07T09:00:00+00:00 to 2026-03-07T09:41:12+00:00
  ```

  A compaction a `wait` rule ignored as stalled (see below) ends its line with
  `, ignored as stalled after 7200s without progress`;

- in the `run_stopped` event (`compactions`) and in `report_compactions`.

The `compaction` section of the configuration decides what a run does while a
compaction of the target database runs, separately for index and database
compactions:

```yaml
compaction:
  index:    {action: continue, max_wait_seconds: 3600}
  database: {action: wait, max_wait_seconds: 7200}
  poll_interval_seconds: 30
  clear_readings: 3
  stalled_after_seconds: 600
```

- `continue` (the default): keep purging next to it. The health thresholds keep
  protecting the server: a compaction that slows the application stops the run
  with `application_slow`, as any other load would.
- `wait`: start no batch while one runs. Before each batch the run reads
  `_active_tasks`; while a compaction of that kind runs on the target database
  it logs one `compaction_wait` event, waits, and reads the tasks again every
  `poll_interval_seconds`. When the wait ends it logs one
  `compaction_wait_ended` event and checks health before the next batch. The
  wait ends after `clear_readings` readings in a row without such a compaction
  (3 by default), so no batch slips in between two shards. If the tasks cannot
  be read for now (connection error, timeout or HTTP 5xx after every retry),
  the compaction counts as still running; any other bad answer stops the run
  with `unexpected_response`. A batch already started always completes. A wait
  longer than `max_wait_seconds` stops the run with `compaction_wait_exceeded`,
  a normal end (exit code `0`, run end `stopped`); a window that closes or the
  run's maximum duration end a wait the usual way. Time spent waiting counts as
  *waiting* in the run's times. A stalled compaction is not waited for (below).

Compactions of other databases, for example `medic-sentinel` while purging
`medic`, are shown but never make a run wait.

#### Stalled compactions

CouchDB's automatic compaction (smoosh) can be limited to a window, for
example the night, with `strict_window = true`. When the window closes, CouchDB
*suspends* the compactions still running instead of ending them. A suspended
compaction stays listed in `_active_tasks`, with its progress and its
`updated_on` frozen, and the database keeps reporting `compact_running: true`,
until the window opens again. A `wait` rule that waited for such a task would
hold every run of the day and purge nothing.

Under a `wait` rule, a listed compaction is therefore *stalled*, and not
waited for, once it has shown no progress for `stalled_after_seconds` (600 by
default; it must be greater than 0). The setting applies to index and database
compactions, and does nothing under `continue`. A stalled compaction that
progresses again is waited for again from the next reading. A reading that
shows only stalled compactions counts as clear, so a wait under way still
needs `clear_readings` such readings in a row to end. Tasks that cannot be read
still count as a compaction running. The tool reads `_active_tasks` only, never
`compact_running`, so a database that reports `compact_running: true` with only
stalled tasks listed counts as not compacting.

How the time without progress is measured:

- **The server's clock (preferred).** Each task's `updated_on` (when it last
  reported progress) is compared with the `Date` header of the same
  `_active_tasks` answer. Both are on the server's clock, so a clock difference
  between the tool and the server cannot matter, and one reading is enough: a
  run that starts long after the window closed goes on at once.
- **Successive readings (fallback).** If the answer has no readable `Date`
  header, or a task no `updated_on`, a task is stalled once its `updated_on`,
  phase, `changes_done` and progress have not changed between the run's
  readings for `stalled_after_seconds`. This takes that long to decide after
  the run first sees the task, and starts again when the task disappears
  from a reading.

The event `compaction_stalled` (NOTICE) is logged when a check first ignores a
compaction, and again if it stalls once more after progressing:

```
ignoring a stalled compaction: index compaction of _design/medic-client on shards/e0000000-ffffffff/medic.1700000000, phase ids, 347604/55988339 (0%), no progress for 7200s
```

Its `compactions` list gives each task's `type`, `database`,
`design_document`, `phase`, `progress`, `changes_done`, `total_changes`,
`updated_on`, `stalled_seconds` and `measured_by` (`server` or `readings`). The
`compaction_wait` and `compaction_wait_ended` events carry the same list in a
`stalled` field, for the compactions the wait ignored. The run summary, the
`run_stopped` event and `report_compactions` keep, for each compaction ignored,
the longest time without progress it was seen with (`stalled_seconds`).

**Known limit.** A compaction phase that reports progress rarely, less often
than `stalled_after_seconds`, is taken as stalled during that phase. The only
consequence is that batches go on during it, as under `continue`; the health
thresholds still apply. If the logs show `compaction_stalled` events for a
compaction that then moves again, raise `stalled_after_seconds`, for example
to 1800, in the `compaction` section.

### Sizes and space given back

Each run reads, once at its start and once at its end, the sizes of the target
database (file and live data, from `_dbs_info`) and of each watched index (file
size; live data for view indexes, which Nouveau does not report). The run
summary and `status` show how each changed:

```
space at the end against the start:
  database:medic: file 412 GB (+0 B), live data 268 GB (-38.2 MB)
  view:medic: file 30.1 GB (+0 B), live data 21.0 GB (-1.20 MB)
  nouveau:medic/contacts_by_freetext: file 9.02 GB (-2.10 MB)
```

A purge lowers the live data at once; the file only shrinks when the database
or the index is compacted. *File minus live data* is what a compaction can give
back. The readings are stored with the run (`report_sizes`, one row per object
and reading; `report_space_reclaimed`, one row per object and run) and charted
in the dashboard row "How much space came back". A size that cannot be read is
left unknown; it never stops a run.

`Ctrl+C` is safe at any time: the run is recorded as `interrupted`. A batch
interrupted before its outcomes were recorded is redone by the next run;
documents it had already purged are then found missing and recorded as absent,
never purged again.

## Operating windows

Set `schedule` in the configuration to limit purging to quiet hours, with a
pace per window (see `config/example.yaml`). No batch starts outside a window. A
batch running when its window closes finishes, index catch-up included, and the
run stops with `window_closed`, which is a normal end, not an alert.
`schedule.max_run_minutes` bounds a run, waiting time included
(`max_duration_reached`).

Two ways to run:

- **With an external scheduler** (cron, a systemd timer): start a run at the
  opening of each window with the default `--when-closed stop`. It ends by
  itself when the window closes. A run started outside any window ends at
  once, so a scheduler that fires a little early or late is harmless. Example
  crontab line for a window opening at 20:00 on weekdays:

  ```cron
  0 20 * * 1-5  cd /srv/purge && set -a && . ./.env && set +a && cht-purge run --config document.yaml --execute --confirm-host cht.example.org --max-batches unlimited >> purge.log 2>&1
  ```

  The run lock makes overlapping starts safe: a second run of the same target
  is refused.
- **As a long-lived process**: `--when-closed wait` keeps the run alive; it
  sleeps outside windows, checks health again when the next window opens, and
  resumes by itself. Run it under a supervisor (systemd service, tmux).
- **On Google Cloud**: Cloud Scheduler starts a Cloud Run Job, with either mode
  (`WHEN_CLOSED` in `config/<env>.env`). See below.

`cht-purge status` shows whether a window is open, when it closes, or when the
next one opens.

### Keeping clear of CHT's scheduled purge

CHT runs its own purge on the server on a schedule (the `purge` settings of the
app, run by Sentinel), typically once a week at night. On a large instance it
can occupy CouchDB for many hours: on one pilot instance it started on Saturday
at 22:00 and kept the server busy for about 14 hours. Close the windows for
that period, with a margin:

```yaml
schedule:
  exclusions:
    - days: [sat]
      hours: "22:00-14:00"   # Saturday 22:00 to Sunday 14:00
```

The reasons: both purges together load the server twice, CHT's purge writes to
the same databases and makes index catch-up slower and less predictable, and
timings taken meanwhile mislead the tuning of batch size and pause. Find the
schedule in the app settings (`purge.cron` or `purge.text_expression`) and its
real duration in the Sentinel logs or `_active_tasks`, and exclude that.

## Choosing watched indexes

Watch every design document of the target database whose views the
application uses, and every Nouveau index on it. List the design documents with
`GET /{db}/_design_docs`. Each view index is shared by all views of one design
document, so a design document is watched once.

Indexes are kept up to date in the background by CouchDB. The tool only reads
their state, unless [forced index updates](#forcing-index-updates) are on: it then
queries the ones that stay behind.

## Deploying on Google Cloud

The tool runs as a Cloud Run Job started by Cloud Scheduler, with PostgreSQL on
Cloud SQL and everything secret in Secret Manager. `release.sh` does each
release; the one-time setup below is yours.
[`runbooks/test-environment.md`](runbooks/test-environment.md) is a complete
worked example, from an empty project to a first pilot with two targets.

### One-time setup

Replace the example names with yours; they go into `config/<env>.env`.

```sh
P=my-project R=europe-west1
gcloud services enable run.googleapis.com cloudscheduler.googleapis.com \
  cloudbuild.googleapis.com artifactregistry.googleapis.com \
  secretmanager.googleapis.com sqladmin.googleapis.com --project $P

gcloud artifacts repositories create cht-purge --repository-format docker \
  --location $R --project $P

# PostgreSQL: an instance, a database and a user (choose the tier you need).
gcloud sql instances create cht-purge --database-version POSTGRES_16 \
  --region $R --tier db-g1-small --project $P
gcloud sql databases create cht_purge --instance cht-purge --project $P
gcloud sql users create cht_purge --instance cht-purge --project $P --prompt-for-password

# Service accounts: one for the job, one for the scheduler.
gcloud iam service-accounts create cht-purge-job --project $P
gcloud iam service-accounts create cht-purge-scheduler --project $P
gcloud projects add-iam-policy-binding $P --role roles/cloudsql.client \
  --member serviceAccount:cht-purge-job@$P.iam.gserviceaccount.com

# Secrets: created empty, values added from your terminal (never from a file in the repo).
for s in couch-username couch-password database-password config; do
  gcloud secrets create cht-purge-example-$s --project $P
  gcloud secrets add-iam-policy-binding cht-purge-example-$s --project $P \
    --role roles/secretmanager.secretAccessor \
    --member serviceAccount:cht-purge-job@$P.iam.gserviceaccount.com
done
read -rsp 'CouchDB user: ' v && printf %s "$v" | gcloud secrets versions add cht-purge-example-couch-username --data-file=- --project $P
read -rsp 'CouchDB password: ' v && printf %s "$v" | gcloud secrets versions add cht-purge-example-couch-password --data-file=- --project $P
read -rsp 'Database password: ' v && printf %s "$v" | gcloud secrets versions add cht-purge-example-database-password --data-file=- --project $P
```

After the first release with `SCHEDULER_STATE=enabled` (the one that creates the
schedule), allow the scheduler to start the job:

```sh
gcloud run jobs add-iam-policy-binding cht-purge-example --region $R --project $P \
  --role roles/run.invoker \
  --member serviceAccount:cht-purge-scheduler@$P.iam.gserviceaccount.com
```

The account running `release.sh` needs to submit builds, push to the
repository, deploy Cloud Run jobs, act as the job's service account, add
secret versions and manage Cloud Scheduler jobs.

### Target configuration on Cloud Run

Write the target YAML as for a local run, with:

```yaml
instance:
  credentials:
    username_env: CHT_PURGE_USERNAME        # = COUCH_USERNAME_ENV
    password_env: CHT_PURGE_PASSWORD        # = COUCH_PASSWORD_ENV
postgresql:
  dsn_env: CHT_PURGE_DATABASE_URL           # = DATABASE_URL_ENV
  password_env: CHT_PURGE_DATABASE_PASSWORD # = DATABASE_PASSWORD_ENV
candidates:
  type: postgresql
```

The job has no local disk to keep records on, so it needs the PostgreSQL
candidate source and audit log. `release.sh` uploads the file named by
`TARGET_CONFIG_FILE` as a new version of `TARGET_CONFIG_SECRET`, mounts that
version at `/config/target.yaml` and sets `DATABASE_URL_ENV` to
`host=/cloudsql/<connection name> dbname=<DATABASE_NAME> user=<DATABASE_USER>`.
Changing the configuration, windows included, never needs a new image: see
[Publishing a configuration change](#publishing-a-configuration-change).

### Constants and release

Copy `config/example.env` to `config/<env>.env` (git-ignored) and fill in every
key; each is explained in the example. For production, start from
`config/example-production.env`, which shows what differs. Then:

```sh
./release.sh test
```

Before any call to Google Cloud, it refuses to start:

- if a constant is missing, unknown or invalid;
- if the target configuration is invalid (checked locally with
  `cht-purge check-config`, so the tool must be installed where you run
  `release.sh`);
- if `CONFIRM_HOST` is set and differs from the host of the target
  configuration;
- if the target configuration holds several targets and `JOB_TARGET` does not
  name one of them (with a single target, `JOB_TARGET` may stay empty);
- if another `config/*.env` names the same job, scheduler job, secret or
  database in the same project (`example*.env` files are ignored);
- in a production environment (`PRODUCTION=true`), without `--image`;
- when building, if the working tree has uncommitted changes (set `IMAGE_TAG`
  to override).

It then checks that the secrets exist, and:

1. builds the image on Cloud Build, tagged with the commit, and reads its
   digest from the registry; or, with `--image`, checks that the given image
   exists with exactly that digest and builds nothing;
2. uploads the target configuration as a new secret version;
3. deploys the job by digest: one task, no retries, `TASK_TIMEOUT`, the Cloud
   SQL connection, secrets as environment variables and the configuration as a
   file, and the run arguments (`PURGE_MODE`, `MAX_BATCHES`, `WHEN_CLOSED`,
   `--target JOB_TARGET` and `--up-to-partition UP_TO_PARTITION` when set);
4. writes the Cloud Scheduler job (`SCHEDULE`, `SCHEDULE_TIME_ZONE`) so that it
   never fires in another state than `SCHEDULER_STATE`: when `enabled`, it is
   created or updated, then resumed; when `paused`, an existing schedule is
   paused first and then updated, and a schedule that does not exist yet is not
   created at all (Cloud Scheduler cannot create one paused);
5. applies the schema migrations (`migrate`);
6. smoke checks with `validate` and `health`, both read-only, once per target
   of the configuration;
7. prints the deployed image digest and appends a line to `releases/<env>.log`
   (git-ignored): time, action, job, image digest, configuration version,
   purge mode and commit.

With `PURGE_MODE=dry-run` (the default), scheduled runs never purge. Real
purging needs `PURGE_MODE=execute` and `CONFIRM_HOST` equal to the instance
host name; the job then runs with `--execute --confirm-host <host>`.

### Publishing a configuration change

Operating windows, pace, thresholds and eligibility rules live in the target
configuration. To change them, edit the YAML named by `TARGET_CONFIG_FILE` and:

```sh
./release.sh test --config-only
```

It validates the file locally, checks the confirmed host against it, uploads it
as a new version of `TARGET_CONFIG_SECRET`, points the existing job at that
version (`gcloud run jobs update --update-secrets`), refreshes the job's run
arguments from the constants (`PURGE_MODE`, `MAX_BATCHES`, `WHEN_CLOSED`,
`JOB_TARGET`, `UP_TO_PARTITION`), and runs the `validate` and `health` smoke
check. Nothing is built or redeployed, and the schedule and the image stay as
they are. The job must already exist. The
change applies from the next execution; a run in progress keeps the
configuration it started with. The record in `releases/<env>.log` names the
image the job is running.

So moving a limited job on to the next partitions is a change of
`UP_TO_PARTITION` and a configuration-only release. Other changes to
`config/<env>.env` (schedule, resources, image settings) need a full release.

### Promoting an image from test to production

Build once in test, check it there, then deploy the very same image to
production by digest:

```sh
./release.sh test                                   # builds; prints "deployed image ...@sha256:<digest>"
# ...dry runs and real batches on the test instance...
tail -n 1 releases/test.log                         # the tested image digest
./release.sh production --image europe-west1-docker.pkg.dev/my-project/cht-purge/cht-purge@sha256:<digest>
```

`--image` accepts `<repository>/<name>@sha256:<digest>`, or `sha256:<digest>`
alone for an image in the environment's own `ARTIFACT_REPOSITORY`. A tag is
refused: only a digest names one image for sure. Production refuses to build
from source, so every production image has been through test first.

When test and production are separate projects, production pulls from the
test repository. Allow it once:

```sh
PROD_NUMBER=$(gcloud projects describe my-production-project --format 'value(projectNumber)')
gcloud artifacts repositories add-iam-policy-binding cht-purge \
  --location europe-west1 --project my-project --role roles/artifactregistry.reader \
  --member serviceAccount:service-$PROD_NUMBER@serverless-robot-prod.iam.gserviceaccount.com
```

The account running `release.sh` also needs read access to that repository, to
check the digest.

A production environment ships paused and in dry run
(`config/example-production.env`). A sensible first production sequence:
promote the image, start single dry runs by hand (below), read them, switch to
`PURGE_MODE=execute` with `CONFIRM_HOST`, promote the same digest again, start
one real batch by hand, and only then set `SCHEDULER_STATE=enabled`.

### Bringing up a second environment

A second environment, typically production next to test, is a twin of the first
with its own names. `release.sh` takes any environment name: `./release.sh prod`
reads `config/prod.env`.

1. **Constants.** Copy the first environment's `.env` file. Give the new one its
   own job, scheduler job, service accounts, four secrets, database and database
   user; `release.sh` refuses a job, scheduler job, secret or database shared
   with another file in `config/`. The project, the image repository and the
   Cloud SQL instance may be shared. Start with `PURGE_MODE=dry-run`,
   `SCHEDULER_STATE=paused` and a low `UP_TO_PARTITION`; set `PRODUCTION=true`
   for production.
2. **Target configuration.** Copy the first environment's YAML, change
   `instance`, then review what depends on the instance rather than on the tool:
   watched indexes, thresholds, operating windows and the exclusion covering
   CHT's scheduled purge. Check it with `cht-purge check-config`, and compare
   both pairs of files with `diff`: only intended differences should remain.
3. **Cloud resources.** Repeat the one-time setup for the new names, including
   read access to the candidate bucket. On a shared Cloud SQL instance, check
   its free disk space first: each environment holds its own full candidate list.
4. **Release** the image tested in the first environment, by digest, then allow
   the scheduler's service account to start the new job.
5. **Import** the candidates. Outcomes are not shared between environments. Make
   sure the list was exported from this instance, or from one with the same
   document ids.
6. **Pilot** as in [Running a pilot](#running-a-pilot), passing `--execute` by
   hand while the job's own arguments stay in dry run.
7. **Schedule last.** Set `PURGE_MODE=execute` and `SCHEDULER_STATE=enabled`, and
   release the same digest again. A configuration-only release does not touch
   the schedule, and `gcloud scheduler jobs resume` works only once a full
   release has created it.

### Importing candidates into Cloud SQL

Import as an execution of the job, reading the bucket directly
([As a Cloud Run Job execution](#as-a-cloud-run-job-execution)), or from your
machine through the Cloud SQL Auth Proxy:

```sh
cloud-sql-proxy my-project:europe-west1:cht-purge --port 5433 &
export CHT_PURGE_DATABASE_URL='host=127.0.0.1 port=5433 dbname=cht_purge user=cht_purge'
read -rsp 'Database password: ' CHT_PURGE_DATABASE_PASSWORD && export CHT_PURGE_DATABASE_PASSWORD
cht-purge migrate --config target.yaml
cht-purge import-candidates --config target.yaml --source gs://my-bucket/export/ --expected-total 25512334
```

### Importing candidates from a BigQuery table

`import-bigquery.sh` exports a table to Cloud Storage and loads the export into
the database of one deployment with `import-candidates`. The table has one row
per document to purge: a column with the full document id (`uuid` by default)
and a date column whose year is the partition (`year` by default). Other columns
are ignored.

```sh
gcloud auth login
./import-bigquery.sh test --table my-project.my_dataset.my_table --staging gs://my-bucket/task/
./import-bigquery.sh prod --table my-project.my_dataset.my_table --staging gs://my-bucket/task/
```

The first argument names `config/<env>.env`. The import runs in a Cloud Run Job
of its own, `<JOB_NAME>-import`, with the image, the service account and the
database of the purge job. The purge job, its configuration and its schedule are
left as they are, and the import job has no schedule and no CouchDB credentials.
Both use the same database server, so a purge run may be slower meanwhile. The
script returns once the import has started, and prints the command that compares
the counts once it has ended:

```sh
./import-bigquery.sh test --table my-project.my_dataset.my_table --check cht-purge-example-import-abcde
```

```
partition           table     exported     imported
2009                  120          120          120
2010                 4310         4310         4310
total                4430         4430         4430
```

`imported` counts new and already known candidates. The check exits `1` if the
counts differ or the import failed, and `3` while it is still running.

Your account needs to read the table, run queries in its project (or in
`--bigquery-project`), write to the bucket, deploy and execute Cloud Run jobs,
act as the job's service account and read its logs. That service account needs
read access to the bucket
([As a Cloud Run Job execution](#as-a-cloud-run-job-execution)). The bucket must
be in a location BigQuery can export the dataset to. The purge job must have been
released, with its migrations.

Candidates go into the list `task`, or the one given with `--list`, whatever
list the target configuration names. The script purges nothing and never contacts
CHT. Purging that list takes a target configuration of its own, with
`candidates.list: task` and eligibility rules for those documents.

- **Refused tables.** An empty table, a row without an id or a date, or an id
  listed twice stops the script before the export.
- **Running it again** exports to a new folder and adds no candidate twice:
  known candidates are counted as such. An id that moved to another year is
  refused (see [Loading rules](#loading-rules)).
- **After a failed import**, give the folder of its export with `--export` in
  place of `--staging`: files already loaded are skipped.
- **Exports and the import job are not deleted.** Exports list document ids:
  remove them from the bucket once every deployment is loaded.

### Running the job by hand

```sh
# one dry-run batch
gcloud run jobs execute cht-purge-example --region $R --project $P --wait \
  --args=run,--config,/config/target.yaml,--log-format,json
# one real batch
gcloud run jobs execute cht-purge-example --region $R --project $P --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--execute,--confirm-host,cht.example.org
```

`--args` replaces the job's arguments for that execution only.

### Logs and exit codes

The job logs one JSON event per line, which Cloud Logging reads as structured
entries: a `batch` event per batch (with the full batch record, its pace and the
running tasks of its health snapshot), a `compaction_wait` event when a run
starts waiting for a compaction, a `compaction_wait_ended` event when that wait
ends (`outcome`: `resumed`, `exceeded`, or `cut_short` by the run's deadline, a
closing window, a refused answer or the operator; `waited_seconds`; `readings`
of the running tasks; `stalled`, the compactions it ignored as stalled), a
`compaction_stalled` event when a compaction is first ignored as stalled, and a `run_stopped` event per run (end, stop
reason, batches, purged, paces used, index catch-up waits, forced index updates,
compactions seen, sizes at the start and end, exit code).

```sh
gcloud logging read --project $P --freshness 1d \
  'resource.type="cloud_run_job" AND resource.labels.job_name="cht-purge-example"
   AND jsonPayload.event="run_stopped"' \
  --format 'table(timestamp, jsonPayload.end, jsonPayload.stop_reason, jsonPayload.purged)'
```

| Exit code | Execution | Meaning | Run end (`run_stopped` event, `run.run_end`) |
|---|---|---|---|
| `0` | Succeeded | Nothing left to purge for the target. | `finished` |
| `0` | Succeeded | Clean stop: batch limit, window closed, maximum duration, nothing left within the partition limit, compaction wait exceeded. The next run resumes. | `stopped` |
| `2` | Failed | Alarm: the run stopped on an alert (see the stop reasons below), or `health` found a problem. | `alarm` |
| `1` | Failed | Error: invalid configuration or arguments, missing credentials, records unreachable at start. No batch ran. | none |
| `130` | Failed | Interrupted by an operator (`Ctrl+C`); not raised on Cloud Run. | `stopped` |

Set an alert on failed executions of the job: every failure is an alarm or an
error. When a run ends `finished`, pause the scheduler
(`gcloud scheduler jobs pause <name> --location $R`, or
`SCHEDULER_STATE=paused` and a release).

If the task timeout kills a run mid-batch, outcomes already recorded stand; the
next run closes the killed run as `abandoned` and redoes the unrecorded batch
without purging anything twice. Set `TASK_TIMEOUT` above
`schedule.max_run_minutes` to avoid it.

## Reading progress in PostgreSQL

The [reporting views](reporting.md) answer the usual questions, each in milliseconds whatever
the size of the purge:

```sql
SET search_path TO cht_purge;

-- where are we, per target and per partition
SELECT * FROM report_target_progress WHERE list = 'old-reports';
SELECT * FROM report_progress WHERE list = 'old-reports' ORDER BY target, partition;

-- when does it finish
SELECT target, candidates_per_hour, purged_last_24h, estimated_completion
FROM report_forecast WHERE list = 'old-reports';

-- is it getting slower: average step times per day
SELECT date_trunc('day', time) AS day, count(*) AS batches,
       round(avg(fetch_seconds)::numeric, 2) AS fetch_s,
       round(avg(purge_seconds)::numeric, 2) AS purge_s,
       round(avg(catch_up_seconds)::numeric, 2) AS catch_up_s
FROM report_batch_timing
WHERE list = 'old-reports' AND target = 'document' AND mode = 'execute'
  AND time > now() - interval '14 days'
GROUP BY 1 ORDER BY 1 DESC;

-- which index is the bottleneck, over the last day
SELECT index_label, round(avg(seconds)::numeric, 1) AS avg_s, max(seconds) AS max_s
FROM report_index_catch_up
WHERE list = 'old-reports' AND target = 'document' AND time > now() - interval '1 day'
GROUP BY 1 ORDER BY 2 DESC;

-- recent runs and how they ended (abandoned: the run could not record its end)
SELECT * FROM report_runs WHERE list = 'old-reports' ORDER BY started_at DESC LIMIT 20;

-- the state of each target now
SELECT * FROM report_target_status WHERE list = 'old-reports';

-- compactions seen during the last week's runs
SELECT first_seen, last_seen, kind, design_document, shard, phase, progress
FROM report_compactions
WHERE list = 'old-reports' AND target = 'document' AND first_seen > now() - interval '7 days'
ORDER BY first_seen DESC;

-- space given back per run, database first
SELECT time, subject, file_bytes_reclaimed, active_bytes_reclaimed
FROM report_space_reclaimed
WHERE list = 'old-reports' AND target = 'document' AND time > now() - interval '30 days'
ORDER BY time DESC, kind, subject;
```

Questions about individual candidates go to the tables, which the views never scan:

```sql
-- why candidates were skipped
SELECT reason, count(*) FROM outcome
WHERE list = 'old-reports' AND target = 'document' AND status = 'skipped'
GROUP BY reason ORDER BY count(*) DESC;
```

`batch.record` holds the complete batch record as JSON, in the format described
below; `health_snapshot.snapshot` holds the full health snapshot. A candidate
with no row in `outcome` is still pending.

## Grafana dashboard

`deploy/grafana/` holds a Grafana dashboard (Grafana 10.0 or later, no plugins), its data
source and four alert rules, all reading the reporting views through a read-only role. The
rows answer, in order: where are we, when does it finish, is it getting slower, which index is
the bottleneck, are users affected, what stopped and why, and did purged documents come back.
Alarm stops appear as annotations on every time series. The `Purged documents reappeared` rule
fires while the last verification pass of a target has reappeared documents neither purged
again nor left alone; it clears after a repair.

- **Handing it over.** Give the team running Grafana the files and
  [the handover note](grafana-handover.md), plus, through a secure channel, the network path to
  PostgreSQL and the password of the role created as described
  [below](#read-only-access-for-dashboards).
- **Previewing it.** `make grafana-preview` starts, on this machine only, a disposable
  PostgreSQL filled with 28 days of synthetic history and Grafana 10.0 with everything
  provisioned, at http://127.0.0.1:3000/d/cht-purge-progress (no login).
  `make grafana-preview-down` discards it. It needs Docker and `make install`, and is never for
  production: throwaway passwords, anonymous admin access. `PREVIEW_GRAFANA_PORT`,
  `PREVIEW_POSTGRES_PORT` and `PREVIEW_GRAFANA_IMAGE` change ports and Grafana version.
- **Changing the dashboard.** The JSON is generated by `tools/grafana_dashboard.py`; edit that
  file and run `make grafana-dashboard`. A test fails if the committed JSON differs from what the
  generator produces.
- **Alert thresholds** (60 minutes without progress, 300 s index catch-up) are at the top of
  `deploy/grafana/provisioning/alerting/cht-purge.yaml`. Keep the stall threshold above the
  pause between batches plus the index timeout, or a slow but healthy batch looks stalled.

## Read-only access for dashboards

A dashboard gets a database role of its own that can read the
[reporting views](reporting.md) and nothing else: not the candidate list, not the outcomes, not
the internal tables, and it can write nowhere. The views run with their owner's rights, so the
role needs no grant on any table.

1. A database administrator creates the role and types its password interactively, so it never
   lands in a file or in the shell history:

   ```sql
   CREATE ROLE purge_dashboard LOGIN;
   \password purge_dashboard
   ```

   On Cloud SQL, `gcloud sql users create purge_dashboard --instance=INSTANCE --prompt-for-password`
   does the same, but makes the role a member of `cloudsqlsuperuser`; remove that with
   `REVOKE cloudsqlsuperuser FROM purge_dashboard;` before going on.

2. The tool grants it the views, with the same configuration and credentials as `migrate`:

   ```sh
   cht-purge grant-reporting --config my-target.yaml --role purge_dashboard
   ```

   It refuses superusers and the role running it, revokes anything else the role holds in the
   schema, refuses (granting nothing) a role that would still reach a table through `PUBLIC` or
   a role it belongs to or could create tables in any schema, grants `USAGE` on the schema and
   `SELECT` on every `report_*` view, and sets the
   role's `search_path` to the schema so dashboard queries need not name it. If the tool's own
   role may not change another role's settings, it prints the one `ALTER ROLE` statement for an
   administrator to run.

   On PostgreSQL 14 and older (Cloud SQL `POSTGRES_14` included), every role may create tables
   in the `public` schema by default, so the role is refused until an administrator, or on
   Cloud SQL the tool's own user, runs once in the database:

   ```sql
   REVOKE CREATE ON SCHEMA public FROM PUBLIC;
   ```

3. Run `grant-reporting` again after each `migrate`: a view added by a later version is not
   readable until then. Running it twice changes nothing.

The role keeps the defaults PostgreSQL gives every role: it can connect to the database and
create temporary tables, which last only for its own session. Revoke `TEMPORARY` on the
database from `PUBLIC` if your policy forbids even that.

## Reading the JSON Lines audit log

The audit log is `<audit.directory>/<instance.name>--<name>.jsonl`: one JSON
object per run (`"record_type": "run"`, written at its start and again at its
end) or per batch (`"record_type": "batch"`, appended after the batch), never
rewritten.

| Field | Meaning |
|---|---|
| `run_id`, `mode` | The run the batch belongs to; `dry_run` or `execute`. |
| `partition`, `batch_number`, `offset` | Where the batch sits in the candidate list (`offset` only for a CSV file). |
| `window` | The operating window the batch ran in, if a schedule is configured. |
| `consumed` | Candidates this batch finished with. `0` means they will be retried. |
| `started_at`, `finished_at` | UTC timestamps. |
| `source_fingerprint` | Fingerprint of the candidate file. |
| `requested` | Candidate ids taken by the batch. |
| `purged` | Document ids the purge response confirmed. |
| `discarded` | Candidates not purged, with `kind` (`missing`, `deleted`, `ineligible`, `duplicate`, `reserved`, `blocked`, `prerequisite_skipped`) and `detail`. |
| `fetch_seconds` | Time spent fetching the batch's documents. |
| `purge` | `status`, `http_status`, `latency_ms`, `detail`. |
| `database_before`, `database_after` | `doc_count`, `doc_del_count`, `update_seq`, `purge_seq`. |
| `catch_up` | Per index: caught up or not, seconds to catch up, remaining lag. |
| `health` | Nodes, indexer tasks, probe samples, median latency, error rate, sentinel backlog. |
| `stop` | `reason`, `detail`, `alert`, when the batch itself ended the run. A run's final stop is on its run record. |

Useful one-liners with `jq`:

```sh
B='select(.record_type=="batch")'
jq -c "$B"' | {batch: .batch_number, purged: (.purged|length), latency: .purge.latency_ms}' audit/*.jsonl
jq -c 'select(.record_type=="run" and .stop.alert) | {at: .finished_at, stop}' audit/*.jsonl
jq -r "$B"' | .discarded[] | select(.kind=="ineligible") | .detail' audit/*.jsonl | sort | uniq -c
jq -c "$B"' | {batch: .batch_number, catch_up: [.catch_up[] | {index, seconds}]}' audit/*.jsonl
```

Progress counts only `execute` records. Dry-run records are kept for reference.

## What a first pilot can reveal

A first pilot on a real instance tends to show problems of the instance rather
than of the tool. Some seen in practice:

- **A Nouveau index that never catches up, with one change pending.** After a
  batch, a Nouveau index stays at one pending change (its `update_seq` one
  behind) until the run stops with `index_catch_up_timeout`. CouchDB sent an
  update to Nouveau and the exchange was lost; CouchDB then waits for its
  Nouveau request timeout before trying again, and a CHT deployment may set
  that timeout to one hour. Searches on that index wait too, so users notice.
  Recognise it with `health`: the same index, the same single pending change,
  no `_active_tasks` entry for it, for minutes. Lowering the Nouveau request
  timeout in the CouchDB configuration turns the block into an error and a
  retry within seconds.
- **A proxy that marks database nodes down under load.** The proxy in front of
  CouchDB (HAProxy in CHT deployments) may have no backend for a second or two
  and answer HTTP 503. Read requests are retried; if it happens during a
  purge, the batch stops with `purge_failed`. Frequent retries in the batch
  lines mean the proxy's health checks are too strict for the load, or the
  nodes are short of CPU.
- **Database pods without resource requests.** On Kubernetes, CouchDB pods
  with no CPU and memory requests compete with every other pod on the node, so
  index catch-up and response times vary widely between batches. Give them
  requests sized for their normal load before tuning batch size and pause.
- **Automatic compactions of large indexes.** CouchDB's compaction daemon may
  start compacting a large view index during a pilot; its `view_compaction`
  tasks report tens of millions of changes, shard after shard, for hours. That
  is not a rebuild and does not stop a run; the compactions are recorded with
  the run. Compare the run's times with and without one before tuning, and set
  the compaction policy to `wait` if the server cannot take both. If compaction
  is limited to a night window, compactions left suspended in the day are
  ignored as stalled (see stalled compactions).
- **Timings taken while CHT's scheduled purge runs are not representative.**
  See keeping clear of CHT's scheduled purge above, and discard the batches of
  that period when tuning.

## Reacting to stop reasons

| Reason | What happened | What to do |
|---|---|---|
| `max_batches_reached` | Normal end. | Nothing. Rerun to continue. |
| `candidates_exhausted` | No pending candidate is left (for a related target: none whose own document is done). Exit code `0`, run end `finished`. | Done, or run the prerequisite target further. Pause any scheduler. See after the purge below. |
| `window_closed` | Normal end: no operating window is open. | Nothing. The next scheduled run, or `--when-closed wait`, continues. |
| `max_duration_reached` | Normal end: the run reached `max_run_minutes`. | Nothing. |
| `interrupted` | Normal end: the operator pressed `Ctrl+C`. | Rerun to continue. |
| `partition_limit_reached` | Normal end: nothing is pending up to the partition given with `--up-to-partition` (or `UP_TO_PARTITION`); the detail names the partition of the next pending candidate. | Check the partitions with `status`. To go on, raise the limit, or drop it. |
| `purge_failed` | `_purge` returned an error or no usable response. Nothing in the batch is counted as done. | Read `purge.detail`. Check CouchDB logs and health. Rerun once understood: purged documents will show as missing, the rest are retried. |
| `partial_purge` | Some requested revisions were not confirmed. | Usually a document changed between fetch and purge, so the revision sent was no longer a leaf. Rerun: the document is fetched again and rechecked. If it repeats for the same ids, inspect them. |
| `index_catch_up_timeout` | A watched index did not catch up in time, before or after a purge. | Check `_active_tasks` and the index with `health`. Wait until it catches up. Raise `catch_up_timeout_seconds` only if catching up is slow but steady; lower `batch.size` or raise `pause_seconds` otherwise. If normal traffic keeps a few changes pending, set `caught_up_tolerance` slightly above that. If nothing is updating the index, try [forced updates](#forcing-index-updates). |
| `index_rebuild_alarm` | A watched index, or an `indexer` or `search_indexer` task on the database, has more pending changes than `rebuild_pending_changes`. The detail names the index or the task seen. Compactions never raise it. | Something is rebuilding an index, such as a design document change, a deployment or an index reset. Do not purge until it has finished. Check `_active_tasks`. |
| `compaction_wait_exceeded` | Normal end: under a `wait` compaction policy, a compaction of the target database or of one of its indexes was still running after `max_wait_seconds`. The detail names it, or says that the running tasks stayed unreadable. Exit code `0`, run end `stopped`. | Nothing is wrong. Rerun after the compaction, raise `max_wait_seconds`, or set the policy to `continue`. A large index compacts shard after shard, for hours. |
| `application_slow` | Median probe response time above `max_response_time_ms`. | Check the application and its load. Resume at a quieter time, with smaller batches or longer pauses. |
| `application_error_rate` | Too many probes failed. | Check the application. Do not resume until it is healthy. |
| `sentinel_backlog` | The sentinel backlog is above `max_sentinel_backlog`. | Let sentinel catch up before resuming. |
| `node_missing` | A cluster node is absent from membership, unreachable, or fewer nodes than `expected_nodes` are up. | Do not resume until every node is back. With one copy per shard, a missing node means missing data. |
| `unexpected_response` | A response did not match the expected API: HTTP error, authentication failure, non-JSON body, missing field, or a candidate file that changed during the run. | Read the detail. Check credentials, URL, proxy and versions. |
| `candidate_source_changed` | The candidate file differs from the one the progress refers to. | Restore the original file, or start a new job `name` for the new list. |
| `batch_size_over_server_limit` | Found at the start of a run: a configured batch size exceeds the document ids the server accepts in one purge request. Nothing was fetched or purged. | Lower `batch.size` (and window sizes), or have the limit raised on every node (see batches larger than 100). |
| `records_unavailable` | The records could not be written: PostgreSQL stayed unreachable after every reconnection attempt, or another session took the run lock while the connection was down. No batch started after that. | Check the database (Cloud SQL status, connections, credentials). Rerun once it is reachable: the run is closed as `abandoned` and an unrecorded batch is redone, its purged documents recorded as absent. |
| `abandoned` | Found at the start of a run: an earlier run of the target never recorded its end (process killed, task timeout, machine or connection lost). | Find out why from the earlier run's logs. Nothing needs repairing: recorded outcomes stand, and an unrecorded batch is redone without purging twice. If it was the task timeout, raise `TASK_TIMEOUT` or lower `max_run_minutes`. |

A health check that fails before the first batch of a run, or after a wait for
a window, stops the run with its reason before any batch; the run record keeps
it, and `status` lists it among the alerts.

`another run holds target ...` means a run of the same target is in progress on
another terminal or machine. If none is, the lock was held by a process that
has just ended; retry.

## Verifying purged documents

A purged document can come back: a device that still holds a copy uploads it
again when the copy changes on the device or its replication restarts. A
verification pass goes back over candidates recorded as purged and checks
that their documents are still absent. It is read-only unless repair is asked
for, and it needs the PostgreSQL system of record.

### When to run one

- A few days after the first real batches of a pilot, on a sample, to learn
  whether devices send documents back at all.
- After each partition is finished, a full pass of that partition.
- Before declaring the purge done, and before compaction, a sample of
  everything; a full pass if the samples found anything.
- Whenever the `Purged documents reappeared` alert fires, a repair (below).

A pass follows the operating windows and stops on the same health conditions
as a purge run, and it holds the target: it never runs beside a purge run of
the same target. Its pace is its own, in an optional `verification` section of
the target configuration:

```yaml
verification:
  check_size: 500        # candidates checked per request, 1 to 1000
  pause_seconds: 2       # pause between checks
  presence_check: auto   # auto, bulk or per_document (see below)
```

The purge pace does not apply to checks, since a check sends no purge and
triggers no index work; with a purge pause of several minutes, a full pass of
millions of candidates would never end. The window's `fetch_concurrency`
applies to per-document checks.

### Commands

```sh
# a random sample of about 2000 purged candidates, all partitions
cht-purge verify --config target.yaml --sample-size 2000
# or 1 % of them
cht-purge verify --config target.yaml --sample-percent 1
# every purged candidate of one partition
cht-purge verify --config target.yaml --partition 2019
# candidates purged in a period (ISO 8601 with a time zone; from inclusive, before exclusive)
cht-purge verify --config target.yaml --purged-after 2026-03-01T00:00Z --purged-before 2026-04-01T00:00Z
```

`--partition` can be repeated. Without any scope option, a pass checks every
purged candidate of the target. `--max-batches N` stops after N checks (the
default is no limit), and `--when-closed wait` sleeps outside windows instead
of stopping.

On Cloud Run, run the job by hand with other arguments:

```sh
gcloud run jobs execute cht-purge-example --region $R --project $P --wait \
  --args=verify,--config,/config/target.yaml,--log-format,json,--sample-size,2000
```

**A pass resumes.** Each scope is one pass, identified by its scope options.
Rerunning the same command continues the open pass after the last recorded
check, so a full pass over tens of millions of candidates can be spread over
many runs and windows; nothing already checked is checked again. Once a pass
is complete, the same command only reports its result; `--new-pass` starts a
new pass of that scope, with a new sample if it is one.

**Samples.** A sample is drawn by hashing each candidate id with a seed of
the pass, so it is spread over the whole scope and stays the same when the
pass resumes. A sized sample checks about the requested number: the fraction
is the size over the purged candidates of the scope's partitions, capped at
the size. With a purge-time range, or with few candidates, it checks fewer.

### Reading the result

Each run prints one line per check and a summary:

```
check 2019: 500 checked, 1 reappeared in 0.6s (bulk) | app 180 ms, 0% errors, nodes 3/3
reappeared: 2019-0012215 (revision 4-ffbc65a5062666f6)
pass complete: 10000 checked, 9999 still absent, 1 reappeared
open: 1, purged again: 0, left alone: 0
```

`status` shows the last pass of the target. With `--log-format json`, each
check is a `verification_batch` event (reappeared documents listed) and the
run ends with a `verification_stopped` event (pass, scope, counts, run end,
exit code). Exit codes and run ends are those of a purge run: finding
reappeared documents is a result, not an alarm, so it does not change the
exit code. The alert rule and the dashboard row "Did purged documents come
back" report it.

In SQL:

```sql
SET search_path TO cht_purge;
SELECT pass_id, scope_key, complete, checked, reappeared, open_reappeared
FROM report_verification_passes WHERE list = 'old-reports' ORDER BY started_at DESC;
SELECT time, partition, candidate_id, revision, deleted, repair, repair_detail
FROM report_reappeared WHERE list = 'old-reports' AND target = 'document' ORDER BY time DESC;
```

A reappeared document is listed with the revision found. `deleted` means the
document came back as a tombstone, which the purge path never purges: repair
leaves it alone.

### Repairing

```sh
# what a repair would do, purging nothing
cht-purge verify --config target.yaml --partition 2019 --repair
# purge again
cht-purge verify --config target.yaml --partition 2019 --repair --execute --confirm-host cht.example.org
```

Give the scope of the pass to repair. A repair run first takes the reappeared
documents the pass left open, even if the pass is complete, then continues
the pass if it is not, repairing what each new check finds. Reappeared
documents go through the normal batch path, in batches of the window's batch
size: they are fetched again, checked against the eligibility rules, purged
with every leaf revision, and every watched index must catch up before and
after, as for any batch. Each finding is then closed:

- **purged again** when the purge was confirmed;
- **left alone**, with the reason, when the document no longer meets the
  rules, is deleted, or has gone again in the meantime.

A dry repair closes nothing, so a real repair afterwards finds the same
documents. Repair batches appear among the purge batches and runs, under the
verification run's id. If a repair batch stops on an alarm, its findings stay
open and the next repair run retries them. Purging a document again does not
change the candidate's outcome, which is already purged; the documents purged
again count in the run's and the timeline's purged totals.

Repair removes the copy in the database, not the copy on the device that sent
it: if it keeps coming back, find that device and purge on it first.

### Bulk existence check

Existence is asked for many documents per request with
`POST /{db}/_all_docs` and `{"keys": [...]}`. **This call has not been tried
through the CHT proxy on a real instance.** With `presence_check: auto`, if
the very first bulk request of a run is refused (an HTTP error or a body that
is not CouchDB JSON), the run falls back to one `GET /{db}/{id}?open_revs=all`
per document, the request purging already relies on. The method used is in
each check line, in the `check_method` column and in the JSON events. On the
first pass against a new instance, look at it: `per_document` means the proxy
refused the bulk call; set `presence_check: per_document` to skip the attempt,
or `bulk` to make a refusal stop the run instead.

## After the purge

- Disk space is returned only after **compaction** of the database and of its
  indexes. Plan compaction separately, at a quiet time, and watch disk space: a
  compaction needs free space while it runs. The sizes recorded at the start and
  end of each run (see sizes and space given back) show what a compaction can
  give back and, afterwards, what it did.
- Documents already on devices stay there: a purge is not replicated. Use the
  CHT purge configuration (client-side purging) for data on devices.

## Known limits

- **Candidate files are CSV or JSON Lines.** Parquet and Avro exports are not
  read; export as JSON (newline-delimited) or CSV, compressed or not.
- **One transaction per file.** A file of tens of millions of rows is one long
  transaction; prefer exports split into many files, as warehouses write them.
- **Cloud Storage only among object stores**, and not requester-pays buckets.

- **Devices may send purged documents back.** A device that still holds a
  purged document can upload it again if the document changes on the device or
  the device's replication restarts from scratch. Purge data that devices no
  longer hold, or purge it on devices first. Verification passes detect
  documents that came back, and repair purges them again (see above).
- **Verification needs PostgreSQL.** The CSV and JSON Lines setup keeps no
  verification records, so `verify` refuses it.
- **Purge-time scopes read the outcome index in order.** A narrow period still
  passes over the purged candidates of the scope's partitions, at index speed.
- **Free disk space is not monitored.** It is not available through the API.
  The tool records the sizes CouchDB reports for the database and its watched
  indexes, at the start and end of runs, not the free space of the disks. Watch
  that with your own tooling, especially before compaction.
- **One copy per shard assumed.** Sequence numbers are compared as reported by
  CouchDB. On clusters keeping several copies of each shard, verify that the
  index catch-up check behaves as expected on a test instance first; set
  `compare_purge_seq: false` if index `purge_seq` values never match.
- **Fetching revisions.** By default revisions are fetched in bulk with
  `POST /{db}/_bulk_get`, 100 documents per request and `fetch_concurrency`
  requests at a time, falling back to one `GET /{db}/{id}?open_revs=all` per
  document if the server refuses it (see batches larger than 100). Purge
  requests are always sent one after the other. The fetch time of each batch is
  in the audit record (`fetch_seconds`).
- **Deleted documents are skipped.** Documents whose every leaf is deleted
  (tombstones) are not purged.
- **CSV candidate files.** One record per line, UTF-8, no line breaks inside
  fields, partitions contiguous.
- **POSIX only for JSON Lines.** The audit log lock file uses `flock`.
