# Architecture

cht-purge follows a hexagonal (ports and adapters) architecture with a
domain model at its centre. Dependencies point inwards only:

```
cli  ──►  adapters  ──►  application  ──►  domain
 └───────────────────────►┘
```

- **Domain** (`cht_purge.domain`): the rules of purging, in pure Python. No
  I/O, no HTTP, no CouchDB or storage types. Depends on the standard library only.
- **Application** (`cht_purge.application`): the use cases and the ports they
  need. Depends on the domain only.
- **Adapters** (`cht_purge.adapters`): implementations of the ports for
  CouchDB 3.x, the CHT API, PostgreSQL, CSV files, JSON Lines files, the system
  clock, and in-memory fakes.
- **Entry point** (`cht_purge.cli`): configuration loading, the composition root
  that wires adapters to use cases, and output as text or JSON events.

`tests/test_architecture.py` enforces the dependency rule, and keeps the
PostgreSQL driver inside its adapter package.

## Domain

| Concept | Module | Meaning |
|---|---|---|
| Candidate id, document id, revision | `identifiers` | A candidate id comes from the candidate source. A `DocumentIdTemplate` maps it to the id of the document to purge. |
| Sequence number | `identifiers` | A CouchDB sequence, integer or `<number>-<opaque>`; only the number is compared. |
| Candidate, candidate slice, cursor | `candidates` | A candidate with its partition, form and the outcome of its prerequisite; the candidates of one batch, all from one partition; where the next slice starts. |
| Partition order, partition limit | `candidates` | Partitions follow the text order of their keys. A partition limit admits the partitions up to and including one key. |
| Target | `targets` | One database and document id template purged for every candidate, with an optional prerequisite target. |
| Outcome, outcome status | `outcomes` | What happened to a candidate for a target: purged, absent or skipped, with the reason, run, batch and time. A candidate without an outcome is pending. |
| Stored document, leaf | `documents` | A document as fetched: every leaf revision, conflicts and deleted leaves included. |
| Eligibility policy, rule, verdict | `eligibility` | Field equality, membership and date-before rules. A document is eligible when every rule holds for every live leaf. |
| Batch size, selection, discard | `batch` | Which fetched documents are purged, and why each other candidate was discarded. |
| Purge verification | `batch` | Compares what was requested with what the purge response confirms. |
| Purge limits | `batch` | What the server accepts in one purge request (document ids, revisions), each possibly unknown; whether a batch size is refused, and how a request is cut into the fewest consecutive parts within the limits. |
| Pace, pace override | `pace` | Batch size, pause between batches and fetch concurrency; the values given for one run, which replace those of every pace the configuration sets, within the same limits. |
| Schedule, window, exclusion, window state | `schedule` | When batches may start and at what pace; the gate that decides, before each batch, to proceed, wait or stop. |
| Database info, watched index, index state, index lag | `indexes` | What the database and each index report, and how far each index is behind. |
| Catch-up policy | `indexes` | When an index counts as caught up, and when its backlog signals a full rebuild. |
| Poll schedule | `indexes` | The waits between two observations of the indexes: short at first, growing by a factor up to a maximum, restarted at each wait. |
| Retry policy, retry | `retry` | How a read request is tried again after a transient failure: attempts, first delay doubling, total wait; one retry as it happened. |
| Phase, phase times, run timing | `timing` | Where the time of a batch or run went (fetch, purge, index catch-up, pause, state recording, health checks, waiting, other), with the remainder under other so the parts add up to the total; rates per hour. |
| Health snapshot, thresholds | `health` | Cluster membership, node state, running tasks, application probes, and the limits that stop a run. |
| Active task, task kind | `health` | A task the server reports as running: an index being built or updated (views or Nouveau), a compaction of an index or of a database, a replication, or a type not known, kept as observed. Only a task that builds an index can signal a rebuild. |
| Compaction policy, rule | `compaction` | What a run does while a compaction of its database or of one of its indexes runs: continue, or wait up to a maximum; one rule for index compactions, one for database compactions. |
| Compaction wait | `compaction` | Decides from successive readings of the running tasks whether the next batch may start, is held, or has been held too long. |
| Stalled compaction, compaction progress | `compaction` | A listed compaction that has shown no progress for the configured duration, measured on the server's clock (its last update against the time of the answer) or, without it, over the run's readings; a wait ignores it until it progresses again. |
| Compaction sighting, compaction log | `compaction` | One compaction of a shard of the target database or of one of its indexes, with when it was first and last seen during a run and its latest phase and progress; the sightings of a run. |
| Stored size, space reading, size change | `space` | The file and live-data sizes the server reports for the database or a watched index; the sizes read at one moment; how each changed between the start and the end of a run. |
| Stop, stop reason | `stop` | Why a run ended. Normal ends: batch limit, candidates exhausted, window closed, maximum duration, operator interruption, nothing left within the partition limit, compaction wait exceeded. Every other reason is an alert, including records that became unavailable and a run found abandoned. |
| Run end | `stop` | What a stop means to whoever started the run: finished (nothing left), stopped (a routine end; the next run resumes) or alarm. |
| Batch record, run record | `audit` | The record of one batch with the pace it ran at, and of one run with its stop reason, the paces it used and the values given for it, the compactions seen and the sizes at its start and end. |
| Purge run, checkpoint | `run` | The run aggregate: batch numbering, the in-run cursor, the batch limit and the stop. The checkpoint derives the consumed offsets of a source without state from its records. |
| Partition progress, status summary | `progress` | Purged, absent, skipped and pending per partition; rate, estimated completion and alerts. |
| Verification scope, sample, sampling | `verification` | Which purged candidates a verification pass checks: partitions, purge time (from inclusive, before exclusive), and a sample by percentage or approximate size. The scope key identifies the pass a rerun resumes. A sample keeps a candidate when a hash of its id and the pass seed falls below a fraction, so it is spread over the whole scope and stable for its pass. |
| Check slice, presence, finding | `verification` | Purged candidates of one partition to check (at most 1000); whether each document exists, and its current revision; the result per candidate: still absent, or reappeared with the revision and the time. A tombstone counts as reappeared. |
| Verification pass | `verification` | The aggregate of one pass over a scope, possibly spread over several runs: cursor, counts checked and reappeared, repaired and left alone, completion. |
| Repair | `verification` | What a repair batch did to a reappeared candidate: purged again, or left alone with the reason the batch discarded it. |
| Verification batch, verification run | `verification` | The record of one check, and of one run of the verify command with its stop. |
| Candidate file, file format, candidate fields | `candidate_files` | A file of candidates as an export writes it: its location, size and a checksum of its content; CSV or JSON Lines, compressed or not; which field holds the id, the form and the partition. Reading a file yields its candidates in file order and fails a malformed line with the file and line number. |
| File import, partition count, import summary | `candidate_files` | What one file brought to each partition (rows, new and already known candidates), loaded now or recognised as loaded earlier; the summary of an import over every file of a source, with its result: loaded, matched or mismatched against an expected total, or failed. |

### Invariants

1. A batch holds between 1 and 1000 candidates, all from one partition, and no
   more than the server accepts in one purge request; a purge request beyond the
   server's revision limit is sent as consecutive parts.
2. An eligibility policy has at least one rule.
3. A document is purged only if it exists, is not deleted, has a non-reserved id,
   and every rule holds for every live leaf revision.
4. A purge request lists every leaf revision of each document.
5. A purge counts as complete only if the response confirms every requested
   revision of every requested id.
6. No purge is sent unless every watched index has caught up with the
   database. Since the tool also waits after each purge, no index is ever more
   than one batch behind.
7. An outcome is recorded only for an executed batch, and only after the purge
   response is verified: purged for each confirmed document, absent for a
   missing or deleted one, skipped (with its reason) for an ineligible or
   reserved one. A document whose purge is not confirmed stays pending.
   Every outcome is final.
8. An outcome only ever moves a candidate out of pending. A late or repeated
   record changes nothing, so nothing is counted twice. A document purged but
   not recorded (the process died in between) is found missing by the next run
   and recorded as absent, never purged again.
9. A related document is processed only for candidates whose own document
   outcome is purged or absent. When the own document was skipped, the related
   document is skipped too, with that reason, and never fetched.
10. No batch starts outside an operating window or after the run's deadline.
    A batch that has started completes, index catch-up included.
11. A run never resumes against a candidate source whose fingerprint differs from
    the one recorded with the progress.
12. Any alert stops the run before the next purge, and a stop is never replaced
    by a later one.
13. Only one run at a time holds a target. Purge requests are sent one at a
    time; only fetching runs concurrently.
14. Ids starting with `_` are never purged.
15. If records cannot be written, no further batch starts. A run whose end was
    never recorded is closed as abandoned, with a reason, before the next run
    of its target begins.
16. A verification pass only checks candidates recorded as purged, in
    (partition, candidate id) order, and never checks a candidate twice: its
    cursor advances in the same write that records the check, and a write
    whose starting cursor is no longer the stored one is ignored.
17. Verification never purges unless repair is asked for with `--execute` and
    the confirmed host. Repair goes through the batch path, so invariants 3 to
    6 and 12 hold for it; a reappeared document that no longer meets the rules
    is left alone. Findings are recorded before any repair, and a finding is
    closed at most once.
18. Only read requests are retried, and only after a connection failure, a
    timeout or HTTP 500, 502, 503 or 504, within the retry policy. A purge request is
    never retried. A failure that outlasts the retries is an alert, never a
    reason to change the method used.
19. A run does not start when a configured batch size exceeds a known server
    limit on document ids per purge request. The tool never changes a server
    setting.
20. A run's batch and document counts include every batch that purged, whether
    its record was written or not; the phases of a batch or run add up to its
    duration.
21. A compaction, of an index or of a database, and a task of a type not
    known never signal a rebuild. Only a task that builds or updates an index
    does.
22. Under a `wait` compaction rule, no batch starts while a compaction of that
    kind runs on the target database or one of its indexes; a batch that has
    started completes. A wait ends only after several clear readings in a row,
    and running tasks that cannot be read for now count as a compaction still
    running. A compaction without progress for the configured duration is
    stalled and not waited for, until it progresses again. A wait beyond the
    rule's maximum ends the run normally.
    Health is checked again after every wait.
23. Values given for one run change only its pace, within the limits the
    configuration has; the server purge limit, health thresholds, operating
    windows, compaction policy and confirmed host apply as without them.
24. Reading sizes never stops a run: a size that cannot be read stays unknown.
25. A candidate file is loaded whole or not at all. A file already loaded, at
    the same location with the same size and checksum, is never loaded again,
    so an import resumes after its last loaded file; a load repeated after a
    lost connection is recorded once. A file that would change the form or
    partition of a known candidate is refused.

## Application

### Ports

| Port | Responsibility | Adapters |
|---|---|---|
| `CandidateSource` | Hands out the next pending candidates of a target, one partition at a time, in partition order (the text order of the keys); keeps outcomes; reports progress; fingerprints its content. | `PostgresCandidateSource`, `CsvCandidateSource`, `InMemoryCandidateSource` |
| `DocumentStore` | Database info (counts, sequences and sizes), documents with every leaf revision (fetched in bulk or one per request, with bounded concurrency), purge, and the purge limits of the server as far as they can be read. | `CouchDB3DocumentStore`, `InMemoryDocumentStore` |
| `IndexMonitor` | Current state and sizes of each watched index, read without querying it. | `CouchDB3IndexMonitor`, `InMemoryIndexMonitor` |
| `IndexUpdater` | Makes the server update given indexes now, by querying them; one result each, never retried. | `CouchDB3IndexUpdater`, `InMemoryIndexUpdater` |
| `ClusterHealthProbe` | Membership, per-node state, every running task, as reported. | `CouchDB3ClusterHealth`, `InMemoryClusterHealth` |
| `ApplicationHealthProbe` | Response time, error rate, sentinel backlog of the application. | `CHTApplicationHealth`, `InMemoryApplicationHealth` |
| `VerificationSource` | Purged candidates of a target in a verification scope, after a cursor, one partition at a time; how many are purged per partition; given ids, those recorded as purged. | `PostgresCandidateSource`, `InMemoryCandidateSource` |
| `DocumentPresence` | Whether documents exist, with their current revision, many per request where the database allows it, and how they were checked. | `CouchDB3DocumentStore`, `InMemoryDocumentStore` |
| `VerificationLog` | Verification passes, runs, checks and findings of one target; the open findings of a pass; closing findings with their repair. | `PostgresVerificationLog`, `InMemoryVerificationLog` |
| `AuditLog` | Runs and batches of one target, the queries `status` needs, an exclusive hold for one run, and the closing of runs left unfinished. Raises `AuditLogUnavailableError` when records cannot be kept. | `PostgresAuditLog`, `JsonlAuditLog`, `InMemoryAuditLog` |
| `CandidateFiles` | Lists the file at a location, or every file under a folder or prefix in name order, with size and checksum; reads a file's lines as they are consumed, decompressed. | `LocalCandidateFiles`, `CloudStorageCandidateFiles`, `InMemoryCandidateFiles` |
| `CandidateLoader` | Records an import run and holds the list for it; recognises files already loaded; loads one file per transaction, reading it again from its start if the load is repeated; records the run's end and result. | `PostgresCandidateLoader`, `InMemoryCandidateLoader` |
| `Clock` | Current time, monotonic time, sleeping. | `SystemClock`, `FakeClock` |
| `RetryCounter` | Hands over the retries made since it was last asked, so each batch and run counts its own. | `RetryRecorder` |

Together, the two health probes cover system health: one for the database
cluster, one for the application in front of it. Each can change on its own.

An adapter reports any response outside its contract by raising
`UnexpectedResponseError`. The use cases turn it into a stop. The HTTP adapters
retry read requests after transient failures under the configured retry
policy and report each retry to the `RetryCounter`; probes of several indexes,
nodes or application paths are sent at once, within a fixed bound.

### Use cases

| Use case | What it does |
|---|---|
| `PlanRun` | Starts a purge run numbered after the last recorded batch, refusing a changed candidate source; previews the next batch, or, under a partition limit, says that the next pending candidate lies beyond it. |
| `ExecuteNextBatch` | Runs one batch on the candidates it is given, at the given pace, records their outcomes and appends the batch record with its duration, phases and retries. Reads the server's purge limits when asked and keeps every purge request within them. |
| `RunUntilStopped` | Holds the target, closes runs left unfinished as abandoned, refuses to start with `batch_size_over_server_limit` when a configured batch size exceeds the server's purge limit, records the run, asks the schedule gate before each batch, checks health before the first batch and after every wait, runs batches with a pause between them until a stop, and records the stop. Unavailable records stop the run with `records_unavailable`; under a partition limit, a slice from a partition beyond it is not run and the run stops with `partition_limit_reached`. Times every phase of the run and records the run with its counts, retries and timing. Reads sizes at the start and end, records the compactions seen and, under a `wait` compaction rule, waits before a batch while one runs or stops with `compaction_wait_exceeded`. |
| `CheckHealth` | Read-only snapshot of cluster, application and index state against the thresholds. |
| `ReportStatus` | Progress per partition, rate, estimated completion, current window, last alerts, last stop and, where verification records are kept, the last verification pass. |
| `ImportCandidates` | Lists the files of a source, settles each file's format before loading anything, records an import run, skips empty files and files already loaded, loads the others in name order, and ends the run with its summary, or with the failure that stopped it. |
| `VerifyPurged` | Holds the target, closes verification runs left unfinished, resumes the open pass of the same scope (a complete one only for repair, or a new pass on request), and checks slices of purged candidates under the same gate, health checks and stop conditions as a purge run, pausing at the verification pace. With a repair mode it first sends the findings earlier runs left open, then those of each new check, through `ExecuteNextBatch` under a purge run with the verification run's id. |

### One verification check

1. The schedule gate allows the check, or the run waits or stops.
2. Take the next purged candidates of the scope after the pass cursor, from
   one partition, at most the check size (less near the end of a sized sample).
3. Check health before the first check and after every wait.
4. Ask which of their documents exist, at the window's fetch concurrency, and
   time it.
5. Turn the answer into findings; take a health snapshot and assess it.
6. Record the check: cursor, counts and reappeared findings, in one write.
7. With repair: purge again, in batches of the window's batch size, the
   reappeared documents that still meet the rules; close each finding.
8. Pause at the verification pace, unless the run has stopped.

Existence is asked in bulk with `POST /{db}/_all_docs` and `{"keys": [...]}`:
one row per key, a revision for a document that exists (deleted or not),
`not_found` for one that does not. If the very first bulk request of a run is
refused, the adapter checks one document per request with `open_revs=all`
from then on.

### One batch

1. The schedule gate allows the batch and sets its pace, or the run waits or stops.
   Under a `wait` compaction rule, the running tasks are read; while a
   compaction of that kind runs on the target database, the run waits or stops.
2. Take the next pending candidates of the current partition (at most the batch size).
3. Wait until every watched index has caught up (invariant 6), or stop.
4. Fetch the documents with every leaf revision, at the window's fetch
   concurrency, and time the fetch. Candidates blocked by their prerequisite,
   or whose prerequisite was skipped, are not fetched.
5. Select the eligible documents; record each discarded candidate with its reason.
6. Purge, unless this is a dry run or nothing is eligible; verify the response.
7. Record the outcomes (invariant 7).
8. Wait until every watched index has caught up with the purge, timing each index.
9. Take a health snapshot and assess it against the thresholds; note the
   compactions of the target database it shows.
10. Let the run aggregate decide whether to stop; append the record.
11. Pause, unless the run has stopped.

Reading database info goes through `POST /_dbs_info`, which works behind
proxies that do not expose `GET /{db}`. Each document is read with
`GET /{db}/{id}?open_revs=all` and `Accept: application/json`, which returns
every leaf revision through the CHT proxy; requests share one pool of
connections sized for the highest fetch concurrency.

### Operating windows

A schedule holds weekly windows in one time zone. Each window has days, a time
range (an end at or before its start runs into the next day) and a pace.
Exclusions (a date, an inclusive date range, a weekly slot) override windows.
Where windows overlap, the first one listed applies.

Before each batch, the gate looks at the schedule, the current time and the
run deadline (the optional maximum duration):

- inside a window: proceed at the window's pace;
- outside, in stop mode: end the run with `window_closed`;
- outside, in wait mode: sleep until the next window opens, then check health
  again before the next batch, unless that opening comes after the deadline.

Without a schedule, the gate always proceeds at the default pace.

## Adapters

Adapters for one CouchDB major version live in their own package
(`adapters/couchdb3`). Another version is a new package implementing the same
ports, chosen in the composition root; existing adapters do not change. The
same holds for candidate sources: an analytical store is a new
`CandidateSource` implementation.

`JsonHttp` wraps an HTTP client: every transport error, unexpected status or
non-JSON body becomes `UnexpectedResponseError`. Credentials travel only in the
`Authorization` header and never appear in messages.

### PostgreSQL

`adapters/postgresql` keeps candidate lists, outcomes, runs and batches in one
schema, created and upgraded by numbered SQL migrations. Every command checks
that the schema is at the version the tool expects.

| Table or view | Holds |
|---|---|
| `candidate_list`, `candidate` | Lists of candidates (id, form, partition). |
| `candidate_import_run`, `candidate_import`, `candidate_import_partition` | Every import run with its source, file counts, rows, expected total, result and failure; every file loaded, with its location, size, checksum, content hash and counts; what each file brought to each partition. |
| `target` | The targets registered for a list, with database, template, prerequisite and frontier. |
| `outcome` | One row per candidate and target that has a final outcome: status, reason, run, batch, time. |
| `partition_size`, `outcome_count` | Candidates per partition, and outcomes per target, partition and status. |
| `run`, `batch`, `batch_index_catch_up`, `health_snapshot` | Runs and their stop; batches with their counts, fetch time, purge latency, sequences, stop and full record; catch-up per index; health per batch. |
| `alert`, `progress` | Views over alert stops, and over the counters per list, target and partition. |
| `verification_pass`, `verification_run`, `verification_batch`, `verification_count`, `verification_finding` | Passes with scope, sampling, cursor and counts; verify runs and their stop; one row per check; checks and reappearances per pass and partition; one row per reappeared document, with its repair. |
| `report_*` | The reporting views: the read-only public contract for dashboards. |

- **Pending is implicit.** A candidate without an outcome row for a target is
  pending for it. Registering a target, at its first run, writes a single row,
  whatever the size of the list. A target whose database, template or
  prerequisite changed is refused; a related target needs its prerequisite
  registered first.
- **Counters.** `partition_size` and `outcome_count` are updated in the same
  statement that imports candidates or records outcomes, so `status` reads a
  few rows and never scans candidates or outcomes.
- **Hand-out.** Candidates are read in ascending (partition, candidate id)
  order in bounded windows, each checked for an outcome with one index probe,
  so the plan does not depend on table statistics. A related target walks the
  outcomes of its prerequisite instead. Each target keeps a frontier before
  which every candidate has an outcome; a run starts there, and moves it.
- **Recording.** Outcomes are inserted once (`ON CONFLICT DO NOTHING`), and only
  the rows actually inserted are counted, so a late or repeated record changes
  nothing. Run and batch records are inserted the same way.
- **Session.** All work goes through one session that reconnects after a lost
  connection, with a bounded number of attempts and exponential backoff. Each
  unit of work is one statement or one transaction, safe to repeat. After
  reconnecting, the session takes its run lock back; if another session took it
  meanwhile, the lock is reported lost and the run stops.
- **One run per target** is a session-level advisory lock, released by the
  database when the session ends, however the process ends.
- **Loading a file** streams its parsed candidates with `COPY` into a staging
  table and refuses contradictory duplicates. It then inserts the candidates
  (`ON CONFLICT DO NOTHING`), compares only the rows the insert left alone with
  the known candidate, one primary-key probe each, and refuses any change;
  counters, the frontier and the counts per partition come from the rows just
  inserted. All of it is one transaction, and no statement reads the candidate
  table beyond the file's own rows, so a file costs time and temporary space
  in proportion to itself. A new candidate that
  sorts before a target's frontier moves the frontier back. An import run holds
  a session-level advisory lock on its list.
- The source fingerprint is the list name: adding candidates to a list is
  expected and does not invalidate progress.
- **Verification.** Purged candidates are read from the outcome index one
  partition at a time; partitions, purge time and the sample are filters on
  that index scan, the sample being `hashtextextended(candidate_id, seed)`
  below a threshold. A check is one transaction that locks the pass row,
  compares its cursor with the check's starting cursor, then moves the cursor,
  adds the counts, inserts the check and the reappeared findings. Absent
  candidates leave no row: behind the cursor, in the scope and without a
  finding means absent. Sized samples take their population from the counters.

#### Reporting views

The `report_*` views are a read model published for dashboards, one per question: progress,
forecast, purge timeline, batch timing, index catch-up, application health, database counts,
runs, stops, the current state of each target, and verification passes, checks, runs and
reappeared documents. They are a contract: columns are added, never
renamed or removed; every other table and view may change. Two rules keep them cheap at any
scale:

- **Nothing is aggregated over history at read time.** Progress comes from the counters. Each
  executed batch stores the running totals of purged and settled candidates for its target, taken
  from the target row in the same insert, and each run the documents it purged; rates and the
  estimated completion are differences between two of these totals.
- **Time series read index ranges.** Batches, runs and health snapshots are indexed by list,
  target and time, and per-batch details (index catch-up) are looked up from the batches of the
  range by primary key.

Each run records the operating window open when it started and ended, or else the next one, so a
dashboard knows whether progress is expected without evaluating the schedule.

A dashboard role gets `USAGE` on the schema and `SELECT` on the reporting views only. The views
run with their owner's rights, so the role reads them without any right on the tables. Granting
verifies afterwards that the role reaches no table through `PUBLIC` or an inherited role, and
grants nothing otherwise.

### Candidate files

Local files are listed recursively in name order, hidden files left out, with
a SHA-256 checksum. Cloud Storage objects are listed under a prefix with the
checksum the service keeps (MD5, or CRC32C for composite objects) and read in
the generation that was listed, in chunks, through Application Default
Credentials; the client is an optional dependency loaded only for `gs://`
locations. A name ending in `.gz` is decompressed while it is read.

### Files

The CSV source reads the file once to build a sparse index of byte offsets per
partition and a SHA-256 fingerprint, then reads only the lines a batch needs.
Memory use does not depend on the number of candidates. It keeps no state: what
is pending follows from the executed batches in the audit log, so it cannot
serve a target with a prerequisite.

The JSON Lines audit log writes one run or batch record per line, with `fsync`,
in a file readable by its owner only. A lock file next to it ensures one run at
a time.

## Entry point

The CLI is the composition root: it reads the configuration, builds the
adapters and runs one use case per command. Its output is either text for a
terminal, or one JSON event per line with `severity`, `message` and `event`
(one `batch` event per batch, one `run_stopped` event per run; for `verify`, one
`verification_batch` event per check, a `batch` event per repair batch and one
`verification_stopped` event; for `import-candidates`, one `candidate_file`
event per file and one `import_finished` event; `error` events on standard
error), for log collectors. The exit code follows the run end:
`0` for finished and stopped alike, `2` for an alarm; `1` is a configuration or
usage error, and the exit code of an import whose expected total does not
match. The run end itself is in the `run_stopped` event and in the run record.

## Configuration

A YAML file holds one target, or several targets sharing everything but their
own name, database, document id template, requirement, eligibility rules and
watched indexes: one instance, candidate list, pace, schedule, compaction policy, thresholds and
records. Each target of a file becomes the same configuration as if it had a
file of its own; a command that works on a target names it (`--target`), while
migrations and imports use only the shared part. The whole file is validated at
startup, every target included, with every problem reported at once; a target
may only require one listed before it. Credentials, the database connection string and its password come from
environment variables named in the file. Nothing specific to an organisation, a
deployment, a form or a date appears in code.

## Deployment

The container image holds the package and its hash-locked dependencies only,
and runs as an unprivileged user. Everything that varies is supplied at run
time:

| Supplied at run time | How, on Cloud Run |
|---|---|
| Target configuration (windows included) | A Secret Manager secret mounted as a file, `/config/target.yaml`; each release pins the job to the version it uploaded. One file, and so one job, serves every target it holds. |
| CouchDB credentials, database password | Secret Manager secrets injected as the environment variables the configuration names. |
| Database connection string | A plain environment variable pointing at the Cloud SQL Unix socket under `/cloudsql/`. |
| Command and mode | The job's arguments: a dry run unless `--execute` and `--confirm-host` are both given. |

A Cloud Run Job runs one task, without retries, with an explicit task timeout.
Cloud Scheduler starts it; the tool itself decides, from its operating windows,
whether a batch may start. The build context and the upload to Cloud Build are
allowlists, so files holding credentials are never sent.
