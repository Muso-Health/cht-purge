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
  that wires adapters to use cases, and terminal rendering.

`tests/test_architecture.py` enforces the dependency rule, and keeps the
PostgreSQL driver inside its adapter package.

## Domain

| Concept | Module | Meaning |
|---|---|---|
| Candidate id, document id, revision | `identifiers` | A candidate id comes from the candidate source. A `DocumentIdTemplate` maps it to the id of the document to purge. |
| Sequence number | `identifiers` | A CouchDB sequence, integer or `<number>-<opaque>`; only the number is compared. |
| Candidate, candidate slice, cursor | `candidates` | A candidate with its partition, form and the outcome of its prerequisite; the candidates of one batch, all from one partition; where the next slice starts. |
| Target | `targets` | One database and document id template purged for every candidate, with an optional prerequisite target. |
| Outcome, outcome status | `outcomes` | What happened to a candidate for a target: pending, purged, absent or skipped, with the reason, run, batch and time. |
| Stored document, leaf | `documents` | A document as fetched: every leaf revision, conflicts and deleted leaves included. |
| Eligibility policy, rule, verdict | `eligibility` | Field equality, membership and date-before rules. A document is eligible when every rule holds for every live leaf. |
| Batch size, selection, discard | `batch` | Which fetched documents are purged, and why each other candidate was discarded. |
| Purge verification | `batch` | Compares what was requested with what the purge response confirms. |
| Pace | `pace` | Batch size, pause between batches and fetch concurrency. |
| Schedule, window, exclusion, window state | `schedule` | When batches may start and at what pace; the gate that decides, before each batch, to proceed, wait or stop. |
| Database info, watched index, index state, index lag | `indexes` | What the database and each index report, and how far each index is behind. |
| Catch-up policy | `indexes` | When an index counts as caught up, and when its backlog signals a full rebuild. |
| Health snapshot, thresholds | `health` | Cluster membership, node state, indexer tasks, application probes, and the limits that stop a run. |
| Stop, stop reason | `stop` | Why a run ended. Normal ends: batch limit, candidates exhausted, window closed, maximum duration, operator interruption. Every other reason is an alert. |
| Batch record, run record | `audit` | The record of one batch, and of one run with its stop reason. |
| Purge run, checkpoint | `run` | The run aggregate: batch numbering, the in-run cursor, the batch limit and the stop. The checkpoint derives the consumed offsets of a source without state from its records. |
| Partition progress, status summary | `progress` | Purged, absent, skipped and pending per partition; rate, estimated completion and alerts. |

### Invariants

1. A batch holds between 1 and 100 candidates, all from one partition.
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
8. An outcome only ever moves a candidate out of pending. A late or repeated
   record changes nothing, so nothing is counted twice. A document purged but
   not recorded (the process died in between) is found missing by the next run
   and recorded as absent, never purged again.
9. A related document is processed only for candidates whose own document
   outcome is purged or absent.
10. No batch starts outside an operating window or after the run's deadline.
    A batch that has started completes, index catch-up included.
11. A run never resumes against a candidate source whose fingerprint differs from
    the one recorded with the progress.
12. Any alert stops the run before the next purge, and a stop is never replaced
    by a later one.
13. Only one run at a time holds a target.
14. Ids starting with `_` are never purged.

## Application

### Ports

| Port | Responsibility | Adapters |
|---|---|---|
| `CandidateSource` | Hands out the next pending candidates of a target, one partition at a time, in partition order; keeps outcomes; reports progress; fingerprints its content. | `PostgresCandidateSource`, `CsvCandidateSource`, `InMemoryCandidateSource` |
| `DocumentStore` | Database info, documents with every leaf revision (fetched with bounded concurrency), purge. | `CouchDB3DocumentStore`, `InMemoryDocumentStore` |
| `IndexMonitor` | Current state of each watched index, read without querying it. | `CouchDB3IndexMonitor`, `InMemoryIndexMonitor` |
| `ClusterHealthProbe` | Membership, per-node state, running indexer tasks. | `CouchDB3ClusterHealth`, `InMemoryClusterHealth` |
| `ApplicationHealthProbe` | Response time, error rate, sentinel backlog of the application. | `CHTApplicationHealth`, `InMemoryApplicationHealth` |
| `AuditLog` | Runs and batches of one target, the queries `status` needs, and an exclusive hold for one run. | `PostgresAuditLog`, `JsonlAuditLog`, `InMemoryAuditLog` |
| `Clock` | Current time, monotonic time, sleeping. | `SystemClock`, `FakeClock` |

Together, the two health probes cover system health: one for the database
cluster, one for the application in front of it. Each can change on its own.

An adapter reports any response outside its contract by raising
`UnexpectedResponseError`. The use cases turn it into a stop.

### Use cases

| Use case | What it does |
|---|---|
| `PlanRun` | Starts a purge run numbered after the last recorded batch, refusing a changed candidate source; previews the next batch. |
| `ExecuteNextBatch` | Runs one batch on the candidates it is given, at the given pace, records their outcomes and appends the batch record. |
| `RunUntilStopped` | Holds the target, records the run, asks the schedule gate before each batch, checks health before the first batch and after every wait, runs batches with a pause between them until a stop, and records the stop. |
| `CheckHealth` | Read-only snapshot of cluster, application and index state against the thresholds. |
| `ReportStatus` | Progress per partition, rate, estimated completion, current window, last alerts and last stop. |

### One batch

1. The schedule gate allows the batch and sets its pace, or the run waits or stops.
2. Take the next pending candidates of the current partition (at most the batch size).
3. Wait until every watched index has caught up (invariant 6), or stop.
4. Fetch the documents with every leaf revision; candidates blocked by their
   prerequisite are not fetched.
5. Select the eligible documents; record each discarded candidate with its reason.
6. Purge, unless this is a dry run or nothing is eligible; verify the response.
7. Record the outcomes (invariant 7).
8. Wait until every watched index has caught up with the purge, timing each index.
9. Take a health snapshot and assess it against the thresholds.
10. Let the run aggregate decide whether to stop; append the record.
11. Pause, unless the run has stopped.

Reading database info goes through `POST /_dbs_info`, which works behind
proxies that do not expose `GET /{db}`.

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
| `candidate_list`, `candidate`, `candidate_import` | Lists of candidates (id, form, partition) and every import, with file hash and counts. |
| `target` | The targets registered for a list, with database, template and prerequisite. |
| `outcome` | One row per candidate and target: status, reason, run, batch, time. Pending rows are indexed separately for fast hand-out. |
| `run`, `batch`, `batch_index_catch_up`, `health_snapshot` | Runs and their stop; batches with their counts, purge latency, sequences, stop and full record; catch-up per index; health per batch. |
| `alert`, `progress` | Views over alert stops, and over outcome counts per list, target and partition. |

- A target is registered by its first run: it gets a pending outcome for every
  candidate, and each later import adds pending outcomes for it. A target whose
  database, template or prerequisite changed is refused.
- Candidates are handed out in ascending (partition, candidate id) order with a
  keyset cursor over pending outcomes. The prerequisite rule is applied in the
  query and again by the domain.
- Outcomes are written with a conditional update that only touches pending rows.
- One run per target is a session-level advisory lock, released by the database
  when the session ends, however the process ends.
- `import-candidates` streams the file with `COPY` into a staging table, refuses
  empty ids, contradictory duplicates and any change to a known candidate, then
  inserts only new candidates, all in one transaction.
- The source fingerprint is the list name: adding candidates to a list is
  expected and does not invalidate progress.

### Files

The CSV source reads the file once to build a sparse index of byte offsets per
partition and a SHA-256 fingerprint, then reads only the lines a batch needs.
Memory use does not depend on the number of candidates. It keeps no state: what
is pending follows from the executed batches in the audit log, so it cannot
serve a target with a prerequisite.

The JSON Lines audit log writes one run or batch record per line, with `fsync`,
in a file readable by its owner only. A lock file next to it ensures one run at
a time.

## Configuration

One YAML file per target, validated at startup with every problem reported at
once. Credentials and the database connection string come from environment
variables named in the file. Nothing specific to an organisation, a deployment,
a form or a date appears in code.
