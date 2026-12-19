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
  CouchDB 3.x, the CHT API, CSV files, JSON Lines files, the system clock, and
  in-memory fakes.
- **Entry point** (`cht_purge.cli`): configuration loading, the composition root
  that wires adapters to use cases, and terminal rendering.

`tests/test_architecture.py` enforces the dependency rule.

## Domain

| Concept | Module | Meaning |
|---|---|---|
| Candidate id, document id, revision | `identifiers` | A candidate id comes from the candidate source. A `DocumentIdTemplate` maps it to the id of the document to purge. |
| Sequence number | `identifiers` | A CouchDB sequence, integer or `<number>-<opaque>`; only the number is compared. |
| Stored document, leaf | `documents` | A document as fetched: every leaf revision, conflicts and deleted leaves included. |
| Eligibility policy, rule, verdict | `eligibility` | Field equality, membership and date-before rules. A document is eligible when every rule holds for every live leaf. |
| Batch size, selection, discard | `batch` | Which fetched documents are purged, and why each other candidate was discarded. |
| Purge verification | `batch` | Compares what was requested with what the purge response confirms. |
| Database info, watched index, index state, index lag | `indexes` | What the database and each index report, and how far each index is behind. |
| Catch-up policy | `indexes` | When an index counts as caught up, and when its backlog signals a full rebuild. |
| Health snapshot, thresholds | `health` | Cluster membership, node state, indexer tasks, application probes, and the limits that stop a run. |
| Stop, stop reason | `stop` | Why a run ended; every reason but two is an alert. |
| Batch record | `audit` | The append-only record of one batch. |
| Checkpoint, partition, purge run | `run` | Where the next batch starts, derived from the records; the run aggregate that hands out batch positions and decides when to stop. |
| Status summary | `progress` | Progress per partition, rate, estimated completion and alerts, derived from the records. |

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
7. The checkpoint moves only when an executed batch has completed its purge step
   (purged everything requested, or had nothing to purge). Dry runs never move it.
8. A run never resumes against a candidate source whose fingerprint differs from
   the one recorded with the progress.
9. Any alert stops the run before the next purge, and a stop is never replaced
   by a later one.
10. Ids starting with `_` are never purged.

## Application

### Ports

| Port | Responsibility | Adapters |
|---|---|---|
| `CandidateSource` | Candidate ids in ordered partitions; a fingerprint of its content. | `CsvCandidateSource`, `InMemoryCandidateSource` |
| `DocumentStore` | Database info, documents with every leaf revision, purge. | `CouchDB3DocumentStore`, `InMemoryDocumentStore` |
| `IndexMonitor` | Current state of each watched index, read without querying it. | `CouchDB3IndexMonitor`, `InMemoryIndexMonitor` |
| `ClusterHealthProbe` | Membership, per-node state, running indexer tasks. | `CouchDB3ClusterHealth`, `InMemoryClusterHealth` |
| `ApplicationHealthProbe` | Response time, error rate, sentinel backlog of the application. | `CHTApplicationHealth`, `InMemoryApplicationHealth` |
| `AuditLog` | Append-only records, exclusive hold for one run. | `JsonlAuditLog`, `InMemoryAuditLog` |
| `Clock` | Current time, monotonic time, sleeping. | `SystemClock`, `FakeClock` |

Together, the two health probes cover system health: one for the database
cluster, one for the application in front of it. Each can change on its own.

An adapter reports any response outside its contract by raising
`UnexpectedResponseError`. The use cases turn it into a stop.

### Use cases

| Use case | What it does |
|---|---|
| `PlanRun` | Builds a purge run from the recorded checkpoint, refusing a changed candidate source; previews the next batch. |
| `ExecuteNextBatch` | Runs one batch at the run's next position and appends its record. |
| `RunUntilStopped` | Holds the audit log, checks health, then runs batches with a pause between them until a stop. |
| `CheckHealth` | Read-only snapshot of cluster, application and index state against the thresholds. |
| `ReportStatus` | Progress, rate, estimated completion, last alerts and last stop, from the records. |

### One batch

1. Take the next candidates of the current partition (at most the batch size).
2. Wait until every watched index has caught up (invariant 6), or stop.
3. Fetch the documents with every leaf revision.
4. Select the eligible documents; record each discarded candidate with its reason.
5. Purge, unless this is a dry run or nothing is eligible; verify the response.
6. Wait until every watched index has caught up with the purge, timing each index.
7. Take a health snapshot and assess it against the thresholds.
8. Let the run aggregate decide whether to stop; append the record.
9. Pause, unless the run has stopped.

Reading database info goes through `POST /_dbs_info`, which works behind
proxies that do not expose `GET /{db}`.

## Adapters

Adapters for one CouchDB major version live in their own package
(`adapters/couchdb3`). Another version is a new package implementing the same
ports, chosen in the composition root; existing adapters do not change. The
same holds for candidate sources: an analytical store is a new
`CandidateSource` implementation.

`JsonHttp` wraps an HTTP client: every transport error, unexpected status or
non-JSON body becomes `UnexpectedResponseError`. Credentials travel only in the
`Authorization` header and never appear in messages.

The CSV source reads the file once to build a sparse index of byte offsets per
partition and a SHA-256 fingerprint, then reads only the lines a batch needs.
Memory use does not depend on the number of candidates.

The JSON Lines audit log writes one record per line, with `fsync`, in a file
readable by its owner only. A lock file next to it ensures one run at a time.

## Configuration

One YAML file per target, validated at startup with every problem reported at
once. Credentials come from environment variables named in the file. Nothing
specific to an organisation, a deployment, a form or a date appears in code.
