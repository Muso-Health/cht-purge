# cht-purge

Permanently remove selected documents from the CouchDB database of a
[Community Health Toolkit](https://communityhealthtoolkit.org) (CHT) instance,
in small, monitored, resumable batches that leave the running application
unaffected.

You give it a list of candidate document ids and an eligibility policy. It
checks every candidate against the policy, purges the eligible ones through the
CouchDB `_purge` API, waits for every watched index to catch up, checks the
health of the cluster and of the application, records the outcome of every
candidate, pauses, and does it again, inside the operating windows you allow.
It stops at the first sign of trouble. Later, verification passes check that
purged documents have not been uploaded again by devices, and can purge them
again.

The candidate list and all run state live in PostgreSQL, queryable with
ordinary SQL and sized for tens of millions of candidates, with read-only
reporting views and a ready-made Grafana dashboard with alert rules. A CSV file and a
JSON Lines log can be used instead, for development or without a database.
The tool runs from a terminal, from any scheduler, or as a managed Cloud Run
Job on Google Cloud, deployed with one command.

## Why `_purge` and not delete

Deleting a CouchDB document does not remove it. It writes a new revision, a
*tombstone*, which stays in the database, in every index and in every replica
forever. Old data that has been deleted still takes disk space, still has to be
indexed, and still replicates.

`_purge` removes the document and all its revisions from the database, as if it
had never existed. Indexes drop it the next time they update. Replication does
not carry a purge to other databases or to devices: it applies to one database.
That makes purging the right tool for reducing the size of a large database,
and the reason it has to be done carefully:

- it cannot be undone, so the tool purges only what the policy allows and keeps
  a record of every id;
- every purge makes every index of the database do some work, so the tool
  purges in small batches and waits for the indexes before going on;
- CouchDB keeps a limited history of purges per shard, and an index that falls
  too far behind rebuilds from scratch, so the tool never lets an index fall
  more than one batch behind.

## Safety model

- **Dry run by default.** Without `--execute`, every step runs except the purge
  itself, which is reported as skipped.
- **Explicit target.** A real purge needs `--execute` and `--confirm-host`
  equal to the host name of the configured instance.
- **Short runs.** `--max-batches` defaults to 1. A batch holds at most 1000
  documents, and a run refuses to start if its batch size exceeds what the server
  accepts in one purge request (100 by default).
- **Strict eligibility.** A document is purged only if every rule holds for every
  live leaf revision, conflicts included. Missing, deleted, ineligible, duplicate
  and reserved (`_design/`, `_local/`) ids are skipped and recorded with the reason.
- **All revisions.** Every leaf revision is purged. The response must confirm
  each one, or the run stops.
- **Indexes first.** Before each purge, every watched index must have caught up
  with the database. After it, the tool waits until they have caught up again.
- **Stop on any doubt.** The run stops when a purge fails or is partial, when an
  index does not catch up in time or shows the backlog of a full rebuild, when the
  application is slow or failing, when a cluster node is missing, or on any
  unexpected response.
- **Compaction is not a rebuild.** Only tasks that build an index can signal a
  rebuild. Compactions the server runs on its own are recorded with the run;
  by configuration, a run either continues next to them or waits for them to
  end.
- **Resumable.** The outcome of each candidate (purged, absent, skipped) is
  recorded only once the purge response is verified. A rerun continues with the
  pending candidates, never purges twice and never counts twice; a document
  purged just before a crash is found missing and recorded as absent.
- **Related documents last.** A related document (such as `<id>-info` in
  another database) is processed only after its own document is purged or
  absent. When its own document was skipped, it is skipped too, with the reason.
- **Records before anything else.** If the database holding the records becomes
  unreachable, the tool reconnects a bounded number of times and otherwise
  stops (`records_unavailable`). A run whose end could not be recorded is
  closed as `abandoned`, with its reason, by the next run of its target.
- **Operating windows.** No batch starts outside the configured windows; a batch
  that has started always completes, index catch-up included.
- **One run at a time.** Each target is locked for the duration of a run.

## Quick start

Requires Python 3.12 and a CouchDB admin account on the instance.

```sh
python3.12 -m venv .venv
.venv/bin/pip install -e '.[postgresql]'     # add ,gcs to read candidate files from Cloud Storage
```

1. Export the candidates as CSV or JSON Lines files: one file, a folder of
   files or a Cloud Storage prefix, with an id, an optional form and a
   partition (for example the year) per candidate.
2. Copy `config/example.yaml`, then set the instance, database, candidate list,
   eligibility rules, watched indexes and operating windows. Every key is
   documented in the example; `config/example-targets.yaml` shows one file
   holding a second target for related documents, chosen with `--target`.
3. Put the CouchDB credentials and the PostgreSQL connection string in the
   environment variables the configuration names (see `.env.example`).
4. Prepare, check, look, then try:

```sh
cht-purge migrate  --config my-target.yaml    # create or upgrade the PostgreSQL schema
cht-purge import-candidates --config my-target.yaml --source export/   # or gs://bucket/export/
cht-purge validate --config my-target.yaml    # configuration, credentials, candidates
cht-purge plan     --config my-target.yaml    # progress and the next batch (no CHT access)
cht-purge health   --config my-target.yaml    # read-only health snapshot
cht-purge run      --config my-target.yaml    # dry run of one batch
cht-purge run      --config my-target.yaml --execute --confirm-host cht.example.org
cht-purge status   --config my-target.yaml    # progress, rate, window, alerts
cht-purge verify   --config my-target.yaml --sample-size 1000   # purged documents still absent?
```

Without PostgreSQL, install with `pip install -e .`, set `candidates.type: csv`
and an `audit.directory`, and skip the first two commands.

`--log-format json` prints one JSON event per line (one per batch, one per
stop), for log collectors.

| Exit code | Meaning |
|---|---|
| `0` | A normal ending: finished (nothing left to purge), or a clean stop (batch limit, window closed, maximum duration). The `run_stopped` log event and the run record say which (`end`). |
| `2` | Alarm: the run stopped on an alert, or the health check failed. |
| `1` | Configuration, usage or record-keeping error. |
| `130` | Interrupted by the operator (`Ctrl+C`). |

## On Google Cloud

The tool ships as a small, non-root container image. `./release.sh <env>`
builds it, deploys it as a Cloud Run Job started by Cloud Scheduler, with
PostgreSQL on Cloud SQL, credentials and the target configuration in Secret
Manager, and then runs a read-only smoke check. Every non-secret setting comes
from `config/<env>.env` (see `config/example.env` and
`config/example-production.env`). The job does a dry run unless that file
explicitly says otherwise, with the confirmed host name.

- `./release.sh <env> --config-only` publishes a changed target configuration
  (windows, pace, thresholds) without rebuilding or redeploying.
- `./release.sh <env> --image <...@sha256:digest>` deploys an image already
  built and tested elsewhere. Production environments accept nothing else.

See [Deploying on Google Cloud](docs/operations.md#deploying-on-google-cloud).

## Monitoring in Grafana

`deploy/grafana/` holds a dashboard, its PostgreSQL data source and four alert
rules, as Grafana provisioning files (Grafana 10.0 or later, no plugins). They
read the [reporting views](docs/reporting.md) through a role that can read
nothing else (`cht-purge grant-reporting`). `make grafana-preview` shows the
dashboard locally with synthetic data. The team running Grafana needs only
[the handover note](docs/grafana-handover.md).

Read [docs/operations.md](docs/operations.md) before the first real purge.

## Documentation

- [docs/architecture.md](docs/architecture.md): layers, ports, invariants.
- [docs/operations.md](docs/operations.md): setting up PostgreSQL, importing
  candidate files (local or Cloud Storage, CSV or JSON Lines), running a pilot, operating windows and scheduling, deploying on
  Google Cloud, reading progress with SQL, the Grafana dashboard, reacting to
  each stop reason, verifying purged documents and repairing them, known limits.
- [docs/reporting.md](docs/reporting.md): the reporting views, the public
  read-only contract for dashboards.
- [docs/grafana-handover.md](docs/grafana-handover.md): installing the
  dashboard and alerts on an existing Grafana.
- [CONTRIBUTING.md](CONTRIBUTING.md): development setup and conventions.
- [BACKLOG.md](BACKLOG.md): what is deliberately left out or unresolved.

## Licence

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
