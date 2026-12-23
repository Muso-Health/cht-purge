# Runbook: test environment and first pilot

This runbook deploys the tool to the `test` environment of project `musohealth`
and runs the first pilot on the CHT test instance
`https://cht.mali.test.musohealth.app`, over every year before 2017: for each
target a dry run, one real batch, ten more, then the rest of those years, and
afterwards a verification sample and a progress check.

Every command is complete. Run them in order, from the root of this repository,
in a bash shell. Each one is marked:

- **reads**: changes nothing;
- **creates** or **changes**: what it creates or changes.

## What is deployed

| Item | Value |
|---|---|
| Project, region of the job | `musohealth`, `europe-west1` |
| Image repository | `europe-west1-docker.pkg.dev/musohealth/cht-purge`, image `cht-purge` |
| Cloud Run Job | `cht-purge-test`, running as `cht-purge-test-run@musohealth.iam.gserviceaccount.com` |
| Scheduler | `cht-purge-test`, as `cht-purge-test-scheduler@musohealth.iam.gserviceaccount.com`; **paused, so not created** |
| Database | Cloud SQL `musohealth:us-central1:test` (PostgreSQL 14), database `cht_purge_test`, user `cht_purge_test`, schema `cht_purge` |
| Secrets | `cht-purge-test-couch-username`, `cht-purge-test-couch-password`, `cht-purge-test-db-password`, `cht-purge-test-target-config` |
| Candidates | `gs://couchdb_purge_mali_candidates/home_visit/`, JSON Lines, 25534416 rows expected |
| Constants | `config/test.env` (git-ignored) |
| Target configuration | `config/test.yaml` (git-ignored), mounted in the job as `/config/target.yaml` |

`config/test.yaml` holds two targets on one candidate list, `home-visit`:

| Target | Database | Document id | Eligible when | Watched indexes |
|---|---|---|---|---|
| `document` | `medic` | `<id>` | `type` is `data_record`, `form` is `home_visit`, `reported_date` (epoch ms) before 2026-12-01T00:00:00Z | views `medic`, `medic-admin`, `medic-client`, `medic-conflicts`, `medic-sms`, `deletion`; Nouveau `medic/contacts_by_freetext`, `medic/docs_by_replication_key`, `medic/reports_by_freetext` |
| `info` | `medic-sentinel` | `<id>-info` | `type` is `info`, and the candidate's `document` outcome is purged or absent | view `sentinel` |

Pace: batches of 100, a 10 s pause, 8 documents fetched in parallel. No operating
window. Default thresholds, except the Sentinel backlog: a run of either target
stops above 1000. No batch starts while the target database or one of its
indexes is being compacted (at most 3600 s of waiting); a compaction listed
without progress for 600 s, such as one suspended outside the server's
compaction window, is not waited for. The job's own arguments run one dry-run batch of `document`
within the years up to 2016 (`PURGE_MODE=dry-run`, `MAX_BATCHES=1`,
`WHEN_CLOSED=stop`, `UP_TO_PARTITION=2016`); every other command below passes
its own arguments, for that execution only.

Every pilot command below carries `--up-to-partition,2016`. Partitions are the
`reported_year` values, in text order, so the limit admits every year up to and
including 2016, and no batch ever starts in 2017 or later.

## 0. Before you start

```sh
git status --short
```
**Reads.** Must print nothing: `release.sh` builds from a clean commit.
`config/test.env` and `config/test.yaml` are git-ignored and do not count.

```sh
.venv/bin/cht-purge check-config --config config/test.yaml
```
**Reads.** Checks the target configuration offline. It must end with
`targets=document,info`.

```sh
gcloud auth login
```
**Changes** your local gcloud credentials only. Skip it if you are already
logged in. The account needs the Owner role on `musohealth`, or rights to
enable services, manage IAM, service accounts, secrets, Artifact Registry,
Cloud Build, Cloud Run, Cloud Scheduler and Cloud SQL. It also needs rights to
change IAM on the bucket `couchdb_purge_mali_candidates`.

Define a helper that prints the output of the latest execution of the job.
Paste it once per shell session:

```sh
job_output() {
  local execution
  execution="$(gcloud run jobs executions list --job cht-purge-test --project musohealth \
    --region europe-west1 --sort-by '~metadata.creationTimestamp' --limit 1 \
    --format 'value(metadata.name)')"
  echo "== execution $execution"
  gcloud logging read --project musohealth --freshness 1d --order asc \
    "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"cht-purge-test\" AND labels.\"run.googleapis.com/execution_name\"=\"$execution\"" \
    --format 'value(jsonPayload.message,textPayload)'
}
```
**Reads** when called. Logs can take up to a minute to arrive. If the last
lines are missing, run `job_output` again.

## 1. One-time setup

### Services and image repository

```sh
gcloud services enable run.googleapis.com cloudscheduler.googleapis.com \
  cloudbuild.googleapis.com artifactregistry.googleapis.com \
  secretmanager.googleapis.com sqladmin.googleapis.com logging.googleapis.com \
  --project musohealth
```
**Changes**: enables these APIs on `musohealth`. APIs already enabled are left
as they are.

```sh
gcloud artifacts repositories create cht-purge --repository-format docker \
  --location europe-west1 --project musohealth
```
**Creates** the Docker repository `cht-purge` in `europe-west1`.

### Build permissions

```sh
BUILD_SA="$(gcloud builds get-default-service-account --project musohealth \
  --format 'value(serviceAccountEmail)')"; BUILD_SA="${BUILD_SA##*/}"; echo "$BUILD_SA"
```
**Reads**: the service account Cloud Build uses in this project. It goes into
the next two commands.

```sh
gcloud artifacts repositories add-iam-policy-binding cht-purge --location europe-west1 \
  --project musohealth --role roles/artifactregistry.writer --member "serviceAccount:$BUILD_SA"
```
**Changes IAM**: the build account may push to `cht-purge`.

```sh
gcloud projects add-iam-policy-binding musohealth --role roles/logging.logWriter \
  --member "serviceAccount:$BUILD_SA" --condition None
```
**Changes IAM**: the build account may write build logs. The build logs to
Cloud Logging only.

### Service accounts

```sh
gcloud iam service-accounts create cht-purge-test-run --project musohealth \
  --display-name "cht-purge test job"
```
**Creates** the service account the job runs as.

```sh
gcloud iam service-accounts create cht-purge-test-scheduler --project musohealth \
  --display-name "cht-purge test scheduler"
```
**Creates** the service account Cloud Scheduler will use to start the job.

```sh
gcloud projects add-iam-policy-binding musohealth --role roles/cloudsql.client \
  --member serviceAccount:cht-purge-test-run@musohealth.iam.gserviceaccount.com --condition None
```
**Changes IAM**: the job may connect to Cloud SQL.

### Secrets

```sh
for s in couch-username couch-password db-password target-config; do
  gcloud secrets create cht-purge-test-$s --replication-policy automatic --project musohealth
done
```
**Creates** the four secrets, with no value yet.

```sh
read -rsp 'CouchDB admin user name: ' v && echo && printf %s "$v" | \
  gcloud secrets versions add cht-purge-test-couch-username --data-file=- --project musohealth; unset v
```
**Changes**: stores the CHT/CouchDB admin user name as the first version of the
secret. You type the value at the prompt. It is not echoed and does not reach
the shell history.

```sh
read -rsp 'CouchDB admin password: ' v && echo && printf %s "$v" | \
  gcloud secrets versions add cht-purge-test-couch-password --data-file=- --project musohealth; unset v
```
**Changes**: stores that user's password, in the same way.

```sh
v="$(openssl rand -base64 33 | tr -d '/+=\n')" && printf %s "$v" | \
  gcloud secrets versions add cht-purge-test-db-password --data-file=- --project musohealth; unset v
```
**Changes**: generates a random database password and stores it. Nobody types
it or sees it.

```sh
for s in couch-username couch-password db-password target-config; do
  gcloud secrets add-iam-policy-binding cht-purge-test-$s --project musohealth \
    --role roles/secretmanager.secretAccessor \
    --member serviceAccount:cht-purge-test-run@musohealth.iam.gserviceaccount.com
done
```
**Changes IAM**: the job may read the four secrets, and nobody else gains
anything.

### Database and user

```sh
gcloud sql databases create cht_purge_test --instance test --project musohealth
```
**Creates** the database `cht_purge_test` on the existing instance `test`.

```sh
gcloud sql users create cht_purge_test --instance test --project musohealth \
  --password "$(gcloud secrets versions access latest --secret cht-purge-test-db-password --project musohealth)"
```
**Creates** the database user `cht_purge_test`, with the generated password
read from the secret. The password does not reach the shell history. The tool
creates its schema `cht_purge` itself, at the release.

### Candidate bucket

```sh
gcloud storage buckets add-iam-policy-binding gs://couchdb_purge_mali_candidates \
  --member serviceAccount:cht-purge-test-run@musohealth.iam.gserviceaccount.com \
  --role roles/storage.objectViewer
```
**Changes IAM** on the bucket: the job may list and read its objects, and
nothing more.

## 2. First full release

```sh
./release.sh test
```
**Creates and changes**, in this order:

1. checks every constant, the target configuration, the confirmed host and the
   job target, before any call to Google Cloud;
2. checks that the four secrets exist;
3. builds the image on Cloud Build from the current commit and pushes it;
4. uploads `config/test.yaml` as version 1 of `cht-purge-test-target-config`;
5. deploys the job `cht-purge-test` by digest, in dry run, one batch of
   `document`;
6. creates no schedule, because `SCHEDULER_STATE=paused`;
7. runs `migrate`, which creates the schema `cht_purge` in `cht_purge_test`;
8. runs `validate` and `health` for `document`, then for `info`. Both are
   read-only.

It ends with `deployed image …@sha256:…` and appends that line to
`releases/test.log`. If the environment already exists, the same command upgrades it: new image,
new configuration version, refreshed job arguments, pending migrations, smoke
check. If a smoke check fails, the release stops there with the
job already deployed. Run `job_output` to read why, fix the cause, and run
`./release.sh test` again.

If the build fails on reading its source, with `storage.objects.get` in the
error, give the build account read access to the source bucket and release
again:

```sh
gcloud storage buckets add-iam-policy-binding gs://musohealth_cloudbuild \
  --member "serviceAccount:$BUILD_SA" --role roles/storage.objectViewer
```
**Changes IAM** on the Cloud Build source bucket. Run it only in that case.

```sh
gcloud run jobs add-iam-policy-binding cht-purge-test --region europe-west1 --project musohealth \
  --role roles/run.invoker \
  --member serviceAccount:cht-purge-test-scheduler@musohealth.iam.gserviceaccount.com
```
**Changes IAM**: the scheduler account may start this job. Nothing uses it
until a release with `SCHEDULER_STATE=enabled` creates the schedule.

```sh
job_output
```
**Reads**: the output of the last smoke check (`health` of `info`): nodes,
response time, error rate, Sentinel backlog and the state of the `sentinel`
index.

## 3. Importing the candidates

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=import-candidates,--config,/config/target.yaml,--log-format,json,--source,gs://couchdb_purge_mali_candidates/home_visit/,--expected-total,25534416
```
**Changes the database**: loads every file under the prefix into the list
`home-visit`, one file per transaction. Empty files are skipped and counted.
Files already loaded by an earlier import, recognised by location, size and
checksum, are skipped: after an import that failed or timed out, this same
command resumes with the first file not loaded. A file that failed left nothing
behind and is loaded from its first row. Each file costs time in proportion to
its own rows, whatever the list already holds. If the execution stops early
(task timeout of 6 hours, lost terminal), run the same command again. It fails
if the rows of all files differ from 25534416.

```sh
job_output
```
**Reads**: one line per file (`already loaded` for those skipped), then the
summary: files listed, loaded now, already loaded and empty, rows per partition
and in total over every file, and `expected total 25534416: matches`.

To follow a long import from another terminal, without waiting for the
execution to end:

```sh
gcloud logging read --project musohealth --freshness 1h --order desc --limit 3 \
  'resource.type="cloud_run_job" AND resource.labels.job_name="cht-purge-test" AND jsonPayload.event="candidate_file"' \
  --format 'value(timestamp,jsonPayload.message)'
```
**Reads**: the last three files loaded.

## 4. Pilot of the `document` target

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=status,--config,/config/target.yaml,--log-format,json,--target,document
job_output
```
**Reads**: candidates per year, all pending. Note the total of the years up to
2016: it is the size of the pilot.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=plan,--config,/config/target.yaml,--log-format,json,--target,document,--up-to-partition,2016
job_output
```
**Reads**, without contacting CHT: `next batch 1: partition <year>, 100
candidate(s)` and their ids, with a year up to 2016. If it says `nothing left to
purge up to partition 2016`, the list holds no candidate before 2017: stop here.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,document,--up-to-partition,2016,--max-batches,1
job_output
```
**Changes the run records only. Nothing is purged.** This is the dry run.
Expect:

- `mode: DRY RUN` and `only partitions up to 2016`;
- one `batch 1 [<year> …]` line with `purged 0`, the discarded ids by reason,
  `purge skipped_dry_run`, and the catch-up time of each watched index;
- `stopped: max_batches_reached`.

The first run also registers the `document` target. If eligible documents are
discarded as `ineligible`, or a watched index is reported `LATE` or missing,
stop: fix `config/test.yaml`, run `./release.sh test --config-only`, and repeat
this step.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,document,--up-to-partition,2016,--max-batches,1,--execute,--confirm-host,cht.mali.test.musohealth.app
job_output
```
**Purges** at most 100 `home_visit` reports of the earliest year from `medic`,
for good. Expect:

- `mode: EXECUTE`;
- a batch line with `purge completed` and `purged` equal to the eligible count;
- every index caught up;
- `stopped: max_batches_reached`.

The execution fails (exit code 2) on any alarm, and the line `ALERT stopped:
<reason>` names it. React as described in `docs/operations.md`, under
"Reacting to stop reasons". Check the CHT test instance yourself before going
on.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,document,--up-to-partition,2016,--max-batches,10,--execute,--confirm-host,cht.mali.test.musohealth.app
job_output
```
**Purges** up to 1000 more reports from years up to 2016. Read the duration of
each batch: the time between two `batch` lines, the 10 s pause included, and
how much of it is index catch-up. Check the application again.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,document,--up-to-partition,2016,--max-batches,500,--execute,--confirm-host,cht.mali.test.musohealth.app
job_output
```
**Purges** up to 50,000 more reports from years up to 2016. At about 30 s per
batch, 500 batches take some 4 hours, within the 6-hour task timeout. If the
batches above took longer, lower `--max-batches,500` so that 500 × the batch
duration stays under 5 hours. Repeat this command until it ends with
`stopped: partition_limit_reached` (nothing pending up to 2016; the detail
names the year of the next pending candidate) or `stopped:
candidates_exhausted` (nothing pending at all). Every repetition resumes where
the last one stopped, and never starts a batch in 2017 or later.

## 5. Pilot of the `info` target

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=plan,--config,/config/target.yaml,--log-format,json,--target,info,--up-to-partition,2016
job_output
```
**Reads**: the next batch of `info`, made of the candidates whose document was
purged, or found absent, in the earliest year. Their ids are shown without
`-info`.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,info,--up-to-partition,2016,--max-batches,1
job_output
```
**Changes the run records only. Nothing is purged.** This is the dry run of
`info`. It registers the target. Expect `mode: DRY RUN`, one batch over
`medic-sentinel` with `purge skipped_dry_run`, the `sentinel` index caught up,
and `stopped: max_batches_reached`.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,info,--up-to-partition,2016,--max-batches,1,--execute,--confirm-host,cht.mali.test.musohealth.app
job_output
```
**Purges** the matching `<id>-info` documents from `medic-sentinel`, for good.
Expect `purge completed`, `purged` equal to the eligible count, and
`stopped: max_batches_reached`.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,info,--up-to-partition,2016,--max-batches,10,--execute,--confirm-host,cht.mali.test.musohealth.app
job_output
```
**Purges** the `-info` documents of up to 1000 more candidates. Watch the
Sentinel backlog in the health lines: a run stops with `sentinel_backlog` above
1000.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=run,--config,/config/target.yaml,--log-format,json,--target,info,--up-to-partition,2016,--max-batches,500,--execute,--confirm-host,cht.mali.test.musohealth.app
job_output
```
**Purges** the `-info` documents of up to 50,000 more candidates. Repeat until
it ends with `stopped: candidates_exhausted` or `stopped:
partition_limit_reached`. `info` only takes candidates whose `document` outcome
is settled, so once `document` has finished the years up to 2016, `info` runs
out at the same place. A candidate whose document was skipped gets the outcome
`skipped` for `info` too, with that reason, and its `-info` document stays.

## 6. Verification sample

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=verify,--config,/config/target.yaml,--log-format,json,--target,document,--sample-size,100
job_output
```
**Changes the verification records only. Nothing is purged.** Checks that a
sample of about 100 purged documents are still absent from `medic`. Expect
`pass complete: N checked, N still absent, 0 reappeared`.

The check first tries one bulk request (`POST /medic/_all_docs`). That request
has not yet been tried against a real instance. If the instance refuses it,
the pass falls back to one request per document. Each check line names the
method used, `(bulk)` or `(per_document)`.

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=verify,--config,/config/target.yaml,--log-format,json,--target,info,--sample-size,100
job_output
```
**Changes the verification records only.** The same check for the `-info`
documents in `medic-sentinel`.

Running the same command again only reports the result of the completed pass.
Repeat the check a few days later with `--new-pass` added, to see whether
devices have sent any document back.

## 7. Reading the result

```sh
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=status,--config,/config/target.yaml,--log-format,json,--target,document
job_output
gcloud run jobs execute cht-purge-test --project musohealth --region europe-west1 --wait \
  --args=status,--config,/config/target.yaml,--log-format,json,--target,info
job_output
```
**Reads**, without contacting CHT. For each target:

- one line per year with `total`, `purged`, `absent` (already gone when its
  batch came), `skipped` (kept, with a reason) and `pending`, plus the percent
  done. Only the years up to 2016 move, and once the pilot is through they
  show `pending 0`;
- `rate (latest run)` and `estimated completion`. After one batch these say
  little;
- `last stopped: partition_limit_reached (…)`, or the reason of the last
  stop, and under `last alerts` any alarm;
- the last verification pass and its result.

The same figures are in the reporting views (`docs/reporting.md`). Record the
digest from `tail -n 1 releases/test.log`: it is the image that a production
release promotes.
