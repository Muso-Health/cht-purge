#!/usr/bin/env bash
# Load the rows of a BigQuery table as candidates into the database of one deployment.
#
#   ./import-bigquery.sh <env> --table <project.dataset.table> --staging <gs://bucket/folder/>
#   ./import-bigquery.sh <env> --table <project.dataset.table> --export <gs://bucket/folder/export/>
#   ./import-bigquery.sh <env> --table <project.dataset.table> --check <execution>
#
#   --staging          where the table is exported to, in a new folder for every export
#   --export           load an export already made by this script instead (after a failed import)
#   --check            compare the counts of an import started earlier; starts nothing
#   --id-column        column holding the full document id (default: uuid)
#   --partition-column DATE, DATETIME or TIMESTAMP column; its year is the partition (default: year)
#   --list             candidate list to load into (default: task)
#   --bigquery-project project the queries run in (default: the table's project)
#
# It counts the table, exports it as JSON Lines and starts `cht-purge import-candidates` in a
# Cloud Run Job of its own, <JOB_NAME>-import, then returns: nothing keeps running on this machine.
# The purge job, its configuration and its schedule are not touched. Once the import has ended,
# --check compares the rows of the table, of the export and of the import, per partition, and
# exits 1 if any of them differ, 3 if the import is still running.
# Importing again adds no candidate twice: those the list already holds are counted as known.
# It purges nothing and never contacts CouchDB or CHT: the import job gets no CouchDB credentials.
#
# Names come from config/<env>.env, as for release.sh. The import job runs the image the purge job
# runs, as the same service account. The target configuration is read but never changed: the import
# job receives a copy in which only the list and the field names are replaced.
# Needs `gcloud auth login`, bq and the tool installed in .venv (CHT_PURGE and PYTHON override
# the commands used).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${PYTHON:-$ROOT/.venv/bin/python}"
CHT_PURGE="${CHT_PURGE:-$ROOT/.venv/bin/cht-purge}"
TASK_TIMEOUT=24h
STILL_RUNNING=3
MAX_PARTITIONS=10000

REQUIRED=(
  PROJECT_ID REGION JOB_NAME JOB_SERVICE_ACCOUNT JOB_CPU JOB_MEMORY
  CLOUD_SQL_CONNECTION_NAME DATABASE_NAME DATABASE_USER TARGET_CONFIG_FILE
  DATABASE_PASSWORD_SECRET DATABASE_URL_ENV DATABASE_PASSWORD_ENV
)

WORK=""
declare -A TABLE_ROWS=() EXPORTED=() IMPORTED=()

fail() {
  echo "import-bigquery: $*" >&2
  exit 1
}

step() {
  echo "==> $*" >&2
}

usage() {
  fail "usage: import-bigquery.sh <env> --table <project.dataset.table> (--staging <gs://...> | --export <gs://...> | --check <execution>) [--id-column C] [--partition-column C] [--list NAME] [--bigquery-project P]   (reads config/<env>.env)"
}

cleanup() {
  [[ -z "$WORK" ]] || rm -rf "$WORK"
}

parse_arguments() {
  (($# >= 1)) || usage
  ENVIRONMENT="$1"
  shift
  TABLE="" STAGING="" EXPORT="" EXECUTION="" ID_COLUMN=uuid PARTITION_COLUMN=year LIST=task BIGQUERY_PROJECT=""
  while (($#)); do
    (($# >= 2)) || usage
    case "$1" in
      --table) TABLE="$2" ;;
      --staging) STAGING="$2" ;;
      --export) EXPORT="$2" ;;
      --check) EXECUTION="$2" ;;
      --id-column) ID_COLUMN="$2" ;;
      --partition-column) PARTITION_COLUMN="$2" ;;
      --list) LIST="$2" ;;
      --bigquery-project) BIGQUERY_PROJECT="$2" ;;
      *) usage ;;
    esac
    shift 2
  done

  local column folder='^gs://[a-z0-9][a-z0-9._-]+/[A-Za-z0-9._/-]+$'
  [[ "$ENVIRONMENT" =~ ^[A-Za-z0-9_-]+$ ]] || fail "environment name must be letters, digits, - or _"
  [[ "$TABLE" =~ ^[a-z0-9-]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_-]+$ ]] ||
    fail "--table must be project.dataset.table, not '$TABLE'"
  for column in "$ID_COLUMN" "$PARTITION_COLUMN"; do
    [[ "$column" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || fail "'$column' is not a column name"
  done
  [[ "$LIST" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] ||
    fail "--list must be letters, digits, '.', '_' or '-', not '$LIST'"
  BIGQUERY_PROJECT="${BIGQUERY_PROJECT:-${TABLE%%.*}}"
  [[ "$BIGQUERY_PROJECT" =~ ^[a-z0-9-]+$ ]] || fail "'$BIGQUERY_PROJECT' is not a project id"
  case "${STAGING:+s}${EXPORT:+e}${EXECUTION:+c}" in
    s | e)
      [[ "$STAGING$EXPORT" =~ $folder ]] ||
        fail "--staging and --export must be gs://bucket/folder/, not '$STAGING$EXPORT'"
      ;;
    c) [[ "$EXECUTION" =~ ^[a-z0-9-]+$ ]] || fail "'$EXECUTION' is not the name of an execution" ;;
    *) fail "give one of --staging, --export and --check" ;;
  esac
  OTHER_OPTIONS=""
  [[ "$ID_COLUMN" == uuid ]] || OTHER_OPTIONS+=" --id-column $ID_COLUMN"
  [[ "$PARTITION_COLUMN" == year ]] || OTHER_OPTIONS+=" --partition-column $PARTITION_COLUMN"
  [[ "$LIST" == task ]] || OTHER_OPTIONS+=" --list $LIST"
  [[ "$BIGQUERY_PROJECT" == "${TABLE%%.*}" ]] || OTHER_OPTIONS+=" --bigquery-project $BIGQUERY_PROJECT"
  STAGING="${STAGING%/}"
  EXPORT="${EXPORT%/}"
}

constant_of() {
  sed -n "s/^$1=//p" "$CONSTANTS" | tail -n 1 | sed 's/[[:space:]]*$//'
}

load_constants() {
  local key missing=()
  CONSTANTS="${RELEASE_CONFIG_DIR:-$ROOT/config}/$ENVIRONMENT.env"
  [[ -f "$CONSTANTS" ]] || fail "no constants file $CONSTANTS"
  for key in "${REQUIRED[@]}"; do
    printf -v "$key" '%s' "$(constant_of "$key")"
    [[ -n "${!key}" ]] || missing+=("$key")
  done
  ((${#missing[@]} == 0)) || fail "missing constant(s) in $CONSTANTS: ${missing[*]}"
  for key in DATABASE_URL_ENV DATABASE_PASSWORD_ENV; do
    [[ "${!key}" =~ ^[A-Z_][A-Z0-9_]*$ ]] || fail "$key must be an environment variable name"
  done
  [[ "$CLOUD_SQL_CONNECTION_NAME" =~ ^[^:/]+:[^:/]+:[^:/]+$ ]] ||
    fail "CLOUD_SQL_CONNECTION_NAME must be PROJECT:REGION:INSTANCE"
  IMPORT_JOB="$JOB_NAME-import"
  ((${#IMPORT_JOB} <= 63)) || fail "job name $IMPORT_JOB is longer than 63 characters"
  [[ "$TARGET_CONFIG_FILE" == /* ]] || TARGET_CONFIG_FILE="$ROOT/$TARGET_CONFIG_FILE"
  [[ -f "$TARGET_CONFIG_FILE" ]] || fail "TARGET_CONFIG_FILE $TARGET_CONFIG_FILE does not exist"
}

check_tools() {
  local tool
  for tool in gcloud bq "$CHT_PURGE" "$PYTHON"; do
    command -v "$tool" >/dev/null || fail "$tool is not installed"
  done
}

# What the import job receives besides its secret: the connection, and the deployment's own
# configuration with this list and the field names of the export.
write_environment() {
  local config="$WORK/target.yaml"
  VARIABLES="$WORK/variables.yaml"
  "$PYTHON" - "$TARGET_CONFIG_FILE" "$config" "$LIST" "$VARIABLES" "$DATABASE_URL_ENV" \
    "host=/cloudsql/$CLOUD_SQL_CONNECTION_NAME dbname=$DATABASE_NAME user=$DATABASE_USER" \
    <<'PY' || fail "cannot use $TARGET_CONFIG_FILE"
import sys

import yaml

source, copy, name, variables, dsn_env, dsn = sys.argv[1:]
with open(source, encoding="utf-8") as handle:
    data = yaml.safe_load(handle)
candidates = data.get("candidates") if isinstance(data, dict) else None
if not isinstance(candidates, dict) or candidates.get("type") != "postgresql":
    sys.exit("candidates.type must be postgresql")
data["candidates"] = {
    "type": "postgresql",
    "list": name,
    "import": {"format": "jsonl", "fields": {"id": "id", "form": "form", "partition": "partition"}},
}
text = yaml.safe_dump(data, sort_keys=False)
with open(copy, "w", encoding="utf-8") as handle:
    handle.write(text)
with open(variables, "w", encoding="utf-8") as handle:
    yaml.safe_dump({dsn_env: dsn, "IMPORT_CONFIG": text}, handle)
PY
  "$CHT_PURGE" check-config --config "$config" >/dev/null ||
    fail "the target configuration $TARGET_CONFIG_FILE is invalid (see above)"
}

# bq reports its errors on standard output.
query() {
  local output
  output="$(bq --project_id="$BIGQUERY_PROJECT" --quiet --headless --format=csv query \
    --use_legacy_sql=false --max_rows="$MAX_PARTITIONS" "$1" </dev/null)" || {
    echo "$output" >&2
    return 1
  }
  echo "$output"
}

partition_sql() {
  echo "CAST(EXTRACT(YEAR FROM \`$PARTITION_COLUMN\`) AS STRING)"
}

count_table() {
  local output line rows distinct no_id no_partition
  step "counting $TABLE"
  output="$(query "SELECT COUNT(*) AS n, COUNT(DISTINCT \`$ID_COLUMN\`) AS ids, COUNTIF(IFNULL(\`$ID_COLUMN\`, '') = '') AS no_id, COUNTIF(\`$PARTITION_COLUMN\` IS NULL) AS no_partition FROM \`$TABLE\`")" ||
    fail "cannot count $TABLE"
  line="$(tail -n 1 <<<"$output")"
  [[ "$line" =~ ^[0-9]+,[0-9]+,[0-9]+,[0-9]+$ ]] || fail "unexpected answer counting $TABLE: $line"
  IFS=, read -r rows distinct no_id no_partition <<<"$line"
  ((rows > 0)) || fail "$TABLE is empty"
  ((no_id == 0)) || fail "$no_id row(s) of $TABLE have no $ID_COLUMN"
  ((no_partition == 0)) || fail "$no_partition row(s) of $TABLE have no $PARTITION_COLUMN"
  ((rows == distinct)) ||
    fail "$TABLE holds $rows rows but $distinct distinct $ID_COLUMN values: one row per document is needed"
  TOTAL="$rows"

  output="$(query "SELECT $(partition_sql) AS p, COUNT(*) AS n FROM \`$TABLE\` GROUP BY p ORDER BY p")" ||
    fail "cannot count $TABLE per partition"
  while IFS=, read -r line rows; do
    [[ "$line" == p || -z "$line" ]] && continue
    [[ "$line" =~ ^[0-9]+$ && "$rows" =~ ^[0-9]+$ ]] ||
      fail "unexpected answer counting $TABLE per partition: $line,$rows"
    TABLE_ROWS["$line"]="$rows"
  done <<<"$output"
  step "$TABLE: $TOTAL rows in ${#TABLE_ROWS[@]} partition(s)"
}

export_table() {
  if [[ -n "$EXPORT" ]]; then
    step "using the export $EXPORT/"
    return
  fi
  EXPORT="$STAGING/$LIST-$ENVIRONMENT-$(date -u +%Y%m%dT%H%M%SZ)"
  step "exporting $TABLE to $EXPORT/"
  query "EXPORT DATA OPTIONS (uri = '$EXPORT/part-*.json', format = 'JSON', overwrite = false) AS SELECT \`$ID_COLUMN\` AS id, $(partition_sql) AS \`partition\` FROM \`$TABLE\`" >&2 ||
    fail "cannot export $TABLE to $EXPORT/"
}

# The image has the tool but not this configuration: the job writes it to its own /tmp first.
start_import() {
  local image execution script
  image="$(gcloud run jobs describe "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" \
    --format="value(spec.template.spec.template.spec.containers[0].image)")" && [[ -n "$image" ]] ||
    fail "cannot read the image of job $JOB_NAME; to retry without exporting: --export $EXPORT/"
  script="printf '%s' \"\$IMPORT_CONFIG\" > /tmp/target.yaml && exec cht-purge import-candidates"
  script+=" --config /tmp/target.yaml --log-format json --source $EXPORT/ --expected-total $TOTAL"
  step "deploying job $IMPORT_JOB (the job $JOB_NAME is left as it is)"
  gcloud run jobs deploy "$IMPORT_JOB" --project "$PROJECT_ID" --region "$REGION" \
    --image "$image" \
    --service-account "$JOB_SERVICE_ACCOUNT" \
    --tasks 1 --parallelism 1 --max-retries 0 \
    --task-timeout "$TASK_TIMEOUT" \
    --cpu "$JOB_CPU" --memory "$JOB_MEMORY" \
    --set-cloudsql-instances "$CLOUD_SQL_CONNECTION_NAME" \
    --env-vars-file "$VARIABLES" \
    --set-secrets "$DATABASE_PASSWORD_ENV=$DATABASE_PASSWORD_SECRET:latest" \
    --command=sh --args="-c,$script" >&2 ||
    fail "cannot deploy $IMPORT_JOB; to retry without exporting: --export $EXPORT/"
  execution="$(gcloud run jobs execute "$IMPORT_JOB" --project "$PROJECT_ID" --region "$REGION" \
    --async --format="value(metadata.name)")" && [[ -n "$execution" ]] ||
    fail "cannot start $IMPORT_JOB; to retry without exporting: --export $EXPORT/"
  step "import $execution started; it runs on Google Cloud, this machine is no longer needed"
  step "once it has ended, compare the counts with:"
  echo "./import-bigquery.sh $ENVIRONMENT --table $TABLE --check $execution$OTHER_OPTIONS"
}

log_of() {
  gcloud logging read --project "$PROJECT_ID" --freshness 30d --order desc --limit "$1" \
    "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"$IMPORT_JOB\" AND labels.\"run.googleapis.com/execution_name\"=\"$EXECUTION\"$2" \
    --format "$3"
}

COUNTS='
import json, sys

for entry in json.load(sys.stdin):
    event = entry["jsonPayload"]
    print("source", event["source"], int(event["exit_code"]), sep=",")
    for partition, c in event["partitions"].items():
        print(partition, int(c["rows"]), int(c["new"]) + int(c["known"]), sep=",")
'

read_import() {
  local ended counts partition exported imported
  ended="$(gcloud run jobs executions describe "$EXECUTION" --project "$PROJECT_ID" \
    --region "$REGION" --format="value(status.completionTime)")" ||
    fail "no execution $EXECUTION in $PROJECT_ID/$REGION"
  if [[ -z "$ended" ]]; then
    step "$EXECUTION is still running; its last messages:"
    log_of 3 "" "value(jsonPayload.message)" >&2
    exit "$STILL_RUNNING"
  fi
  counts="$(log_of 1 " AND jsonPayload.event=\"import_finished\" AND jsonPayload.list=\"$LIST\"" json |
    "$PYTHON" -c "$COUNTS")" || fail "cannot read the log of $EXECUTION"
  if [[ -z "$counts" ]]; then
    step "the last messages of $EXECUTION:"
    log_of 10 "" "value(jsonPayload.message,textPayload)" >&2
    fail "$EXECUTION ended without importing everything into list $LIST (if it has just ended, check again in a minute); once fixed, resume it with --export and the folder of its export"
  fi
  while IFS=, read -r partition exported imported; do
    if [[ "$partition" == source ]]; then
      EXPORT="${exported%/}"
      IMPORT_STATUS="$imported"
      continue
    fi
    EXPORTED["$partition"]="$exported"
    IMPORTED["$partition"]="$imported"
  done <<<"$counts"
}

compare_counts() {
  local partition t e i total_e=0 total_i=0 mismatch=0 note format='%-12s %12s %12s %12s%s\n'
  # shellcheck disable=SC2059
  printf "$format" partition table exported imported ""
  while read -r partition; do
    t="${TABLE_ROWS[$partition]:-0}" e="${EXPORTED[$partition]:-0}" i="${IMPORTED[$partition]:-0}"
    note=""
    if [[ "$t,$t" != "$e,$i" ]]; then
      note="  MISMATCH"
      mismatch=1
    fi
    ((total_e += e, total_i += i, 1))
    # shellcheck disable=SC2059
    printf "$format" "$partition" "$t" "$e" "$i" "$note"
  done < <(printf '%s\n' "${!TABLE_ROWS[@]}" "${!EXPORTED[@]}" | sed '/^$/d' | sort -u)
  # shellcheck disable=SC2059
  printf "$format" total "$TOTAL" "$total_e" "$total_i" ""
  ((mismatch == 0 && TOTAL == total_e && TOTAL == total_i)) ||
    fail "the counts do not match: the table, its export $EXPORT/ and list $LIST differ"
  ((IMPORT_STATUS == 0)) || fail "the import ended with an error: see the log of $EXECUTION"
}

main() {
  parse_arguments "$@"
  load_constants
  check_tools
  if [[ -n "$EXECUTION" ]]; then
    read_import
    count_table
    compare_counts
    step "list $LIST of $ENVIRONMENT holds the $TOTAL candidates of $TABLE"
    return
  fi

  trap cleanup EXIT
  WORK="$(mktemp -d)"
  write_environment
  step "deployment $ENVIRONMENT, candidate list $LIST"
  count_table
  export_table
  start_import
}

main "$@"
