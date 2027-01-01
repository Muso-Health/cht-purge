#!/usr/bin/env bash
# Load the rows of a BigQuery table as candidates into the database of one deployment.
#
#   ./import-bigquery.sh <env> --table <project.dataset.table> --staging <gs://bucket/folder/>
#   ./import-bigquery.sh <env> --table <project.dataset.table> --export <gs://bucket/folder/export/>
#
#   --staging          where the table is exported to, in a new folder for every export
#   --export           load an export already made by this script instead (after a failed import)
#   --id-column        column holding the full document id (default: uuid)
#   --partition-column DATE, DATETIME or TIMESTAMP column; its year is the partition (default: year)
#   --list             candidate list to load into (default: task)
#   --bigquery-project project the queries run in (default: the table's project)
#
# It counts the table, exports it as JSON Lines, loads the export with
# `cht-purge import-candidates` through the Cloud SQL Auth Proxy, and compares the rows of the
# table, of the export and of the import, per partition. It exits 1 if any of them differ.
# Running it again adds no candidate twice: those the list already holds are counted as known.
# It purges nothing and never contacts CouchDB or CHT.
#
# Names come from config/<env>.env, as for release.sh, and the target configuration it names is
# read but never changed: only the list and the field names are replaced, in a temporary copy.
# Needs `gcloud auth login` and `gcloud auth application-default login`, bq, cloud-sql-proxy (v2)
# and the tool installed in .venv (CHT_PURGE and PYTHON override the commands used).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${PYTHON:-$ROOT/.venv/bin/python}"
CHT_PURGE="${CHT_PURGE:-$ROOT/.venv/bin/cht-purge}"
PROXY_START_SECONDS=30
MAX_PARTITIONS=10000

REQUIRED=(
  PROJECT_ID CLOUD_SQL_CONNECTION_NAME DATABASE_NAME DATABASE_USER TARGET_CONFIG_FILE
  DATABASE_PASSWORD_SECRET DATABASE_URL_ENV DATABASE_PASSWORD_ENV
)

WORK=""
PROXY_PID=""
declare -A TABLE_ROWS=() EXPORTED=() IMPORTED=()

fail() {
  echo "import-bigquery: $*" >&2
  exit 1
}

step() {
  echo "==> $*" >&2
}

usage() {
  fail "usage: import-bigquery.sh <env> --table <project.dataset.table> (--staging <gs://...> | --export <gs://...>) [--id-column C] [--partition-column C] [--list NAME] [--bigquery-project P]   (reads config/<env>.env)"
}

cleanup() {
  if [[ -n "$PROXY_PID" ]]; then
    kill "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
  fi
  [[ -z "$WORK" ]] || rm -rf "$WORK"
}

parse_arguments() {
  (($# >= 1)) || usage
  ENVIRONMENT="$1"
  shift
  TABLE="" STAGING="" EXPORT="" ID_COLUMN=uuid PARTITION_COLUMN=year LIST=task BIGQUERY_PROJECT=""
  while (($#)); do
    (($# >= 2)) || usage
    case "$1" in
      --table) TABLE="$2" ;;
      --staging) STAGING="$2" ;;
      --export) EXPORT="$2" ;;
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
  [[ -n "$STAGING" && -z "$EXPORT" || -z "$STAGING" && -n "$EXPORT" ]] ||
    fail "give either --staging or --export"
  [[ "$STAGING$EXPORT" =~ $folder ]] ||
    fail "--staging and --export must be gs://bucket/folder/, not '$STAGING$EXPORT'"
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
  [[ "$TARGET_CONFIG_FILE" == /* ]] || TARGET_CONFIG_FILE="$ROOT/$TARGET_CONFIG_FILE"
  [[ -f "$TARGET_CONFIG_FILE" ]] || fail "TARGET_CONFIG_FILE $TARGET_CONFIG_FILE does not exist"
}

check_tools() {
  local tool
  for tool in gcloud bq cloud-sql-proxy "$CHT_PURGE" "$PYTHON"; do
    command -v "$tool" >/dev/null || fail "$tool is not installed"
  done
}

# The deployment's own configuration, with this list and the field names of the export.
write_config() {
  CONFIG="$WORK/target.yaml"
  "$PYTHON" - "$TARGET_CONFIG_FILE" "$CONFIG" "$LIST" <<'PY' || fail "cannot use $TARGET_CONFIG_FILE"
import sys

import yaml

source, copy, name = sys.argv[1:]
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
with open(copy, "w", encoding="utf-8") as handle:
    yaml.safe_dump(data, handle, sort_keys=False)
PY
  "$CHT_PURGE" check-config --config "$CONFIG" >/dev/null ||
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

# A Unix socket in a folder of this run: it cannot reach a proxy left open for another database.
start_proxy() {
  local socket="$WORK/$CLOUD_SQL_CONNECTION_NAME/.s.PGSQL.5432" waited=0
  step "connecting to database $DATABASE_NAME on $CLOUD_SQL_CONNECTION_NAME"
  cloud-sql-proxy --quiet --unix-socket "$WORK" "$CLOUD_SQL_CONNECTION_NAME" >&2 &
  PROXY_PID=$!
  until [[ -S "$socket" ]]; do
    kill -0 "$PROXY_PID" 2>/dev/null || fail "cloud-sql-proxy stopped (see above)"
    ((waited++ < PROXY_START_SECONDS * 5)) || fail "cloud-sql-proxy did not open $socket"
    sleep 0.2
  done
}

# Shows the tool's messages as they come and keeps what each partition received.
FOLLOW='
import json, sys

for line in sys.stdin:
    try:
        event = json.loads(line)
    except ValueError:
        print(line, end="", file=sys.stderr)
        continue
    print(event.get("message", ""), file=sys.stderr, flush=True)
    if event.get("event") == "import_finished":
        with open(sys.argv[1], "w", encoding="utf-8") as counts:
            for partition, c in event["partitions"].items():
                print(partition, c["rows"], c["new"] + c["known"], sep=",", file=counts)
'

import_export() {
  local counts="$WORK/counts.csv" partition exported imported status=0
  step "importing $EXPORT/ into list $LIST"
  env "$DATABASE_URL_ENV=host=$WORK/$CLOUD_SQL_CONNECTION_NAME dbname=$DATABASE_NAME user=$DATABASE_USER" \
    "$CHT_PURGE" import-candidates --config "$CONFIG" --log-format json \
    --source "$EXPORT/" --expected-total "$TOTAL" | "$PYTHON" -c "$FOLLOW" "$counts" || status=$?
  # A mismatch also ends with an error, after its counts: compare_counts then reports it.
  [[ -f "$counts" ]] ||
    fail "the import failed (see above); once fixed, resume it with --export $EXPORT/ in place of --staging"
  while IFS=, read -r partition exported imported; do
    EXPORTED["$partition"]="$exported"
    IMPORTED["$partition"]="$imported"
  done <"$counts"
  IMPORT_STATUS="$status"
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
  ((IMPORT_STATUS == 0)) || fail "the import ended with an error (see above)"
}

main() {
  parse_arguments "$@"
  load_constants
  check_tools
  trap cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  # Short on purpose: the path of a Unix socket is limited to about 100 characters.
  WORK="$(mktemp -d /tmp/cht-import.XXXXXX)"
  write_config
  step "deployment $ENVIRONMENT, candidate list $LIST"

  gcloud auth application-default print-access-token >/dev/null ||
    fail "no application default credentials: run 'gcloud auth application-default login'"
  local password
  password="$(gcloud secrets versions access latest --secret "$DATABASE_PASSWORD_SECRET" \
    --project "$PROJECT_ID")" || fail "cannot read secret $DATABASE_PASSWORD_SECRET in $PROJECT_ID"
  [[ -n "$password" ]] || fail "secret $DATABASE_PASSWORD_SECRET is empty"

  count_table
  export_table
  start_proxy
  export "$DATABASE_PASSWORD_ENV=$password"
  import_export
  compare_counts
  step "list $LIST of $ENVIRONMENT holds the $TOTAL candidates of $TABLE"
}

main "$@"
