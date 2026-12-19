#!/usr/bin/env bash
# Build the image, deploy the Cloud Run Job and its schedule, then run a read-only smoke check.
#
#   ./release.sh <env>        reads every constant from config/<env>.env (see config/example.env)
#
# Steps: check constants and secrets, build and push the image (Cloud Build), upload the target
# configuration as a new secret version, deploy the job pinned to that version, create or update
# the schedule, apply schema migrations, then smoke check with validate and health.
# IMAGE_TAG overrides the image tag (default: the current commit, which must be clean).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_MOUNT=/config/target.yaml
MAX_TASK_TIMEOUT_SECONDS=$((168 * 3600))

REQUIRED=(
  PROJECT_ID REGION
  ARTIFACT_REPOSITORY IMAGE_NAME BASE_IMAGE
  JOB_NAME JOB_SERVICE_ACCOUNT TASK_TIMEOUT JOB_CPU JOB_MEMORY
  PURGE_MODE MAX_BATCHES WHEN_CLOSED
  SCHEDULER_JOB_NAME SCHEDULER_SERVICE_ACCOUNT SCHEDULE SCHEDULE_TIME_ZONE
  CLOUD_SQL_CONNECTION_NAME DATABASE_NAME DATABASE_USER
  TARGET_CONFIG_FILE TARGET_CONFIG_SECRET
  COUCH_USERNAME_SECRET COUCH_PASSWORD_SECRET DATABASE_PASSWORD_SECRET
  COUCH_USERNAME_ENV COUCH_PASSWORD_ENV DATABASE_URL_ENV DATABASE_PASSWORD_ENV
)

fail() {
  echo "release: $*" >&2
  exit 1
}

step() {
  echo "==> $*" >&2
}

load_constants() {
  local file="$1" line key value number=0
  [[ -f "$file" ]] || fail "no constants file $file (copy config/example.env and fill it in)"
  while IFS= read -r line || [[ -n "$line" ]]; do
    number=$((number + 1))
    [[ "$line" =~ ^[[:space:]]*(#|$) ]] && continue
    [[ "$line" =~ ^([A-Z][A-Z0-9_]*)=(.*)$ ]] || fail "$file:$number: expected KEY=value"
    key="${BASH_REMATCH[1]}"
    value="${BASH_REMATCH[2]}"
    [[ " ${REQUIRED[*]} CONFIRM_HOST " == *" $key "* ]] || fail "$file:$number: unknown constant $key"
    value="${value%"${value##*[![:space:]]}"}"
    printf -v "$key" '%s' "$value"
    export "${key?}"
  done <"$file"
}

check_constants() {
  local missing=() key
  for key in "${REQUIRED[@]}"; do
    [[ -n "${!key:-}" ]] || missing+=("$key")
  done
  ((${#missing[@]} == 0)) || fail "missing constant(s) in $CONSTANTS: ${missing[*]}"

  case "$PURGE_MODE" in
    dry-run) ;;
    execute) [[ -n "${CONFIRM_HOST:-}" ]] || fail "PURGE_MODE=execute requires CONFIRM_HOST" ;;
    *) fail "PURGE_MODE must be dry-run or execute, not '$PURGE_MODE'" ;;
  esac
  [[ "$WHEN_CLOSED" == stop || "$WHEN_CLOSED" == wait ]] ||
    fail "WHEN_CLOSED must be stop or wait, not '$WHEN_CLOSED'"
  [[ "$MAX_BATCHES" == unlimited || "$MAX_BATCHES" =~ ^[1-9][0-9]*$ ]] ||
    fail "MAX_BATCHES must be a positive number or unlimited, not '$MAX_BATCHES'"
  for key in COUCH_USERNAME_ENV COUCH_PASSWORD_ENV DATABASE_URL_ENV DATABASE_PASSWORD_ENV; do
    [[ "${!key}" =~ ^[A-Z_][A-Z0-9_]*$ ]] || fail "$key must be an environment variable name"
  done
  [[ "$CLOUD_SQL_CONNECTION_NAME" =~ ^[^:]+:[^:]+:[^:]+$ ]] ||
    fail "CLOUD_SQL_CONNECTION_NAME must be PROJECT:REGION:INSTANCE"
  check_task_timeout "$TASK_TIMEOUT"
  TARGET_CONFIG_PATH="$TARGET_CONFIG_FILE"
  [[ "$TARGET_CONFIG_PATH" == /* ]] || TARGET_CONFIG_PATH="$ROOT/$TARGET_CONFIG_PATH"
  [[ -f "$TARGET_CONFIG_PATH" ]] || fail "TARGET_CONFIG_FILE $TARGET_CONFIG_FILE does not exist"
}

check_task_timeout() {
  local value="$1" seconds
  [[ "$value" =~ ^([1-9][0-9]*)([smh]?)$ ]] ||
    fail "TASK_TIMEOUT must be a number with s, m or h, not '$value'"
  case "${BASH_REMATCH[2]}" in
    h) seconds=$((BASH_REMATCH[1] * 3600)) ;;
    m) seconds=$((BASH_REMATCH[1] * 60)) ;;
    *) seconds=${BASH_REMATCH[1]} ;;
  esac
  ((seconds <= MAX_TASK_TIMEOUT_SECONDS)) || fail "TASK_TIMEOUT $value exceeds the 168h maximum"
  TASK_TIMEOUT_SECONDS="$seconds"
}

image_tag() {
  if [[ -n "${IMAGE_TAG:-}" ]]; then
    echo "$IMAGE_TAG"
    return
  fi
  git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1 ||
    fail "not a git checkout: set IMAGE_TAG"
  [[ -z "$(git -C "$ROOT" status --porcelain --untracked-files=no)" ]] ||
    fail "uncommitted changes: commit them, or set IMAGE_TAG explicitly"
  git -C "$ROOT" rev-parse --short=12 HEAD
}

job_args() {
  local args="run,--config,$CONFIG_MOUNT,--log-format,json"
  args+=",--max-batches,$MAX_BATCHES,--when-closed,$WHEN_CLOSED"
  [[ "$PURGE_MODE" == execute ]] && args+=",--execute,--confirm-host,$CONFIRM_HOST"
  echo "$args"
}

execute_job() {
  local command="$1"
  step "smoke check: $command"
  gcloud run jobs execute "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" --wait \
    --args="$command,--config,$CONFIG_MOUNT,--log-format,json"
}

main() {
  (($# == 1)) || fail "usage: release.sh <env>   (reads config/<env>.env)"
  [[ "$1" =~ ^[A-Za-z0-9_-]+$ ]] || fail "environment name must be letters, digits, - or _"
  CONSTANTS="${RELEASE_CONFIG_DIR:-$ROOT/config}/$1.env"
  load_constants "$CONSTANTS"
  check_constants
  command -v gcloud >/dev/null || fail "gcloud is not installed"

  local tag image secret version
  tag="$(image_tag)"
  image="$ARTIFACT_REPOSITORY/$IMAGE_NAME:$tag"

  step "checking secrets exist"
  for secret in "$TARGET_CONFIG_SECRET" "$COUCH_USERNAME_SECRET" "$COUCH_PASSWORD_SECRET" \
    "$DATABASE_PASSWORD_SECRET"; do
    gcloud secrets describe "$secret" --project "$PROJECT_ID" --format="value(name)" >/dev/null ||
      fail "secret $secret does not exist in project $PROJECT_ID (see docs/operations.md)"
  done

  step "building $image"
  gcloud builds submit "$ROOT" --project "$PROJECT_ID" --region "$REGION" \
    --config "$ROOT/deploy/cloudbuild.yaml" \
    --substitutions "_IMAGE=$image,_BASE_IMAGE=$BASE_IMAGE"

  step "uploading the target configuration to secret $TARGET_CONFIG_SECRET"
  version="$(gcloud secrets versions add "$TARGET_CONFIG_SECRET" --project "$PROJECT_ID" \
    --data-file "$TARGET_CONFIG_PATH" --format="value(name)")"
  version="${version##*/}"
  [[ "$version" =~ ^[0-9]+$ ]] || fail "unexpected secret version '$version'"

  step "deploying job $JOB_NAME ($PURGE_MODE, config version $version)"
  gcloud run jobs deploy "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" \
    --image "$image" \
    --service-account "$JOB_SERVICE_ACCOUNT" \
    --tasks 1 --parallelism 1 --max-retries 0 \
    --task-timeout "${TASK_TIMEOUT_SECONDS}s" \
    --cpu "$JOB_CPU" --memory "$JOB_MEMORY" \
    --set-cloudsql-instances "$CLOUD_SQL_CONNECTION_NAME" \
    --set-env-vars "$DATABASE_URL_ENV=host=/cloudsql/$CLOUD_SQL_CONNECTION_NAME dbname=$DATABASE_NAME user=$DATABASE_USER" \
    --set-secrets "$COUCH_USERNAME_ENV=$COUCH_USERNAME_SECRET:latest,$COUCH_PASSWORD_ENV=$COUCH_PASSWORD_SECRET:latest,$DATABASE_PASSWORD_ENV=$DATABASE_PASSWORD_SECRET:latest,$CONFIG_MOUNT=$TARGET_CONFIG_SECRET:$version" \
    --args="$(job_args)"

  local uri="https://run.googleapis.com/v2/projects/$PROJECT_ID/locations/$REGION/jobs/$JOB_NAME:run"
  local verb=create
  if gcloud scheduler jobs describe "$SCHEDULER_JOB_NAME" --project "$PROJECT_ID" \
    --location "$REGION" --format="value(name)" >/dev/null 2>&1; then
    verb=update
  fi
  step "schedule $SCHEDULER_JOB_NAME ($verb): $SCHEDULE $SCHEDULE_TIME_ZONE"
  gcloud scheduler jobs "$verb" http "$SCHEDULER_JOB_NAME" --project "$PROJECT_ID" \
    --location "$REGION" --schedule "$SCHEDULE" --time-zone "$SCHEDULE_TIME_ZONE" \
    --uri "$uri" --http-method POST \
    --oauth-service-account-email "$SCHEDULER_SERVICE_ACCOUNT"

  step "applying schema migrations"
  gcloud run jobs execute "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" --wait \
    --args="migrate,--config,$CONFIG_MOUNT,--log-format,json"

  execute_job validate
  execute_job health
  step "released $image as job $JOB_NAME ($PURGE_MODE)"
}

main "$@"
