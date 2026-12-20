#!/usr/bin/env bash
# Release the Cloud Run Job of one environment, then run a read-only smoke check.
#
#   ./release.sh <env>                  full release: build, deploy, schedule, migrate, smoke check
#   ./release.sh <env> --image <digest> full release of an image already built (promotion):
#                                       <repository>/<name>@sha256:<hex>, or sha256:<hex> for
#                                       this environment's repository; nothing is built
#   ./release.sh <env> --config-only    publish the target configuration only: validate it,
#                                       upload it, point the existing job at it, smoke check
#
# An environment with PRODUCTION=true only accepts --image (or --config-only): it never builds.
# Before any cloud call, a release refuses a CONFIRM_HOST other than the host of the target
# configuration, and another config/<env>.env sharing its job, scheduler job, a secret or its
# database (example*.env files are not environments).
# Every release deploys by digest, prints it and appends it to releases/<env>.log.
#
# Every constant comes from config/<env>.env (see config/example.env). The target configuration
# is checked locally with `cht-purge check-config` before anything is sent (CHT_PURGE overrides
# the command; default .venv/bin/cht-purge, then cht-purge on PATH).
# A target configuration may hold several targets: JOB_TARGET then names the one the job's
# own arguments (and so the schedule) run, and the smoke check covers every target.
# UP_TO_PARTITION limits the job's runs to partitions up to and including that one. A
# configuration-only release also refreshes the job's arguments from these constants.
# IMAGE_TAG overrides the image tag (default: the current commit, which must be clean).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_MOUNT=/config/target.yaml
MAX_TASK_TIMEOUT_SECONDS=$((168 * 3600))

DIGEST='sha256:[0-9a-f]{64}'
OPTIONAL=(CONFIRM_HOST JOB_TARGET UP_TO_PARTITION)

REQUIRED=(
  PRODUCTION PROJECT_ID REGION
  ARTIFACT_REPOSITORY IMAGE_NAME BASE_IMAGE
  JOB_NAME JOB_SERVICE_ACCOUNT TASK_TIMEOUT JOB_CPU JOB_MEMORY
  PURGE_MODE MAX_BATCHES WHEN_CLOSED
  SCHEDULER_JOB_NAME SCHEDULER_SERVICE_ACCOUNT SCHEDULE SCHEDULE_TIME_ZONE SCHEDULER_STATE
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
    [[ " ${REQUIRED[*]} ${OPTIONAL[*]} " == *" $key "* ]] || fail "$file:$number: unknown constant $key"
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

  [[ "$PRODUCTION" == true || "$PRODUCTION" == false ]] ||
    fail "PRODUCTION must be true or false, not '$PRODUCTION'"
  case "$PURGE_MODE" in
    dry-run) ;;
    execute) [[ -n "${CONFIRM_HOST:-}" ]] || fail "PURGE_MODE=execute requires CONFIRM_HOST" ;;
    *) fail "PURGE_MODE must be dry-run or execute, not '$PURGE_MODE'" ;;
  esac
  [[ "$SCHEDULER_STATE" == enabled || "$SCHEDULER_STATE" == paused ]] ||
    fail "SCHEDULER_STATE must be enabled or paused, not '$SCHEDULER_STATE'"
  [[ "$WHEN_CLOSED" == stop || "$WHEN_CLOSED" == wait ]] ||
    fail "WHEN_CLOSED must be stop or wait, not '$WHEN_CLOSED'"
  [[ "$MAX_BATCHES" == unlimited || "$MAX_BATCHES" =~ ^[1-9][0-9]*$ ]] ||
    fail "MAX_BATCHES must be a positive number or unlimited, not '$MAX_BATCHES'"
  [[ "${UP_TO_PARTITION:-}" != *,* ]] ||
    fail "UP_TO_PARTITION must not contain a comma, not '$UP_TO_PARTITION'"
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
  [[ -n "${JOB_TARGET:-}" ]] && args+=",--target,$JOB_TARGET"
  [[ -n "${UP_TO_PARTITION:-}" ]] && args+=",--up-to-partition,$UP_TO_PARTITION"
  [[ "$PURGE_MODE" == execute ]] && args+=",--execute,--confirm-host,$CONFIRM_HOST"
  echo "$args"
}

execute_job() {
  local command="$1" target="${2:-}" args="$1,--config,$CONFIG_MOUNT,--log-format,json"
  [[ -n "$target" ]] && args+=",--target,$target"
  step "smoke check: $command${target:+ ($target)}"
  gcloud run jobs execute "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" --wait \
    --args="$args"
}

smoke_check() {
  local target
  if ((${#TARGETS[@]} == 1)); then
    execute_job validate
    execute_job health
    return
  fi
  for target in "${TARGETS[@]}"; do
    execute_job validate "$target"
    execute_job health "$target"
  done
}

usage() {
  fail "usage: release.sh <env> [--image <digest> | --config-only]   (reads config/<env>.env)"
}

check_image_option() {
  if [[ -z "$IMAGE" ]]; then
    [[ "$PRODUCTION" == false ]] ||
      fail "production environment: refusing to build from source; deploy a tested image with --image <digest>"
    BUILD_TAG="$(image_tag)"
    return
  fi
  if [[ "$IMAGE" =~ ^$DIGEST$ ]]; then
    IMAGE="$ARTIFACT_REPOSITORY/$IMAGE_NAME@$IMAGE"
  fi
  [[ "$IMAGE" =~ ^[^@[:space:]]+@$DIGEST$ ]] ||
    fail "--image must be identified by digest: <repository>/<name>@sha256:<64 hex> or sha256:<64 hex>"
}

registry_digest() {
  gcloud artifacts docker images describe "$1" --format="value(image_summary.digest)"
}

verify_image() {
  local digest
  digest="$(registry_digest "$IMAGE")" || fail "image $IMAGE not found"
  [[ "$digest" == "${IMAGE##*@}" ]] ||
    fail "image $IMAGE not found with that digest (the registry reports '$digest')"
}

json_string() {
  local value="${1//\\/\\\\}"
  printf '"%s"' "${value//\"/\\\"}"
}

record_release() {
  local action="$1" image="$2" directory="${RELEASE_LOG_DIR:-$ROOT/releases}" commit
  commit="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || true)"
  mkdir -p "$directory"
  printf '{"time":%s,"environment":%s,"action":%s,"job":%s,"image":%s,"config_version":%s,"purge_mode":%s,"commit":%s}\n' \
    "$(json_string "$(date -u +%Y-%m-%dT%H:%M:%SZ)")" "$(json_string "$ENVIRONMENT")" \
    "$(json_string "$action")" "$(json_string "$JOB_NAME")" "$(json_string "$image")" \
    "$(json_string "$CONFIG_VERSION")" "$(json_string "$PURGE_MODE")" \
    "$(json_string "$commit")" >>"$directory/$ENVIRONMENT.log"
  step "deployed image $image (configuration version $CONFIG_VERSION), recorded in $directory/$ENVIRONMENT.log"
}

cht_purge() {
  local command="${CHT_PURGE:-}"
  if [[ -z "$command" ]]; then
    if [[ -x "$ROOT/.venv/bin/cht-purge" ]]; then
      command="$ROOT/.venv/bin/cht-purge"
    else
      command="$(command -v cht-purge || true)"
    fi
  fi
  [[ -n "$command" ]] || fail "cht-purge is not installed (needed to check the configuration)"
  "$command" "$@"
}

check_target_config() {
  local facts
  facts="$(cht_purge check-config --config "$TARGET_CONFIG_PATH")" ||
    fail "the target configuration $TARGET_CONFIG_FILE is invalid (see above)"
  CONFIG_HOST="$(sed -n 's/^host=//p' <<<"$facts")"
  [[ -n "$CONFIG_HOST" ]] || fail "no instance host in $TARGET_CONFIG_FILE"
  IFS=, read -r -a TARGETS <<<"$(sed -n 's/^targets=//p' <<<"$facts")"
  ((${#TARGETS[@]} > 0)) || fail "no target in $TARGET_CONFIG_FILE"
}

check_job_target() {
  if [[ -z "${JOB_TARGET:-}" ]]; then
    ((${#TARGETS[@]} == 1)) ||
      fail "$TARGET_CONFIG_FILE holds several targets ($(join_by ', ' "${TARGETS[@]}")): set JOB_TARGET to the one the job runs"
    return 0
  fi
  [[ " ${TARGETS[*]} " == *" $JOB_TARGET "* ]] ||
    fail "JOB_TARGET $JOB_TARGET is not a target of $TARGET_CONFIG_FILE ($(join_by ', ' "${TARGETS[@]}"))"
}

join_by() {
  local separator="$1" first="$2"
  shift 2
  printf '%s' "$first" "${@/#/$separator}"
}

check_confirmed_host() {
  [[ -n "${CONFIRM_HOST:-}" ]] || return 0
  [[ "${CONFIRM_HOST,,}" == "${CONFIG_HOST,,}" ]] ||
    fail "CONFIRM_HOST $CONFIRM_HOST does not match host $CONFIG_HOST of $TARGET_CONFIG_FILE"
}

constant_of() {
  sed -n "s/^$2=//p" "$1" | tail -n 1 | sed 's/[[:space:]]*$//'
}

check_shared_resources() {
  local other name project other_region mine theirs secret
  mine=" $PROJECT_ID/$TARGET_CONFIG_SECRET $PROJECT_ID/$COUCH_USERNAME_SECRET"
  mine+=" $PROJECT_ID/$COUCH_PASSWORD_SECRET $PROJECT_ID/$DATABASE_PASSWORD_SECRET "
  for other in "$(dirname "$CONSTANTS")"/*.env; do
    name="$(basename "$other")"
    [[ -f "$other" && "$other" != "$CONSTANTS" && "$name" != example*.env ]] || continue
    project="$(constant_of "$other" PROJECT_ID)"
    other_region="$(constant_of "$other" REGION)"
    [[ "$project/$other_region/$(constant_of "$other" JOB_NAME)" != "$PROJECT_ID/$REGION/$JOB_NAME" ]] ||
      fail "$name shares the job $JOB_NAME with $(basename "$CONSTANTS")"
    [[ "$project/$other_region/$(constant_of "$other" SCHEDULER_JOB_NAME)" != \
      "$PROJECT_ID/$REGION/$SCHEDULER_JOB_NAME" ]] ||
      fail "$name shares the scheduler job $SCHEDULER_JOB_NAME with $(basename "$CONSTANTS")"
    for secret in TARGET_CONFIG_SECRET COUCH_USERNAME_SECRET COUCH_PASSWORD_SECRET \
      DATABASE_PASSWORD_SECRET; do
      theirs="$project/$(constant_of "$other" "$secret")"
      [[ "$mine" != *" $theirs "* ]] ||
        fail "$name shares the secret ${theirs#*/} with $(basename "$CONSTANTS")"
    done
    [[ "$(constant_of "$other" CLOUD_SQL_CONNECTION_NAME)/$(constant_of "$other" DATABASE_NAME)" != \
      "$CLOUD_SQL_CONNECTION_NAME/$DATABASE_NAME" ]] ||
      fail "$name shares the database $DATABASE_NAME on $CLOUD_SQL_CONNECTION_NAME with $(basename "$CONSTANTS")"
  done
}

require_secrets() {
  local secret
  step "checking secrets exist"
  for secret in "$@"; do
    gcloud secrets describe "$secret" --project "$PROJECT_ID" --format="value(name)" >/dev/null ||
      fail "secret $secret does not exist in project $PROJECT_ID (see docs/operations.md)"
  done
}

upload_config() {
  local version
  step "uploading the target configuration to secret $TARGET_CONFIG_SECRET"
  version="$(gcloud secrets versions add "$TARGET_CONFIG_SECRET" --project "$PROJECT_ID" \
    --data-file "$TARGET_CONFIG_PATH" --format="value(name)")"
  version="${version##*/}"
  [[ "$version" =~ ^[0-9]+$ ]] || fail "unexpected secret version '$version'"
  CONFIG_VERSION="$version"
}

config_only() {
  require_secrets "$TARGET_CONFIG_SECRET"
  local running
  running="$(gcloud run jobs describe "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" \
    --format="value(spec.template.spec.template.spec.containers[0].image)")" ||
    fail "job $JOB_NAME does not exist in $PROJECT_ID/$REGION: run a full release first"
  upload_config
  step "pointing job $JOB_NAME at configuration version $CONFIG_VERSION"
  gcloud run jobs update "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" \
    --update-secrets "$CONFIG_MOUNT=$TARGET_CONFIG_SECRET:$CONFIG_VERSION" \
    --args="$(job_args)"
  smoke_check
  step "published configuration version $CONFIG_VERSION to job $JOB_NAME"
  record_release config "$running"
}

build_image() {
  local tagged digest
  tagged="$ARTIFACT_REPOSITORY/$IMAGE_NAME:$BUILD_TAG"
  step "building $tagged"
  gcloud builds submit "$ROOT" --project "$PROJECT_ID" --region "$REGION" \
    --config "$ROOT/deploy/cloudbuild.yaml" \
    --substitutions "_IMAGE=$tagged,_BASE_IMAGE=$BASE_IMAGE"
  digest="$(registry_digest "$tagged")" || fail "built image $tagged not found in the registry"
  [[ "$digest" =~ ^$DIGEST$ ]] || fail "unexpected digest '$digest' for $tagged"
  IMAGE="$ARTIFACT_REPOSITORY/$IMAGE_NAME@$digest"
}

# A schedule never fires in a state other than SCHEDULER_STATE: a paused one is not created
# (there is no way to create it paused), and an existing one is paused before it changes.
schedule() {
  local uri="$1" verb=create
  if gcloud scheduler jobs describe "$SCHEDULER_JOB_NAME" --project "$PROJECT_ID" \
    --location "$REGION" --format="value(name)" >/dev/null 2>&1; then
    verb=update
  fi
  if [[ "$SCHEDULER_STATE" == paused ]]; then
    if [[ "$verb" == create ]]; then
      step "schedule $SCHEDULER_JOB_NAME: not created while SCHEDULER_STATE is paused"
      return
    fi
    step "schedule $SCHEDULER_JOB_NAME: paused"
    gcloud scheduler jobs pause "$SCHEDULER_JOB_NAME" --project "$PROJECT_ID" --location "$REGION"
  fi
  step "schedule $SCHEDULER_JOB_NAME ($verb): $SCHEDULE $SCHEDULE_TIME_ZONE"
  gcloud scheduler jobs "$verb" http "$SCHEDULER_JOB_NAME" --project "$PROJECT_ID" \
    --location "$REGION" --schedule "$SCHEDULE" --time-zone "$SCHEDULE_TIME_ZONE" \
    --uri "$uri" --http-method POST \
    --oauth-service-account-email "$SCHEDULER_SERVICE_ACCOUNT"
  if [[ "$SCHEDULER_STATE" == enabled ]]; then
    step "schedule $SCHEDULER_JOB_NAME: enabled"
    gcloud scheduler jobs resume "$SCHEDULER_JOB_NAME" --project "$PROJECT_ID" --location "$REGION"
  fi
}

full_release() {
  local action=promote image
  require_secrets "$TARGET_CONFIG_SECRET" "$COUCH_USERNAME_SECRET" "$COUCH_PASSWORD_SECRET" \
    "$DATABASE_PASSWORD_SECRET"
  if [[ -n "$IMAGE" ]]; then
    step "promoting $IMAGE (no build)"
    verify_image
  else
    action=release
    build_image
  fi
  image="$IMAGE"

  upload_config

  step "deploying job $JOB_NAME ($PURGE_MODE, config version $CONFIG_VERSION)"
  gcloud run jobs deploy "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" \
    --image "$image" \
    --service-account "$JOB_SERVICE_ACCOUNT" \
    --tasks 1 --parallelism 1 --max-retries 0 \
    --task-timeout "${TASK_TIMEOUT_SECONDS}s" \
    --cpu "$JOB_CPU" --memory "$JOB_MEMORY" \
    --set-cloudsql-instances "$CLOUD_SQL_CONNECTION_NAME" \
    --set-env-vars "$DATABASE_URL_ENV=host=/cloudsql/$CLOUD_SQL_CONNECTION_NAME dbname=$DATABASE_NAME user=$DATABASE_USER" \
    --set-secrets "$COUCH_USERNAME_ENV=$COUCH_USERNAME_SECRET:latest,$COUCH_PASSWORD_ENV=$COUCH_PASSWORD_SECRET:latest,$DATABASE_PASSWORD_ENV=$DATABASE_PASSWORD_SECRET:latest,$CONFIG_MOUNT=$TARGET_CONFIG_SECRET:$CONFIG_VERSION" \
    --args="$(job_args)"

  local uri="https://run.googleapis.com/v2/projects/$PROJECT_ID/locations/$REGION/jobs/$JOB_NAME:run"
  schedule "$uri"

  step "applying schema migrations"
  gcloud run jobs execute "$JOB_NAME" --project "$PROJECT_ID" --region "$REGION" --wait \
    --args="migrate,--config,$CONFIG_MOUNT,--log-format,json"

  smoke_check
  step "released job $JOB_NAME ($PURGE_MODE)"
  record_release "$action" "$image"
}

main() {
  (($# >= 1)) || usage
  ENVIRONMENT="$1"
  IMAGE=""
  local mode=full
  shift
  while (($#)); do
    case "$1" in
      --config-only) mode=config ;;
      --image)
        (($# >= 2)) || usage
        IMAGE="$2"
        shift
        ;;
      *) usage ;;
    esac
    shift
  done
  [[ "$mode" == full || -z "$IMAGE" ]] || usage
  [[ "$ENVIRONMENT" =~ ^[A-Za-z0-9_-]+$ ]] || fail "environment name must be letters, digits, - or _"
  CONSTANTS="${RELEASE_CONFIG_DIR:-$ROOT/config}/$ENVIRONMENT.env"
  load_constants "$CONSTANTS"
  check_constants
  check_shared_resources
  check_target_config
  check_job_target
  check_confirmed_host
  [[ "$mode" == config ]] || check_image_option
  command -v gcloud >/dev/null || fail "gcloud is not installed"

  case "$mode" in
    full) full_release ;;
    config) config_only ;;
  esac
}

main "$@"
