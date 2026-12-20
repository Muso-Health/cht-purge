"""release.sh against a fake gcloud that records its calls; nothing reaches Google Cloud."""

import json
import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SEPARATOR = "\x1f"
BUILT = "sha256:" + "b" * 64
REPOSITORY = "europe-west1-docker.pkg.dev/my-project/cht-purge/cht-purge"

FAKE_GCLOUD = f"""#!/usr/bin/env bash
printf '%s{SEPARATOR}' "$@" >> "$GCLOUD_LOG"
printf '\\n' >> "$GCLOUD_LOG"
case "$1 $2 $3" in
  "secrets versions add") echo "projects/p/secrets/s/versions/7" ;;
  "scheduler jobs describe") [[ -n "${{SCHEDULER_EXISTS:-}}" ]] || exit 1 ;;
  "secrets describe "*) [[ "$3" != "${{MISSING_SECRET:-}}" ]] || exit 1 ;;
  "artifacts docker images") [[ -z "${{IMAGE_MISSING:-}}" ]] || exit 1
    echo "sha256:{"b" * 64}" ;;
  "run jobs describe") [[ -z "${{JOB_MISSING:-}}" ]] || exit 1
    echo "europe-west1-docker.pkg.dev/my-project/cht-purge/cht-purge@sha256:{"a" * 64}" ;;
esac
"""


def constants(example: str = "example.env", **overrides: str) -> str:
    text = (ROOT / "config" / example).read_text(encoding="utf-8")
    lines = []
    for line in text.splitlines():
        key = line.split("=", 1)[0]
        lines.append(f"{key}={overrides.pop(key)}" if key in overrides else line)
    lines.extend(f"{k}={v}" for k, v in overrides.items())
    return "\n".join(lines) + "\n"


@dataclass
class Release:
    tmp_path: Path

    def __post_init__(self) -> None:
        self.bin = self.tmp_path / "bin"
        self.bin.mkdir()
        gcloud = self.bin / "gcloud"
        gcloud.write_text(FAKE_GCLOUD, encoding="utf-8")
        gcloud.chmod(0o755)
        self.config_dir = self.tmp_path / "config"
        self.config_dir.mkdir()
        self.log = self.tmp_path / "gcloud.log"
        self.log.touch()
        self.extra_env: dict[str, str] = {}

    def target_config(self, text: str) -> str:
        path = self.tmp_path / "target.yaml"
        path.write_text(text, encoding="utf-8")
        return str(path)

    def write(self, text: str, name: str = "test") -> None:
        (self.config_dir / f"{name}.env").write_text(text, encoding="utf-8")

    def __call__(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "GCLOUD_LOG": str(self.log),
            "RELEASE_CONFIG_DIR": str(self.config_dir),
            "RELEASE_LOG_DIR": str(self.tmp_path / "releases"),
            "IMAGE_TAG": "abc123",
            **self.extra_env,
        }
        return subprocess.run(
            ["bash", str(ROOT / "release.sh"), *args],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    def calls(self) -> list[list[str]]:
        lines = self.log.read_text(encoding="utf-8").splitlines()
        return [line.split(SEPARATOR)[:-1] for line in lines]

    def call(self, *prefix: str) -> list[str]:
        (found,) = [c for c in self.calls() if tuple(c[: len(prefix)]) == prefix]
        return found


def flag(call: list[str], name: str) -> str:
    for i, arg in enumerate(call):
        if arg == name:
            return call[i + 1]
        if arg.startswith(f"{name}="):
            return arg.split("=", 1)[1]
    raise AssertionError(f"{name} not in {call}")


@pytest.fixture
def release(tmp_path: Path) -> Release:
    if shutil.which("bash") is None:
        pytest.skip("bash is not available")
    return Release(tmp_path)


class TestEarlyFailures:
    def test_needs_exactly_one_environment(self, release: Release) -> None:
        result = release()
        assert result.returncode != 0
        assert "usage" in result.stderr

    def test_missing_constants_file(self, release: Release) -> None:
        result = release("prod")
        assert result.returncode != 0
        assert "prod.env" in result.stderr
        assert release.calls() == []

    def test_names_every_missing_constant_before_calling_gcloud(self, release: Release) -> None:
        release.write(constants(JOB_NAME="", SCHEDULE=""))
        result = release("test")
        assert result.returncode != 0
        assert "missing constant(s)" in result.stderr
        assert "JOB_NAME" in result.stderr
        assert "SCHEDULE" in result.stderr
        assert release.calls() == []

    def test_unknown_constants_are_refused(self, release: Release) -> None:
        release.write(constants(PATH="/tmp"))
        result = release("test")
        assert "unknown constant PATH" in result.stderr
        assert release.calls() == []

    def test_execute_requires_the_host(self, release: Release) -> None:
        release.write(constants(PURGE_MODE="execute"))
        result = release("test")
        assert "requires CONFIRM_HOST" in result.stderr
        assert release.calls() == []

    @pytest.mark.parametrize(
        ("key", "value", "message"),
        [
            ("TASK_TIMEOUT", "169h", "exceeds the 168h maximum"),
            ("TASK_TIMEOUT", "1d", "number with s, m or h"),
            ("PURGE_MODE", "yes", "dry-run or execute"),
            ("WHEN_CLOSED", "never", "stop or wait"),
            ("MAX_BATCHES", "0", "positive number"),
            ("COUCH_PASSWORD_ENV", "not-a-name", "environment variable name"),
            ("CLOUD_SQL_CONNECTION_NAME", "instance", "PROJECT:REGION:INSTANCE"),
            ("TARGET_CONFIG_FILE", "config/absent.yaml", "does not exist"),
        ],
    )
    def test_invalid_constants(self, release: Release, key: str, value: str, message: str) -> None:
        release.write(constants(**{key: value}))
        result = release("test")
        assert result.returncode != 0
        assert message in result.stderr
        assert release.calls() == []

    def test_a_missing_secret_stops_before_building(self, release: Release) -> None:
        release.write(constants())
        release.extra_env["MISSING_SECRET"] = "cht-purge-example-couch-password"
        result = release("test")
        assert result.returncode != 0
        assert "cht-purge-example-couch-password does not exist" in result.stderr
        assert not any(c[:2] == ["builds", "submit"] for c in release.calls())


class TestRelease:
    def test_builds_deploys_schedules_and_smoke_checks_in_order(self, release: Release) -> None:
        release.write(constants())
        result = release("test")
        assert result.returncode == 0, result.stderr
        steps = [" ".join(c[:3]) for c in release.calls()]
        assert steps == [
            "secrets describe cht-purge-example-config",
            "secrets describe cht-purge-example-couch-username",
            "secrets describe cht-purge-example-couch-password",
            "secrets describe cht-purge-example-database-password",
            f"builds submit {ROOT}",
            "artifacts docker images",
            "secrets versions add",
            "run jobs deploy",
            "scheduler jobs describe",
            "scheduler jobs create",
            "scheduler jobs resume",
            "run jobs execute",
            "run jobs execute",
            "run jobs execute",
        ]
        executions = [flag(c, "--args").split(",")[0] for c in release.calls() if c[2] == "execute"]
        assert executions == ["migrate", "validate", "health"]

    def test_the_image_is_built_from_the_pinned_base(self, release: Release) -> None:
        release.write(constants(BASE_IMAGE="python:3.12-slim-bookworm@sha256:0123"))
        assert release("test").returncode == 0
        build = release.call("builds", "submit")
        image = "europe-west1-docker.pkg.dev/my-project/cht-purge/cht-purge:abc123"
        assert flag(build, "--substitutions") == (
            f"_IMAGE={image},_BASE_IMAGE=python:3.12-slim-bookworm@sha256:0123"
        )
        assert flag(release.call("run", "jobs", "deploy"), "--image") == f"{REPOSITORY}@{BUILT}"

    def test_job_definition(self, release: Release) -> None:
        release.write(constants(TASK_TIMEOUT="8h"))
        assert release("test").returncode == 0
        deploy = release.call("run", "jobs", "deploy")
        assert deploy[3] == "cht-purge-example"
        assert flag(deploy, "--task-timeout") == "28800s"
        assert flag(deploy, "--max-retries") == "0"
        assert flag(deploy, "--tasks") == "1"
        assert flag(deploy, "--set-cloudsql-instances") == "my-project:europe-west1:cht-purge"
        assert flag(deploy, "--set-env-vars") == (
            "CHT_PURGE_DATABASE_URL=host=/cloudsql/my-project:europe-west1:cht-purge"
            " dbname=cht_purge user=cht_purge"
        )
        assert flag(deploy, "--set-secrets").split(",") == [
            "CHT_PURGE_USERNAME=cht-purge-example-couch-username:latest",
            "CHT_PURGE_PASSWORD=cht-purge-example-couch-password:latest",
            "CHT_PURGE_DATABASE_PASSWORD=cht-purge-example-database-password:latest",
            "/config/target.yaml=cht-purge-example-config:7",
        ]

    def test_dry_run_is_the_default_job(self, release: Release) -> None:
        release.write(constants())
        assert release("test").returncode == 0
        args = flag(release.call("run", "jobs", "deploy"), "--args").split(",")
        assert args[:3] == ["run", "--config", "/config/target.yaml"]
        assert "--execute" not in args
        assert "--confirm-host" not in args
        assert args[args.index("--log-format") + 1] == "json"

    def test_execute_job_carries_the_confirmed_host(self, release: Release) -> None:
        release.write(constants(PURGE_MODE="execute", CONFIRM_HOST="cht.example.org"))
        assert release("test").returncode == 0
        args = flag(release.call("run", "jobs", "deploy"), "--args").split(",")
        assert args[-3:] == ["--execute", "--confirm-host", "cht.example.org"]
        smoke = [flag(c, "--args") for c in release.calls() if c[2] == "execute"]
        assert not any("--execute" in a for a in smoke)

    def test_the_schedule_starts_the_job(self, release: Release) -> None:
        release.write(constants())
        assert release("test").returncode == 0
        create = release.call("scheduler", "jobs", "create")
        assert create[3] == "http"
        assert flag(create, "--schedule") == "0 20 * * 1-5"
        assert flag(create, "--time-zone") == "Africa/Bamako"
        assert flag(create, "--uri") == (
            "https://run.googleapis.com/v2/projects/my-project/locations/europe-west1/"
            "jobs/cht-purge-example:run"
        )
        assert flag(create, "--oauth-service-account-email").startswith("cht-purge-scheduler@")

    def test_an_existing_schedule_is_updated(self, release: Release) -> None:
        release.write(constants())
        release.extra_env["SCHEDULER_EXISTS"] = "1"
        assert release("test").returncode == 0
        assert release.call("scheduler", "jobs", "update")[3] == "http"

    def test_a_failed_step_stops_the_release(self, release: Release) -> None:
        release.write(constants())
        gcloud = release.bin / "gcloud"
        gcloud.write_text(
            gcloud.read_text().replace(
                'case "$1', '[[ "$1 $2" == "builds submit" ]] && exit 9\ncase "$1'
            ),
        )
        result = release("test")
        assert result.returncode != 0
        assert not any(c[:2] == ["run", "jobs"] for c in release.calls())

    def test_untagged_release_needs_a_clean_checkout(self, release: Release) -> None:
        release.write(constants())
        release.extra_env["IMAGE_TAG"] = ""
        result = release("test")
        dirty = subprocess.run(
            ["git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=no"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout
        if dirty:
            assert "uncommitted changes" in result.stderr
            assert release.calls() == []
        else:
            assert result.returncode == 0


class TestBuildContext:
    @pytest.mark.parametrize("name", [".dockerignore", ".gcloudignore"])
    def test_ignore_files_are_allowlists(self, name: str) -> None:
        lines = [
            line.strip()
            for line in (ROOT / name).read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")
        ]
        assert lines[0] in {"*", "/*"}
        allowed = " ".join(line for line in lines if line.startswith("!"))
        for never in ("config", "analyse", ".env", "audit", "data"):
            assert never not in allowed


class TestLockedRequirements:
    def test_every_runtime_dependency_is_locked_with_hashes(self) -> None:
        locked = (ROOT / "requirements" / "runtime.txt").read_text(encoding="utf-8")
        names = {
            line.split("==")[0].strip().lower()
            for line in locked.splitlines()
            if "==" in line and not line.startswith(" ")
        }
        for needed in ("httpx", "pyyaml", "psycopg", "psycopg-binary", "google-cloud-storage"):
            assert needed in names
        pins = [line for line in locked.splitlines() if "==" in line and not line.startswith(" ")]
        assert all(line.rstrip().endswith("\\") for line in pins), "every pin needs hashes"


class TestConfigOnly:
    def test_publishes_the_configuration_without_building_or_deploying(
        self, release: Release
    ) -> None:
        release.write(constants())
        result = release("test", "--config-only")
        assert result.returncode == 0, result.stderr
        steps = [" ".join(c[:3]) for c in release.calls()]
        assert steps == [
            "secrets describe cht-purge-example-config",
            "run jobs describe",
            "secrets versions add",
            "run jobs update",
            "run jobs execute",
            "run jobs execute",
        ]
        update = release.call("run", "jobs", "update")
        assert update[3] == "cht-purge-example"
        assert flag(update, "--update-secrets") == "/config/target.yaml=cht-purge-example-config:7"
        assert not any(a.startswith("--image") for a in update)
        executions = [flag(c, "--args").split(",")[0] for c in release.calls() if c[2] == "execute"]
        assert executions == ["validate", "health"]

    def test_needs_an_existing_job(self, release: Release) -> None:
        release.write(constants())
        release.extra_env["JOB_MISSING"] = "1"
        result = release("test", "--config-only")
        assert result.returncode != 0
        assert "full release first" in result.stderr
        assert not any(c[:3] == ["secrets", "versions", "add"] for c in release.calls())

    @pytest.mark.parametrize("option", [(), ("--config-only",)])
    def test_an_invalid_configuration_is_refused_before_any_call(
        self, release: Release, option: tuple[str, ...]
    ) -> None:
        broken = (ROOT / "config" / "example.yaml").read_text(encoding="utf-8")
        broken = broken.replace("size: 50", "size: 5000", 1)
        release.write(constants(TARGET_CONFIG_FILE=release.target_config(broken)))
        result = release("test", *option)
        assert result.returncode != 0
        assert "batch" in result.stderr
        assert release.calls() == []

    def test_unknown_options_are_refused(self, release: Release) -> None:
        release.write(constants())
        result = release("test", "--fast")
        assert result.returncode != 0
        assert "usage" in result.stderr


class TestImagePromotion:
    def test_a_built_image_is_deployed_by_digest_printed_and_recorded(
        self, release: Release
    ) -> None:
        release.write(constants())
        result = release("test")
        assert result.returncode == 0, result.stderr
        describe = release.call("artifacts", "docker", "images", "describe")
        assert describe[4] == f"{REPOSITORY}:abc123"
        assert f"deployed image {REPOSITORY}@{BUILT}" in result.stderr
        (line,) = (release.tmp_path / "releases" / "test.log").read_text().splitlines()
        record = json.loads(line)
        assert record["environment"] == "test"
        assert record["action"] == "release"
        assert record["image"] == f"{REPOSITORY}@{BUILT}"
        assert record["config_version"] == "7"
        assert record["job"] == "cht-purge-example"

    def test_an_existing_image_is_deployed_without_building(self, release: Release) -> None:
        release.write(constants())
        image = f"europe-west1-docker.pkg.dev/other-project/cht-purge/cht-purge@{BUILT}"
        result = release("test", "--image", image)
        assert result.returncode == 0, result.stderr
        assert not any(c[:2] == ["builds", "submit"] for c in release.calls())
        assert release.call("artifacts", "docker", "images", "describe")[4] == image
        assert flag(release.call("run", "jobs", "deploy"), "--image") == image
        record = json.loads((release.tmp_path / "releases" / "test.log").read_text())
        assert record["action"] == "promote"
        assert record["image"] == image

    def test_a_bare_digest_means_the_own_repository(self, release: Release) -> None:
        release.write(constants())
        assert release("test", "--image", BUILT).returncode == 0
        assert flag(release.call("run", "jobs", "deploy"), "--image") == f"{REPOSITORY}@{BUILT}"

    @pytest.mark.parametrize(
        "image", [f"{REPOSITORY}:abc123", "sha256:1234", f"{REPOSITORY}@sha256:" + "Z" * 64]
    )
    def test_only_digests_can_be_promoted(self, release: Release, image: str) -> None:
        release.write(constants())
        result = release("test", "--image", image)
        assert result.returncode != 0
        assert "digest" in result.stderr
        assert release.calls() == []

    def test_an_unknown_image_stops_before_anything_changes(self, release: Release) -> None:
        release.write(constants())
        release.extra_env["IMAGE_MISSING"] = "1"
        result = release("test", "--image", BUILT)
        assert result.returncode != 0
        assert "not found" in result.stderr
        assert not any(c[:3] == ["secrets", "versions", "add"] for c in release.calls())

    def test_the_image_must_have_the_requested_digest(self, release: Release) -> None:
        release.write(constants())
        result = release("test", "--image", "sha256:" + "c" * 64)
        assert result.returncode != 0
        assert "not found" in result.stderr
        assert not any(c[:3] == ["run", "jobs", "deploy"] for c in release.calls())

    def test_production_refuses_to_build_from_source(self, release: Release) -> None:
        release.write(constants(PRODUCTION="true"))
        result = release("test")
        assert result.returncode != 0
        assert "production" in result.stderr
        assert "--image" in result.stderr
        assert release.calls() == []

    def test_production_deploys_an_explicit_digest(self, release: Release) -> None:
        release.write(constants(PRODUCTION="true"))
        assert release("test", "--image", BUILT).returncode == 0
        assert not any(c[:2] == ["builds", "submit"] for c in release.calls())

    def test_production_flag_must_be_true_or_false(self, release: Release) -> None:
        release.write(constants(PRODUCTION="yes"))
        result = release("test")
        assert "PRODUCTION must be true or false" in result.stderr
        assert release.calls() == []

    def test_image_and_config_only_do_not_mix(self, release: Release) -> None:
        release.write(constants())
        result = release("test", "--config-only", "--image", BUILT)
        assert result.returncode != 0
        assert "usage" in result.stderr

    def test_a_configuration_update_is_recorded_with_the_running_image(
        self, release: Release
    ) -> None:
        release.write(constants())
        assert release("test", "--config-only").returncode == 0
        record = json.loads((release.tmp_path / "releases" / "test.log").read_text())
        assert record["action"] == "config"
        assert record["image"] == f"{REPOSITORY}@sha256:" + "a" * 64
        assert record["config_version"] == "7"


def elsewhere(**overrides: str) -> str:
    """Constants of another environment sharing nothing with the default ones."""
    return constants(
        **{
            "JOB_NAME": "cht-purge-other",
            "SCHEDULER_JOB_NAME": "cht-purge-other",
            "TARGET_CONFIG_SECRET": "other-config",
            "COUCH_USERNAME_SECRET": "other-couch-username",
            "COUCH_PASSWORD_SECRET": "other-couch-password",
            "DATABASE_PASSWORD_SECRET": "other-database-password",
            "DATABASE_NAME": "cht_purge_other",
            **overrides,
        }
    )


def scheduler_steps(release: Release) -> list[str]:
    return [
        call[2]
        for call in release.calls()
        if call[:2] == ["scheduler", "jobs"] and call[2] != "describe"
    ]


class TestSchedulerState:
    @pytest.mark.parametrize(
        ("exists", "steps"), [(False, ["create", "resume"]), (True, ["update", "resume"])]
    )
    def test_an_enabled_schedule_is_resumed_after_it_is_written(
        self, release: Release, exists: bool, steps: list[str]
    ) -> None:
        release.write(constants(SCHEDULER_STATE="enabled"))
        if exists:
            release.extra_env["SCHEDULER_EXISTS"] = "1"
        assert release("test").returncode == 0
        assert scheduler_steps(release) == steps
        assert release.call("scheduler", "jobs", "resume")[3] == "cht-purge-example"

    def test_a_paused_schedule_is_not_created(self, release: Release) -> None:
        release.write(constants(SCHEDULER_STATE="paused"))
        result = release("test")
        assert result.returncode == 0, result.stderr
        assert scheduler_steps(release) == []
        assert "not created while SCHEDULER_STATE is paused" in result.stderr

    def test_an_existing_schedule_is_paused_before_it_is_updated(self, release: Release) -> None:
        release.write(constants(SCHEDULER_STATE="paused"))
        release.extra_env["SCHEDULER_EXISTS"] = "1"
        assert release("test").returncode == 0
        assert scheduler_steps(release) == ["pause", "update"]
        assert release.call("scheduler", "jobs", "pause")[3] == "cht-purge-example"

    def test_the_state_must_be_enabled_or_paused(self, release: Release) -> None:
        release.write(constants(SCHEDULER_STATE="off"))
        result = release("test")
        assert "SCHEDULER_STATE must be enabled or paused" in result.stderr
        assert release.calls() == []


class TestConfirmedHost:
    @pytest.mark.parametrize("option", [(), ("--config-only",)])
    def test_a_host_other_than_the_configured_one_is_refused(
        self, release: Release, option: tuple[str, ...]
    ) -> None:
        release.write(constants(PURGE_MODE="execute", CONFIRM_HOST="cht.other.org"))
        result = release("test", *option)
        assert result.returncode != 0
        assert "cht.other.org" in result.stderr
        assert "cht.example.org" in result.stderr
        assert release.calls() == []

    def test_host_names_compare_without_case(self, release: Release) -> None:
        release.write(constants(PURGE_MODE="execute", CONFIRM_HOST="CHT.Example.org"))
        assert release("test").returncode == 0

    def test_a_wrong_host_is_refused_even_in_dry_run(self, release: Release) -> None:
        release.write(constants(CONFIRM_HOST="cht.other.org"))
        assert release("test").returncode != 0
        assert release.calls() == []


class TestSharedResources:
    def test_environments_sharing_nothing_are_accepted(self, release: Release) -> None:
        release.write(constants())
        release.write(elsewhere(), name="prod")
        assert release("test").returncode == 0

    @pytest.mark.parametrize(
        ("overrides", "what"),
        [
            ({"JOB_NAME": "cht-purge-example"}, "job"),
            ({"SCHEDULER_JOB_NAME": "cht-purge-example"}, "scheduler job"),
            ({"COUCH_PASSWORD_SECRET": "cht-purge-example-couch-password"}, "secret"),
            ({"TARGET_CONFIG_SECRET": "cht-purge-example-database-password"}, "secret"),
            ({"DATABASE_NAME": "cht_purge"}, "database"),
        ],
    )
    def test_a_shared_job_secret_or_database_is_refused(
        self, release: Release, overrides: dict[str, str], what: str
    ) -> None:
        release.write(constants())
        release.write(elsewhere(**overrides), name="prod")
        result = release("test")
        assert result.returncode != 0
        assert f"shares the {what}" in result.stderr
        assert "prod.env" in result.stderr
        assert release.calls() == []

    def test_the_same_names_in_another_project_are_distinct(self, release: Release) -> None:
        release.write(constants())
        release.write(
            constants(
                PROJECT_ID="other-project",
                CLOUD_SQL_CONNECTION_NAME="other-project:europe-west1:cht-purge",
            ),
            name="prod",
        )
        assert release("test").returncode == 0

    def test_example_files_are_not_environments(self, release: Release) -> None:
        release.write(constants())
        release.write(constants(), name="example")
        release.write(constants(), name="example-production")
        assert release("test").returncode == 0


class TestProductionExample:
    def test_ships_paused_in_dry_run_and_never_builds(self) -> None:
        text = (ROOT / "config" / "example-production.env").read_text(encoding="utf-8")
        values = dict(
            line.split("=", 1) for line in text.splitlines() if line and not line.startswith("#")
        )
        assert values["PRODUCTION"] == "true"
        assert values["SCHEDULER_STATE"] == "paused"
        assert values["PURGE_MODE"] == "dry-run"

    def test_has_the_same_constants_as_the_example(self) -> None:
        def keys(name: str) -> set[str]:
            text = (ROOT / "config" / name).read_text(encoding="utf-8")
            return {
                line.split("=", 1)[0]
                for line in text.splitlines()
                if line and not line.startswith("#")
            }

        assert keys("example-production.env") == keys("example.env")

    def test_releases_a_promoted_image(self, release: Release) -> None:
        release.write(constants("example-production.env"), name="prod")
        result = release("prod", "--image", BUILT)
        assert result.returncode == 0, result.stderr
        assert scheduler_steps(release) == []
        args = flag(release.call("run", "jobs", "deploy"), "--args")
        assert "--execute" not in args


def deploy_args(release: Release) -> list[str]:
    return flag(release.call("run", "jobs", "deploy"), "--args").split(",")


def smoke_checks(release: Release) -> list[str]:
    return [flag(c, "--args") for c in release.calls() if c[2] == "execute"]


SEVERAL = "config/example-targets.yaml"
SMOKE = ",--config,/config/target.yaml,--log-format,json"


class TestSeveralTargets:
    def test_the_job_target_is_required(self, release: Release) -> None:
        release.write(constants(TARGET_CONFIG_FILE=SEVERAL))
        result = release("test")
        assert result.returncode != 0
        assert "several targets (document, info): set JOB_TARGET" in result.stderr
        assert release.calls() == []

    @pytest.mark.parametrize("target_file", [SEVERAL, "config/example.yaml"])
    def test_the_job_target_must_be_a_target_of_the_file(
        self, release: Release, target_file: str
    ) -> None:
        release.write(constants(TARGET_CONFIG_FILE=target_file, JOB_TARGET="other"))
        result = release("test")
        assert result.returncode != 0
        assert "JOB_TARGET other is not a target of" in result.stderr
        assert release.calls() == []

    def test_the_job_runs_its_target_and_every_target_is_smoke_checked(
        self, release: Release
    ) -> None:
        release.write(constants(TARGET_CONFIG_FILE=SEVERAL, JOB_TARGET="info"))
        result = release("test")
        assert result.returncode == 0, result.stderr
        args = deploy_args(release)
        assert args[args.index("--target") + 1] == "info"
        assert smoke_checks(release) == [
            "migrate" + SMOKE,
            "validate" + SMOKE + ",--target,document",
            "health" + SMOKE + ",--target,document",
            "validate" + SMOKE + ",--target,info",
            "health" + SMOKE + ",--target,info",
        ]

    def test_a_configuration_update_smoke_checks_every_target(self, release: Release) -> None:
        release.write(constants(TARGET_CONFIG_FILE=SEVERAL, JOB_TARGET="document"))
        result = release("test", "--config-only")
        assert result.returncode == 0, result.stderr
        assert [a.split(",")[0] + a.split(",")[-1] for a in smoke_checks(release)] == [
            "validatedocument",
            "healthdocument",
            "validateinfo",
            "healthinfo",
        ]

    def test_a_single_target_needs_no_job_target(self, release: Release) -> None:
        release.write(constants())
        assert release("test").returncode == 0
        assert "--target" not in deploy_args(release)
        assert smoke_checks(release)[1:] == ["validate" + SMOKE, "health" + SMOKE]

    def test_a_single_target_may_be_named(self, release: Release) -> None:
        release.write(constants(JOB_TARGET="document"))
        assert release("test").returncode == 0
        assert deploy_args(release)[-2:] == ["--target", "document"]


class TestPartitionLimit:
    def test_the_job_is_limited_to_partitions_up_to_the_constant(self, release: Release) -> None:
        release.write(constants(UP_TO_PARTITION="2016"))
        assert release("test").returncode == 0
        args = deploy_args(release)
        assert args[args.index("--up-to-partition") + 1] == "2016"

    def test_no_limit_when_the_constant_is_empty(self, release: Release) -> None:
        release.write(constants())
        assert release("test").returncode == 0
        assert "--up-to-partition" not in deploy_args(release)

    def test_a_configuration_update_refreshes_the_job_arguments(self, release: Release) -> None:
        release.write(constants(UP_TO_PARTITION="2017"))
        result = release("test", "--config-only")
        assert result.returncode == 0, result.stderr
        args = flag(release.call("run", "jobs", "update"), "--args").split(",")
        assert args[:2] == ["run", "--config"]
        assert args[args.index("--up-to-partition") + 1] == "2017"

    def test_a_limit_with_a_comma_is_refused(self, release: Release) -> None:
        release.write(constants(UP_TO_PARTITION="2016,2017"))
        result = release("test")
        assert result.returncode != 0
        assert "UP_TO_PARTITION" in result.stderr
        assert release.calls() == []

    @pytest.mark.parametrize("example", ["example.env", "example-production.env"])
    def test_the_examples_ship_without_a_limit(self, example: str) -> None:
        text = (ROOT / "config" / example).read_text(encoding="utf-8")
        assert "\nUP_TO_PARTITION=\n" in text
