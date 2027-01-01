"""import-bigquery.sh against fakes of bq and gcloud that record their calls.

Starting the import job runs its command, here, with the real tool: its command line,
configuration, file reader and mapping. Only the place it reads (a local folder for gs://) and its
database are replaced."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.cli.sample_config import several_targets_data
from tests.deploy.test_release import ROOT, SEPARATOR, constants, flag

SCRIPT = ROOT / "import-bigquery.sh"
TABLE = "my-project.my_dataset.to_purge"
STAGING = "gs://my-bucket/task/"
EXECUTION = "cht-purge-example-import-abcde"
IMAGE = "registry/cht-purge@sha256:" + "a" * 64
LONG_ID = (
    "task~org.couchdb.user:someuser~3f0f1c9e-5a0b-4f57-9b0e-2f6f0c1d7a11~"
    "daily_report_2009-12-29~daily_report~1262584530394"
)
ROWS = [
    [LONG_ID, "2009"],
    ["task~org.couchdb.user:a.b~1~x~y~1", "2010"],
    ["task~org.couchdb.user:a.b~2~x~y~1", "2010"],
]

FAKE_COMMON = f"""#!{sys.executable}
import json, os, sys
name = os.path.basename(sys.argv[0])
with open(os.environ["CALLS"], "a", encoding="utf-8") as log:
    log.write({SEPARATOR!r}.join([name, *sys.argv[1:]]) + "\\n")
"""

# A deployed job is kept as its flags; an execution runs its command and keeps its log.
FAKE_GCLOUD = f"""{FAKE_COMMON}
import pathlib, subprocess, yaml
args = sys.argv[1:]
state = pathlib.Path(os.environ["STATE"])
if os.environ.get("FAILING") == " ".join(args[:3]):
    sys.exit("permission denied")
def flag(name):
    for i, arg in enumerate(args):
        if arg == name:
            return args[i + 1]
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
if args[:3] == ["run", "jobs", "describe"]:
    print({IMAGE!r})
elif args[:3] == ["run", "jobs", "deploy"]:
    variables = yaml.safe_load(pathlib.Path(flag("--env-vars-file")).read_text())
    job = {{"command": [flag("--command"), *flag("--args").split(",")], "env": variables}}
    state.write_text(json.dumps(job))
elif args[:3] == ["run", "jobs", "execute"]:
    job = json.loads(state.read_text())
    command = [c.replace("/tmp/target.yaml", str(state) + ".yaml") for c in job["command"]]
    env = {{**os.environ, **job["env"]}}
    done = subprocess.run(command, env=env, capture_output=True, text=True)
    pathlib.Path(str(state) + ".log").write_text(done.stdout + done.stderr)
    print({EXECUTION!r})
elif args[:4] == ["run", "jobs", "executions", "describe"]:
    print("" if os.environ.get("RUNNING") else "2026-01-01T00:00:00Z")
elif args[:2] == ["logging", "read"]:
    events = []
    for line in pathlib.Path(str(state) + ".log").read_text().splitlines():
        events.append(json.loads(line) if line.startswith("{{") else {{"message": line}})
    if flag("--format") == "json":
        finished = [e for e in events if e.get("event") == "import_finished"]
        finished = [e for e in finished if f'jsonPayload.list="{{e["list"]}}"' in args[-3]]
        print(json.dumps([{{"jsonPayload": e}} for e in finished]))
    else:
        print("\\n".join(e["message"] for e in events))
"""

# Answers the two counts and writes the export, as the queries say: id and partition, as text.
FAKE_BQ = f"""{FAKE_COMMON}
import collections, pathlib, re
sql = sys.argv[-1]
if os.environ.get("BQ_ERROR"):
    print("Error in query string: " + os.environ["BQ_ERROR"])
    sys.exit(1)
rows = json.loads(os.environ["ROWS"])
if sql.startswith("EXPORT DATA"):
    rows = json.loads(os.environ.get("EXPORTED_ROWS") or "null") or rows
    folder = re.search(r"uri = 'gs://(.*)/part-\\*\\.json'", sql).group(1)
    path = pathlib.Path(os.environ["BUCKETS"], folder)
    path.mkdir(parents=True)
    for n, part in enumerate([rows[::2], rows[1::2], []]):
        text = "".join(json.dumps({{"id": i, "partition": p}}) + "\\n" for i, p in part)
        (path / f"part-{{n:012d}}.json").write_text(text, encoding="utf-8")
elif "GROUP BY" in sql:
    print("p,n")
    for key, n in sorted(collections.Counter(p for _, p in rows).items()):
        print(f"{{key}},{{n}}")
else:
    print("n,ids,no_id,no_partition")
    ids = [i for i, _ in rows if i is not None]
    no_id = sum(1 for i, _ in rows if not i)
    print(f"{{len(rows)}},{{len(set(ids))}},{{no_id}},{{sum(1 for _, p in rows if p is None)}}")
"""

TOOL = f"""{FAKE_COMMON}
import contextlib
from cht_purge.adapters.local_files import LocalCandidateFiles
from cht_purge.adapters.memory import InMemoryCandidateLoader
from cht_purge.application.use_cases.import_candidates import ImportCandidates
from cht_purge.cli import composition, main

class Buckets(LocalCandidateFiles):
    def files(self, location):
        return super().files(location.replace("gs://", os.environ["BUCKETS"] + "/"))

if "cht-purge" in os.environ.get("FAILING", "") and sys.argv[1] != "check-config":
    sys.exit("error: database unreachable")
if sys.argv[1] == "import-candidates":
    composition.candidate_files = lambda location: Buckets()
    if "REAL_DSN" in os.environ:
        os.environ["CHT_PURGE_DATABASE_URL"] = os.environ["REAL_DSN"]
        composition.read_database_password = lambda *_: None
    else:
        loader = InMemoryCandidateLoader()
        composition.postgresql_database = lambda *_, **__: contextlib.nullcontext()
        composition.import_candidates = lambda *_: ImportCandidates(Buckets(), loader)
sys.exit(main.main())
"""


class Script:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.log = tmp_path / "calls.log"
        self.log.touch()
        self.state = tmp_path / "job.json"
        binaries = tmp_path / "bin"
        binaries.mkdir()
        fakes = {"gcloud": FAKE_GCLOUD, "bq": FAKE_BQ}
        for name, text in {**fakes, "cht-purge": TOOL}.items():
            (binaries / name).write_text(text, encoding="utf-8")
            (binaries / name).chmod(0o755)
        self.data = several_targets_data()
        self.data["postgresql"] = {
            "dsn_env": "CHT_PURGE_DATABASE_URL",
            "password_env": "CHT_PURGE_DATABASE_PASSWORD",
        }
        self.data["candidates"] = {
            "type": "postgresql",
            "list": "old-reports",
            "import": {"fields": {"id": "uuid", "partition": "reported_year"}},
        }
        self.config = tmp_path / "target.yaml"
        self.write_config()
        (tmp_path / "test.env").write_text(
            constants(TARGET_CONFIG_FILE=str(self.config)), encoding="utf-8"
        )
        self.env = {
            "PATH": f"{binaries}{os.pathsep}{os.environ['PATH']}",
            "PYTHON": sys.executable,
            "CHT_PURGE": str(binaries / "cht-purge"),
            "RELEASE_CONFIG_DIR": str(tmp_path),
            "CALLS": str(self.log),
            "STATE": str(self.state),
            "BUCKETS": str(tmp_path / "buckets"),
            "ROWS": json.dumps(ROWS),
        }

    def write_config(self) -> None:
        self.config.write_text(yaml.safe_dump(self.data), encoding="utf-8")

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(SCRIPT), *args],
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )

    def load(self, *args: str) -> subprocess.CompletedProcess[str]:
        return self.run("test", "--table", TABLE, "--staging", STAGING, *args)

    def check(self, *args: str) -> subprocess.CompletedProcess[str]:
        return self.run("test", "--table", TABLE, "--check", EXECUTION, *args)

    def calls(self, name: str = "") -> list[list[str]]:
        calls = [c.split(SEPARATOR) for c in self.log.read_text(encoding="utf-8").splitlines()]
        return [c for c in calls if not name or c[0] == name]

    def queries(self) -> list[str]:
        return [c[-1] for c in self.calls("bq")]

    def export(self) -> str:
        (folder,) = (self.tmp_path / "buckets" / "my-bucket" / "task").iterdir()
        return f"{STAGING}{folder.name}/"

    def job(self) -> dict[str, Any]:
        job: dict[str, Any] = json.loads(self.state.read_text(encoding="utf-8"))
        return job

    def deployed(self) -> list[str]:
        (call,) = [c for c in self.calls("gcloud") if c[1:4] == ["run", "jobs", "deploy"]]
        return call


@pytest.fixture
def script(tmp_path: Path) -> Script:
    if shutil.which("bash") is None:
        pytest.skip("bash is not available")
    return Script(tmp_path)


def table_of(result: subprocess.CompletedProcess[str]) -> list[list[str]]:
    return [line.split() for line in result.stdout.splitlines()]


@pytest.mark.parametrize(
    ("args", "message"),
    [
        ((), "usage"),
        (("test", "--table"), "usage"),
        (("test", "--unknown", "x"), "usage"),
        (("../test", "--table", TABLE, "--staging", STAGING), "environment name"),
        (("other", "--table", TABLE, "--staging", STAGING), "no constants file"),
        (("test", "--table", "dataset.table", "--staging", STAGING), "project.dataset.table"),
        (("test", "--table", "p.d.t` x", "--staging", STAGING), "project.dataset.table"),
        (("test", "--table", TABLE), "give one of"),
        (("test", "--table", TABLE, "--staging", STAGING, "--export", STAGING), "give one of"),
        (("test", "--table", TABLE, "--check", "a b"), "name of an execution"),
        (("test", "--table", TABLE, "--staging", "/tmp/x"), "gs://bucket/folder/"),
        (("test", "--table", TABLE, "--staging", "gs://bucket"), "gs://bucket/folder/"),
        (("test", "--table", TABLE, "--staging", STAGING, "--id-column", "a b"), "column name"),
        (("test", "--table", TABLE, "--staging", STAGING, "--list", "a b"), "--list"),
    ],
)
def test_bad_arguments_stop_before_any_call(
    script: Script, args: tuple[str, ...], message: str
) -> None:
    result = script.run(*args)
    assert result.returncode == 1
    assert message in result.stderr
    assert script.calls() == []


def test_missing_constants_and_csv_candidates_stop_before_any_cloud_call(script: Script) -> None:
    script.data["candidates"] = {"type": "csv", "path": "x.csv", "id_column": "id"}
    script.write_config()
    assert "candidates.type must be postgresql" in script.load().stderr
    path = script.tmp_path / "test.env"
    path.write_text(constants(DATABASE_NAME=""), encoding="utf-8")
    assert "missing constant(s)" in script.load().stderr
    assert script.calls() == []


def test_starts_the_import_and_returns_the_command_that_checks_it(script: Script) -> None:
    result = script.load()
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"./import-bigquery.sh test --table {TABLE} --check {EXECUTION}\n"


def test_the_check_compares_every_partition(script: Script) -> None:
    assert script.load().returncode == 0
    script.log.write_text("", encoding="utf-8")
    result = script.check()
    assert result.returncode == 0, result.stderr
    assert table_of(result) == [
        ["partition", "table", "exported", "imported"],
        ["2009", "1", "1", "1"],
        ["2010", "2", "2", "2"],
        ["total", "3", "3", "3"],
    ]
    assert not any("EXPORT DATA" in q for q in script.queries())
    assert not any(c[3] in ("deploy", "execute") for c in script.calls("gcloud"))


def test_the_check_command_repeats_the_options(script: Script) -> None:
    result = script.load("--list", "other", "--id-column", "doc", "--partition-column", "day")
    options = " --id-column doc --partition-column day --list other\n"
    assert result.stdout.endswith(f"--check {EXECUTION}{options}")
    assert script.check(*options.split()).returncode == 0
    assert script.check().returncode == 1  # the execution loaded another list


def test_a_running_import_is_not_compared(script: Script) -> None:
    assert script.load().returncode == 0
    script.env["RUNNING"] = "1"
    result = script.check()
    assert (result.returncode, result.stdout) == (3, "")
    assert "still running" in result.stderr


def test_the_import_job_is_separate_from_the_purge_job(script: Script) -> None:
    assert script.load().returncode == 0
    job = script.deployed()
    assert job[4] == "cht-purge-example-import"
    assert flag(job, "--image") == IMAGE
    assert flag(job, "--set-cloudsql-instances") == "my-project:europe-west1:cht-purge"
    assert flag(job, "--set-secrets") == (
        "CHT_PURGE_DATABASE_PASSWORD=cht-purge-example-database-password:latest"
    )
    changing = [c for c in script.calls("gcloud") if c[3] in ("deploy", "execute", "update")]
    assert {c[4] for c in changing} == {"cht-purge-example-import"}
    assert not any("scheduler" in c or "secrets" in c for c in script.calls("gcloud"))


def test_the_export_maps_the_id_and_the_year_of_the_date(script: Script) -> None:
    assert script.load("--id-column", "doc", "--partition-column", "day").returncode == 0
    totals, partitions, export = script.queries()
    assert "COUNT(DISTINCT `doc`)" in totals
    year = "CAST(EXTRACT(YEAR FROM `day`) AS STRING)"
    assert partitions.startswith(f"SELECT {year} AS p, COUNT(*)")
    assert export.endswith(f"AS SELECT `doc` AS id, {year} AS `partition` FROM `{TABLE}`")


def test_only_the_list_and_the_fields_of_the_configuration_change(script: Script) -> None:
    before = script.config.read_bytes()
    assert script.load("--list", "other").returncode == 0
    used = yaml.safe_load(script.job()["env"]["IMPORT_CONFIG"])
    assert used.pop("candidates") == {
        "type": "postgresql",
        "list": "other",
        "import": {
            "format": "jsonl",
            "fields": {"id": "id", "form": "form", "partition": "partition"},
        },
    }
    del script.data["candidates"]
    assert used == script.data
    assert script.config.read_bytes() == before


def test_the_default_list_is_task(script: Script) -> None:
    assert script.load().returncode == 0
    assert yaml.safe_load(script.job()["env"]["IMPORT_CONFIG"])["candidates"]["list"] == "task"


def test_the_job_gets_the_database_of_the_deployment_and_no_couchdb_credential(
    script: Script,
) -> None:
    assert script.load().returncode == 0
    variables = script.job()["env"]
    assert set(variables) == {"CHT_PURGE_DATABASE_URL", "IMPORT_CONFIG"}
    assert variables["CHT_PURGE_DATABASE_URL"] == (
        "host=/cloudsql/my-project:europe-west1:cht-purge dbname=cht_purge user=cht_purge"
    )
    assert "couch" not in str(script.deployed())


def test_runs_no_other_command_of_the_tool(script: Script) -> None:
    assert script.load().returncode == 0
    assert [c[1] for c in script.calls("cht-purge")] == ["check-config", "import-candidates"]


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([], "is empty"),
        ([["a", "2009"], ["a", "2010"]], "2 rows but 1 distinct"),
        ([["a", "2009"], ["", "2010"]], "1 row(s) of my-project.my_dataset.to_purge have no uuid"),
        ([["a", "2009"], ["b", None]], "have no year"),
    ],
)
def test_an_unusable_table_is_not_exported(
    script: Script, rows: list[list[str | None]], message: str
) -> None:
    script.env["ROWS"] = json.dumps(rows, default=str)
    result = script.load()
    assert result.returncode == 1
    assert message in result.stderr
    assert len(script.queries()) == 1
    assert script.calls("gcloud") == []


def test_shows_the_error_of_a_refused_query(script: Script) -> None:
    script.env["BQ_ERROR"] = "Access Denied"
    result = script.load()
    assert result.returncode == 1
    assert "Access Denied" in result.stderr


@pytest.mark.parametrize(
    ("exported", "line"),
    [
        (ROWS[:2], ["2010", "2", "1", "1", "MISMATCH"]),
        ([*ROWS[:2], [ROWS[2][0], "2011"]], ["2011", "0", "1", "1", "MISMATCH"]),
    ],
)
def test_different_counts_are_an_error(
    script: Script, exported: list[list[str]], line: list[str]
) -> None:
    script.env["EXPORTED_ROWS"] = json.dumps(exported)
    assert script.load().returncode == 0
    result = script.check()
    assert result.returncode == 1
    assert line in table_of(result)
    assert "the counts do not match" in result.stderr


def test_a_failed_import_is_reported_and_resumes_from_its_export(script: Script) -> None:
    script.env["FAILING"] = "cht-purge"
    assert script.load().returncode == 0
    result = script.check()
    assert result.returncode == 1
    assert "database unreachable" in result.stderr
    assert "resume it with --export" in result.stderr
    del script.env["FAILING"]
    assert script.run("test", "--table", TABLE, "--export", script.export()).returncode == 0
    assert script.check().returncode == 0
    assert sum("EXPORT DATA" in q for q in script.queries()) == 1


@pytest.mark.parametrize("failing", ["run jobs describe", "run jobs deploy", "run jobs execute"])
def test_an_import_that_cannot_start_names_its_export(script: Script, failing: str) -> None:
    script.env["FAILING"] = failing
    result = script.load()
    assert (result.returncode, result.stdout) == (1, "")
    assert f"--export {script.export()}" in result.stderr


def test_a_second_run_adds_nothing(script: Script, database: Any, database_url: str) -> None:
    script.data["postgresql"]["schema"] = database.schema
    script.write_config()
    script.env["REAL_DSN"] = database_url
    assert script.load().returncode == 0
    first = script.check()
    assert first.returncode == 0, first.stderr
    shutil.rmtree(script.tmp_path / "buckets")  # the second export gets a folder of its own
    assert script.load().returncode == 0
    second = script.check()
    assert second.returncode == 0, second.stderr
    assert table_of(second) == table_of(first)
    assert "new candidates 0, already known 3" in (Path(f"{script.state}.log")).read_text()
    stored = database.connection.execute(
        "SELECT list, candidate_id, partition, form FROM candidate ORDER BY partition, candidate_id"
    ).fetchall()
    assert [tuple(row) for row in stored] == [("task", i, p, None) for i, p in ROWS]
