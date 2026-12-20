"""The command line on the PostgreSQL system of record, against a fake CHT."""

import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from cht_purge.cli.main import EXIT_ERROR, EXIT_OK
from tests.adapters.fake_couch import FakeLeaf
from tests.adapters.postgresql.test_reporting_views import REPORTING_VIEWS
from tests.cli.sample_config import several_targets_data
from tests.cli.test_main import ENV, Cli, eligible

DSN_ENV = "PURGE_DATABASE_URL"
CANDIDATES = "id,form,partition\na,a,2019\nb,a,2019\nc,other,2019\nd,a,2020\ne,a,2020\n"


@pytest.fixture
def cli(tmp_path: Path, database_url: str, schema: str) -> Cli:
    cli = Cli(tmp_path)
    cli.data["postgresql"] = {"dsn_env": DSN_ENV, "schema": schema}
    cli.data["candidates"] = {"type": "postgresql", "list": "old-reports"}
    cli.data["audit"] = {"type": "postgresql"}
    cli.environ = {**ENV, DSN_ENV: database_url}
    (tmp_path / "import.csv").write_text(CANDIDATES, encoding="utf-8")
    return cli


def ready(cli: Cli) -> None:
    assert cli("migrate") == EXIT_OK
    assert cli("import-candidates", "--file", str(cli.tmp_path / "import.csv")) == EXIT_OK


def test_commands_refuse_an_unmigrated_schema(cli: Cli) -> None:
    assert cli("status") == EXIT_ERROR
    assert "run the migrate command" in cli.output


def test_migrate_then_import(cli: Cli) -> None:
    assert cli("migrate") == EXIT_OK
    assert "applied migration 0001 candidates_and_runs" in cli.output
    path = str(cli.tmp_path / "import.csv")
    assert cli("import-candidates", "--file", path) == EXIT_OK
    assert "loaded now: rows 5, new candidates 5, already known 0" in cli.output
    assert cli("import-candidates", "--file", path) == EXIT_OK
    assert f"{path}: already loaded (import 1)" in cli.output
    assert "1 file(s), 0 loaded now, 1 already loaded, 0 empty skipped" in cli.output


def write_export(root: Path, files: dict[str, str]) -> Path:
    for name, text in files.items():
        path = root / "export" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root / "export"


def jsonl(*rows: tuple[str, object]) -> str:
    return "".join(
        json.dumps({"uuid": cid, "form": "home_visit", "reported_year": year}) + "\n"
        for cid, year in rows
    )


def test_import_a_folder_of_json_lines_with_configured_fields(cli: Cli) -> None:
    cli.data["candidates"]["import"] = {"fields": {"id": "uuid", "partition": "reported_year"}}
    export = write_export(
        cli.tmp_path,
        {
            "2018/part-0.json": jsonl(("u1", "2018"), ("u2", 2018)),
            "2018/part-1.json": "",
            "2019/part-0.json": jsonl(("u3", 2019)),
        },
    )
    assert cli("migrate") == EXIT_OK
    assert cli("import-candidates", "--source", str(export)) == EXIT_OK
    assert f"{export}/2018/part-0.json: rows 2, new 2, already known 0" in cli.output
    assert "3 file(s), 2 loaded now, 0 already loaded, 1 empty skipped" in cli.output
    assert "  2018: rows 2, new 2, already known 0" in cli.output
    assert "  total: rows 3, new 3, already known 0" in cli.output
    assert cli("validate") == EXIT_OK
    assert "2018: 2 candidates, 2 pending" in cli.output


@pytest.mark.parametrize(("expected", "code"), [("3", EXIT_OK), ("4", EXIT_ERROR)])
def test_import_checks_the_expected_total(cli: Cli, expected: str, code: int) -> None:
    export = write_export(
        cli.tmp_path, {"2018/part-0.jsonl": '{"id":"a","partition":1}\n{"id":"b","partition":1}\n'}
    )
    assert cli("migrate") == EXIT_OK
    assert cli("import-candidates", "--source", str(export / "2018")) == EXIT_OK
    more = {"2019/part-0.jsonl": '{"id":"c","partition":2}\n'}
    write_export(cli.tmp_path, more)
    assert cli("import-candidates", "--source", str(export), "--expected-total", expected) == code
    if code == EXIT_OK:
        assert "expected total 3: matches" in cli.output
    else:
        assert f"expected total 4 does not match: the files of {export} hold 3 rows" in cli.output


def test_import_events_in_json(cli: Cli) -> None:
    export = write_export(cli.tmp_path, {"a.jsonl": '{"id":"a","partition":1}\n', "b.jsonl": ""})
    assert cli("migrate") == EXIT_OK
    args = ("import-candidates", "--log-format", "json", "--source", str(export))
    assert cli(*args, "--expected-total", "1") == EXIT_OK
    events = [json.loads(line) for line in cli.output.splitlines() if line.startswith("{")]
    (file_event,) = [e for e in events if e["event"] == "candidate_file"]
    assert (file_event["rows"], file_event["already_loaded"]) == (1, False)
    (finished,) = [e for e in events if e["event"] == "import_finished"]
    assert finished["result"] == "matched"
    assert (finished["files_listed"], finished["files_empty"], finished["rows"]) == (2, 1, 1)
    assert finished["partitions"] == {"1": {"rows": 1, "new": 1, "known": 0}}
    assert finished["exit_code"] == EXIT_OK


def test_import_reports_a_malformed_line(cli: Cli) -> None:
    export = write_export(cli.tmp_path, {"2018/part-0.jsonl": '{"id":"a","partition":1}\n{x\n'})
    assert cli("migrate") == EXIT_OK
    assert cli("import-candidates", "--source", str(export)) == EXIT_ERROR
    assert f"{export}/2018/part-0.jsonl line 2: not valid JSON" in cli.output


def test_import_refuses_changes(cli: Cli) -> None:
    ready(cli)
    changed = cli.tmp_path / "changed.csv"
    changed.write_text("id,form,partition\na,a,2021\n", encoding="utf-8")
    assert cli("import-candidates", "--file", str(changed)) == EXIT_ERROR
    assert "refusing to change them: a" in cli.output


def test_validate_plan_run_and_status(cli: Cli) -> None:
    ready(cli)
    assert cli("validate") == EXIT_OK
    assert "2019: 3 candidates, 3 pending" in cli.output
    assert cli("plan") == EXIT_OK
    assert "next batch 1: partition 2019, 2 candidate(s)" in cli.output
    args = ("run", "--execute", "--confirm-host", "cht.example.org", "--max-batches", "unlimited")
    assert cli(*args) == EXIT_OK
    assert "candidates_exhausted" in cli.output
    assert set(cli.couch.documents) == {"c"}
    assert cli("status") == EXIT_OK
    rows = {line.split()[0]: line.split()[1:] for line in cli.output.splitlines() if line}
    assert rows["2019"] == ["3", "2", "0", "1", "0", "100.0%"]
    assert rows["2020"] == ["2", "1", "1", "0", "0", "100.0%"]


def test_related_documents_in_a_second_configuration(cli: Cli) -> None:
    ready(cli)
    cli.couch.documents["a-info"] = cli.couch.documents["a"]
    args = ("run", "--execute", "--confirm-host", "cht.example.org", "--max-batches", "unlimited")
    document_config: dict[str, Any] = dict(cli.data)
    info_config = {
        **document_config,
        "name": "old-reports-info",
        "target": {
            "name": "info",
            "database": "medic",
            "document_id_template": "{candidate_id}-info",
            "requires": "document",
        },
        "eligibility": {"rules": [{"field": "type", "equals": "data_record"}]},
    }
    cli.data = info_config
    assert cli(*args) == EXIT_ERROR
    assert "requires target 'document'" in cli.output
    cli.data = document_config
    assert cli(*args) == EXIT_OK
    cli.data = info_config
    assert cli(*args) == EXIT_OK
    assert "a-info" not in cli.couch.documents


def test_related_documents_in_the_same_file(cli: Cli, schema: str) -> None:
    cli.data = several_targets_data(postgresql={"dsn_env": DSN_ENV, "schema": schema})
    cli.data["targets"][1]["database"] = "medic"
    cli.data["targets"][1]["indexes"] = {"views": ["medic"]}
    cli.data["targets"][1]["eligibility"] = {"rules": [{"field": "type", "equals": "data_record"}]}
    ready(cli)
    assert "targets document, info" in cli.output
    cli.couch.documents["a-info"] = cli.couch.documents["a"]
    args = ("run", "--execute", "--confirm-host", "cht.example.org", "--max-batches", "unlimited")
    assert cli(*args, "--target", "info") == EXIT_ERROR
    assert "requires target 'document'" in cli.output
    assert cli(*args, "--target", "document") == EXIT_OK
    assert cli(*args, "--target", "info") == EXIT_OK
    assert "a-info" not in cli.couch.documents
    assert cli("status", "--target", "info") == EXIT_OK
    assert "target info" in cli.output


def test_missing_connection_string(cli: Cli) -> None:
    ready(cli)
    environ = {k: v for k, v in cli.environ.items() if k != DSN_ENV}
    assert cli("status", environ=environ) == EXIT_ERROR
    assert f"{DSN_ENV} is not set" in cli.output


def test_connection_string_never_printed(cli: Cli, database_url: str) -> None:
    ready(cli)
    cli("status")
    cli("run")
    assert database_url not in cli.output
    password = database_url.split("@", maxsplit=1)[0].rsplit(":", 1)[-1]
    if password:
        assert f":{password}@" not in cli.output


def test_grant_reporting_needs_an_existing_role(cli: Cli) -> None:
    ready(cli)
    assert cli("grant-reporting", "--role", "no_such_dashboard_role") == EXIT_ERROR
    assert "role no_such_dashboard_role does not exist" in cli.output


def test_grant_reporting_to_a_dashboard_role(cli: Cli, role: tuple[str, str]) -> None:
    ready(cli)
    assert cli("grant-reporting", "--role", role[0]) == EXIT_OK
    assert f"role {role[0]} can read {len(REPORTING_VIEWS)} reporting views" in cli.output


PURGE_ALL = ("run", "--execute", "--confirm-host", "cht.example.org", "--max-batches", "unlimited")


class TestVerify:
    def test_finds_a_document_that_came_back(self, cli: Cli) -> None:
        ready(cli)
        assert cli(*PURGE_ALL) == EXIT_OK
        cli.couch.documents["d"] = [FakeLeaf("1-back", {"type": "data_record"})]
        purges = len(cli.couch.purge_requests())
        assert cli("verify") == EXIT_OK
        assert "pass complete: 3 checked, 2 still absent, 1 reappeared" in cli.output
        assert "reappeared: d (revision 1-back)" in cli.output
        assert len(cli.couch.purge_requests()) == purges
        assert cli("status") == EXIT_OK
        assert "last verification pass" in cli.output
        assert "3 checked, 1 reappeared, 1 open" in cli.output

    def test_a_complete_pass_is_reported_not_repeated(self, cli: Cli) -> None:
        ready(cli)
        assert cli(*PURGE_ALL) == EXIT_OK
        assert cli("verify", "--partition", "2019") == EXIT_OK
        assert "pass complete: 2 checked" in cli.output
        assert cli("verify", "--partition", "2019") == EXIT_OK
        assert "already complete" in cli.output
        assert cli("verify", "--partition", "2019", "--new-pass") == EXIT_OK
        assert "pass complete: 2 checked" in cli.output

    def test_resumes_where_it_stopped(self, cli: Cli) -> None:
        ready(cli)
        cli.data["verification"] = {"check_size": 1, "pause_seconds": 0}
        assert cli(*PURGE_ALL) == EXIT_OK
        assert cli("verify", "--max-batches", "2", "--log-format", "json") == EXIT_OK
        events = [json.loads(line) for line in cli.output.splitlines() if line.startswith("{")]
        (stopped,) = [e for e in events if e["event"] == "verification_stopped"]
        assert stopped["stop_reason"] == "max_batches_reached"
        assert stopped["end"] == "stopped"
        assert stopped["checked"] == 2
        assert len([e for e in events if e["event"] == "verification_batch"]) == 2
        assert cli("verify") == EXIT_OK
        assert "resuming pass" in cli.output
        assert "pass complete: 3 checked" in cli.output

    def test_scope_options_are_checked(self, cli: Cli) -> None:
        ready(cli)
        assert cli("verify", "--purged-after", "2026-03-01T10:00") == EXIT_ERROR
        assert "time zone" in cli.output
        assert cli("verify", "--sample-size", "0") == EXIT_ERROR
        assert "sample" in cli.output

    def test_a_sample_checks_part_of_the_scope(self, cli: Cli) -> None:
        ready(cli)
        assert cli(*PURGE_ALL) == EXIT_OK
        assert cli("verify", "--sample-size", "1", "--log-format", "json") == EXIT_OK
        events = [json.loads(line) for line in cli.output.splitlines() if line.startswith("{")]
        (stopped,) = [e for e in events if e["event"] == "verification_stopped"]
        assert stopped["complete"]
        assert stopped["checked"] <= 1
        assert stopped["scope"].endswith("sample=size:1")

    def test_needs_postgresql(self, tmp_path: Path) -> None:
        csv_cli = Cli(tmp_path)
        assert csv_cli("verify") == EXIT_ERROR
        assert "verify needs candidates of type postgresql" in csv_cli.output


class TestRepair:
    def test_dry_then_real_repair(self, cli: Cli) -> None:
        ready(cli)
        assert cli(*PURGE_ALL) == EXIT_OK
        cli.couch.documents["d"] = [dataclasses.replace(eligible()[0], rev="2-back")]
        cli.couch.documents["a"] = [FakeLeaf("1-person", {"type": "person"})]
        assert cli("verify") == EXIT_OK
        purges = len(cli.couch.purge_requests())
        assert cli("verify", "--repair") == EXIT_OK
        assert "DRY RUN" in cli.output
        assert len(cli.couch.purge_requests()) == purges
        args = ("verify", "--repair", "--execute", "--confirm-host", "cht.example.org")
        assert cli(*args) == EXIT_OK
        assert len(cli.couch.purge_requests()) == purges + 1
        assert "d" not in cli.couch.documents
        assert "a" in cli.couch.documents
        assert cli("status") == EXIT_OK
        assert "2 reappeared, 0 open, 1 purged again, 1 left alone" in cli.output

    def test_execute_needs_repair_and_the_host(self, cli: Cli) -> None:
        ready(cli)
        assert cli("verify", "--execute", "--confirm-host", "cht.example.org") == EXIT_ERROR
        assert "--execute is only meaningful with --repair" in cli.output
        assert cli("verify", "--repair", "--execute") == EXIT_ERROR
        assert "--execute requires --confirm-host" in cli.output
        assert cli("verify", "--repair", "--execute", "--confirm-host", "other.org") == EXIT_ERROR
        assert "does not match the configured host" in cli.output
