"""The command line on the PostgreSQL system of record, against a fake CHT."""

from pathlib import Path
from typing import Any

import pytest

from cht_purge.cli.main import EXIT_ERROR, EXIT_OK
from tests.cli.test_main import ENV, Cli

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
    assert "rows read 5, new candidates 5, already known 0" in cli.output
    assert cli("import-candidates", "--file", path) == EXIT_OK
    assert "rows read 5, new candidates 0, already known 5" in cli.output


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
    assert f"role {role[0]} can read 12 reporting views" in cli.output
