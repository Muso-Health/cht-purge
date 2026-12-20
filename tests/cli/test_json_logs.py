import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from cht_purge.cli.main import EXIT_ALERT, EXIT_ERROR, EXIT_OK
from tests.adapters.fake_couch import PASSWORD
from tests.cli.test_main import Cli

EXECUTE = ("--execute", "--confirm-host", "cht.example.org")


@pytest.fixture
def cli(tmp_path: Path) -> Cli:
    return Cli(tmp_path)


def events(text: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in text.splitlines()]


def of_kind(cli: Cli, kind: str) -> list[dict[str, Any]]:
    return [e for e in events(cli.out.getvalue()) if e.get("event") == kind]


class TestJsonLogs:
    def test_every_line_is_one_json_event(self, cli: Cli) -> None:
        assert cli("run", "--log-format", "json") == EXIT_OK
        lines = events(cli.out.getvalue())
        assert lines
        assert all({"severity", "message", "event"} <= set(e) for e in lines)

    def test_one_event_per_batch_and_one_per_stop(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--max-batches", "10", "--log-format", "json") == (EXIT_OK)
        batches = of_kind(cli, "batch")
        assert [b["batch"]["batch_number"] for b in batches] == [1, 2, 3]
        assert batches[0]["batch"]["purged"] == ["a", "b"]
        assert batches[0]["severity"] == "INFO"
        assert batches[0]["batch"]["fetch_seconds"] is not None
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["end"] == "finished"
        assert stop["stop_reason"] == "candidates_exhausted"
        assert stop["exit_code"] == EXIT_OK
        assert stop["batches"] == 3
        assert stop["purged"] == 3
        assert stop["mode"] == "execute"
        assert stop["run_id"]

    def test_an_alarm_is_logged_as_an_error(self, cli: Cli) -> None:
        cli.couch.down_nodes = {"couchdb@node2"}
        assert cli("run", *EXECUTE, "--log-format", "json") == EXIT_ALERT
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["severity"] == "ERROR"
        assert stop["end"] == "alarm"
        assert stop["stop_reason"] == "node_missing"

    def test_errors_go_to_stderr_as_json(self, cli: Cli) -> None:
        assert cli("run", "--log-format", "json", environ={}) == EXIT_ERROR
        (error,) = events(cli.err.getvalue())
        assert error["severity"] == "ERROR"
        assert error["event"] == "error"
        assert "PURGE_USER" in error["message"]

    def test_health_is_one_event_with_the_verdict(self, cli: Cli) -> None:
        assert cli("health", "--log-format", "json") == EXIT_OK
        (health,) = of_kind(cli, "health")
        assert health["healthy"] is True

    def test_no_secret_is_ever_logged(self, cli: Cli) -> None:
        cli("validate", "--log-format", "json")
        cli("health", "--log-format", "json")
        cli("run", *EXECUTE, "--log-format", "json")
        assert PASSWORD not in cli.output


class TestExitCodes:
    def test_every_normal_ending_exits_zero_and_stays_distinguishable(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--log-format", "json") == EXIT_OK
        assert of_kind(cli, "run_stopped")[-1]["end"] == "stopped"
        assert cli("run", *EXECUTE, "--max-batches", "9", "--log-format", "json") == EXIT_OK
        assert of_kind(cli, "run_stopped")[-1]["end"] == "finished"
        assert [r["end"] for r in cli.runs() if r["finished_at"]] == ["stopped", "finished"]

    def test_alarm_and_error_are_distinct_non_zero_codes(self) -> None:
        assert EXIT_OK == 0
        assert len({EXIT_OK, EXIT_ALERT, EXIT_ERROR}) == 3


def test_each_retry_is_one_warning_event_and_the_stop_counts_them(cli: Cli) -> None:
    cli.data["instance"]["retries"] = {"max_attempts": 2, "first_delay_seconds": 0}
    cli.couch.failures[("GET", "/_membership")] = [httpx.Response(502)]
    assert cli("run", "--log-format", "json") == EXIT_OK
    (retry,) = of_kind(cli, "retry")
    assert retry["severity"] == "WARNING"
    assert (retry["operation"], retry["attempt"], retry["reason"]) == (
        "GET /_membership",
        1,
        "HTTP 502",
    )
    (stop,) = of_kind(cli, "run_stopped")
    assert stop["retries"] == 1


def test_the_stop_event_carries_the_times(cli: Cli) -> None:
    assert cli("run", *EXECUTE, "--max-batches", "2", "--log-format", "json") == EXIT_OK
    (stop,) = of_kind(cli, "run_stopped")
    assert stop["started_at"] == "2026-03-01T09:00:00+00:00"
    assert stop["finished_at"] == "2026-03-01T09:00:30+00:00"
    assert stop["wall_seconds"] == 30.0
    assert stop["phases"]["pause"] == 30.0
    assert sum(stop["phases"].values()) == 30.0
    assert stop["documents_per_hour"] == 240.0
    assert stop["batches_per_hour"] == 240.0
    (batch, _) = of_kind(cli, "batch")
    assert batch["batch"]["duration_seconds"] == 0.0
