import io
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.cli.main import EXIT_ALERT, EXIT_ERROR, EXIT_OK, run_cli
from tests.adapters.fake_couch import PASSWORD, USER, FakeCouch, FakeLeaf
from tests.cli.sample_config import config_data, several_targets_data, write_config

ENV = {"PURGE_USER": USER, "PURGE_PASS": PASSWORD}
JAN_2020_MS = int(datetime(2020, 1, 1, tzinfo=UTC).timestamp() * 1000)


def eligible(form: str = "a") -> list[FakeLeaf]:
    return [FakeLeaf("1-x", {"type": "data_record", "form": form, "reported_date": JAN_2020_MS})]


@dataclass
class Cli:
    tmp_path: Path
    couch: FakeCouch = field(
        default_factory=lambda: FakeCouch(
            documents={"a": eligible(), "b": eligible(), "c": eligible("other"), "d": eligible()},
            views={"medic": {}},
            nouveau={("medic", "contacts"): {}},
        )
    )
    data: dict[str, Any] = field(default_factory=config_data)

    def __post_init__(self) -> None:
        (self.tmp_path / "candidates.csv").write_text(
            "uuid,period\na,2019\nb,2019\nc,2019\nd,2020\ne,2020\n", encoding="utf-8"
        )
        self.clock = FakeClock(datetime(2026, 3, 1, 9, 0, tzinfo=UTC))
        self.out = io.StringIO()
        self.err = io.StringIO()
        self.environ: dict[str, str] = dict(ENV)

    def __call__(self, *args: str, environ: dict[str, str] | None = None) -> int:
        config = write_config(self.tmp_path, self.data)
        command, *rest = args
        return run_cli(
            [command, "--config", str(config), *rest],
            environ=self.environ if environ is None else environ,
            out=self.out,
            err=self.err,
            transport=self.couch.transport(),
            clock=self.clock,
        )

    @property
    def output(self) -> str:
        return self.out.getvalue() + self.err.getvalue()

    def audit(self) -> list[dict[str, Any]]:
        path = self.tmp_path / "audit" / "example--old-reports.jsonl"
        lines = [json.loads(line) for line in path.read_text().splitlines()]
        return [line for line in lines if line["record_type"] == "batch"]

    def runs(self) -> list[dict[str, Any]]:
        path = self.tmp_path / "audit" / "example--old-reports.jsonl"
        lines = [json.loads(line) for line in path.read_text().splitlines()]
        return [line for line in lines if line["record_type"] == "run"]


@pytest.fixture
def cli(tmp_path: Path) -> Cli:
    return Cli(tmp_path)


class TestOfflineCommands:
    def test_validate_checks_config_and_candidates_without_network(self, cli: Cli) -> None:
        assert cli("validate") == EXIT_OK
        assert "2019: 3 candidates" in cli.output
        assert "PURGE_PASS is set" in cli.output
        assert cli.couch.requests == []

    def test_validate_reports_missing_credentials(self, cli: Cli) -> None:
        assert cli("validate", environ={}) == EXIT_ERROR
        assert "PURGE_USER is not set" in cli.output

    def test_plan_shows_next_batch_without_network(self, cli: Cli) -> None:
        assert cli("plan") == EXIT_OK
        assert "next batch 1: partition 2019, offset 0" in cli.output
        assert "a, b" in cli.output
        assert cli.couch.requests == []

    def test_invalid_config(self, cli: Cli) -> None:
        cli.data["batch"]["size"] = 1001
        assert cli("plan") == EXIT_ERROR
        assert "batch.size" in cli.output


class TestRun:
    def test_default_is_a_dry_run(self, cli: Cli) -> None:
        assert cli("run") == EXIT_OK
        assert cli.couch.purge_requests() == []
        assert "DRY RUN" in cli.output
        assert "skipped_dry_run (2 document(s) eligible)" in cli.output
        assert cli.audit()[0]["mode"] == "dry_run"
        assert cli.audit()[0]["purge"]["status"] == "skipped_dry_run"

    def test_execute_requires_confirm_host(self, cli: Cli) -> None:
        assert cli("run", "--execute") == EXIT_ERROR
        assert "--confirm-host" in cli.output
        assert cli.couch.requests == []

    def test_confirm_host_must_match(self, cli: Cli) -> None:
        assert cli("run", "--execute", "--confirm-host", "cht.other.org") == EXIT_ERROR
        assert "does not match" in cli.output
        assert cli.couch.requests == []

    def test_confirm_host_without_execute_is_refused(self, cli: Cli) -> None:
        assert cli("run", "--confirm-host", "cht.example.org") == EXIT_ERROR

    def test_execute_one_batch_by_default(self, cli: Cli) -> None:
        assert cli("run", "--execute", "--confirm-host", "cht.example.org") == EXIT_OK
        assert len(cli.couch.purge_requests()) == 1
        assert set(cli.couch.documents) == {"c", "d"}
        record = cli.audit()[0]
        assert record["purged"] == ["a", "b"]
        assert record["stop"]["reason"] == "max_batches_reached"
        assert "EXECUTE" in cli.output
        assert "max_batches_reached" in cli.output

    def test_execute_until_exhausted_and_resume(self, cli: Cli) -> None:
        host = ("--execute", "--confirm-host", "CHT.example.org")
        assert cli("run", *host) == EXIT_OK
        assert cli("run", *host, "--max-batches", "10") == EXIT_OK
        assert set(cli.couch.documents) == {"c"}
        records = cli.audit()
        assert [r["batch_number"] for r in records] == [1, 2, 3]
        assert records[1]["discarded"][0]["kind"] == "ineligible"
        assert records[2]["discarded"][0] == {
            "candidate_id": "e",
            "document_id": "e",
            "kind": "missing",
            "detail": "",
        }
        assert records[-1]["stop"] is None
        assert cli.runs()[-1]["stop"]["reason"] == "candidates_exhausted"

    def test_alert_exits_with_alert_code(self, cli: Cli) -> None:
        cli.couch.down_nodes = {"couchdb@node2"}
        assert cli("run", "--execute", "--confirm-host", "cht.example.org") == EXIT_ALERT
        assert "node_missing" in cli.output
        assert cli.couch.purge_requests() == []

    def test_the_summary_tells_batches_apart_by_result(self, cli: Cli) -> None:
        assert cli("run", "--max-batches", "2") == EXIT_OK
        assert "2 batch(es) (2 dry run), 0 document(s) purged, 0 retries" in cli.output

    def test_a_failed_purge_is_named_in_the_summary(self, cli: Cli) -> None:
        cli.couch.overrides[("POST", "/medic/_purge")] = httpx.Response(500, json={"error": "x"})
        assert cli("run", *EXECUTE) == EXIT_ALERT
        assert "1 batch(es) (1 purge failed), 0 document(s) purged" in cli.output

    def test_purge_failure_is_audited(self, cli: Cli) -> None:
        cli.couch.overrides[("POST", "/medic/_purge")] = httpx.Response(500, json={"error": "x"})
        assert cli("run", "--execute", "--confirm-host", "cht.example.org") == EXIT_ALERT
        assert cli.audit()[0]["stop"]["reason"] == "purge_failed"
        assert cli.runs()[-1]["stop"]["reason"] == "purge_failed"
        assert cli.audit()[0]["consumed"] == 0

    def test_unlimited_batches(self, cli: Cli) -> None:
        args = ("run", "--execute", "--confirm-host", "cht.example.org")
        assert cli(*args, "--max-batches", "unlimited") == EXIT_OK
        assert "no batch limit" in cli.output
        assert cli.runs()[-1]["stop"]["reason"] == "candidates_exhausted"

    def test_a_partition_limit_keeps_the_run_within_it(self, cli: Cli) -> None:
        args = ("run", "--execute", "--confirm-host", "cht.example.org")
        assert cli(*args, "--max-batches", "unlimited", "--up-to-partition", "2019") == EXIT_OK
        assert set(cli.couch.documents) == {"c", "d"}
        assert cli.runs()[-1]["stop"]["reason"] == "partition_limit_reached"
        assert "up to partition 2019" in cli.output

    def test_plan_within_a_partition_limit(self, cli: Cli) -> None:
        assert cli("plan", "--up-to-partition", "2018") == EXIT_OK
        assert "nothing left to purge up to partition 2018" in cli.output
        assert "next pending candidate is in partition 2019" in cli.output

    def test_an_empty_partition_limit_is_refused(self, cli: Cli) -> None:
        assert cli("run", "--up-to-partition", " ") == EXIT_ERROR
        assert "partition" in cli.output

    def test_bad_batch_limit_is_refused(self, cli: Cli) -> None:
        with pytest.raises(SystemExit):
            cli("run", "--max-batches", "lots")

    def test_missing_credentials_stop_before_any_request(self, cli: Cli) -> None:
        assert cli("run", environ={"PURGE_USER": USER}) == EXIT_ERROR
        assert "PURGE_PASS is not set" in cli.output
        assert cli.couch.requests == []

    def test_max_batches_must_be_positive(self, cli: Cli) -> None:
        with pytest.raises(SystemExit):
            cli("run", "--max-batches", "0")


class TestHealthAndStatus:
    def test_health_reports_every_part(self, cli: Cli) -> None:
        assert cli("health") == EXIT_OK
        output = cli.output
        assert "couchdb@node1" in output
        assert "couchdb@node2" in output
        assert "view:medic" in output
        assert "nouveau:medic/contacts" in output
        assert "sentinel backlog 3" in output
        assert "HEALTHY" in output
        assert cli.couch.purge_requests() == []

    def test_unhealthy(self, cli: Cli) -> None:
        cli.couch.views["medic"] = {"pending": 5000}
        assert cli("health") == EXIT_ALERT
        assert "index_rebuild_alarm" in cli.output

    def test_status_after_runs(self, cli: Cli) -> None:
        cli("run", "--execute", "--confirm-host", "cht.example.org", "--max-batches", "2")
        cli.out.truncate(0)
        assert cli("status") == EXIT_OK
        output = cli.output
        assert "2019" in output
        assert "100.0%" in output
        assert "max_batches_reached" in output

    def test_status_without_records(self, cli: Cli) -> None:
        assert cli("status") == EXIT_OK
        assert "no run recorded yet" in cli.output


def test_password_never_appears_in_any_output(cli: Cli) -> None:
    cli("validate")
    cli("plan")
    cli("health")
    cli("run")
    cli("run", "--execute", "--confirm-host", "cht.example.org")
    cli("status")
    audit_text = (cli.tmp_path / "audit" / "example--old-reports.jsonl").read_text()
    assert PASSWORD not in cli.output
    assert PASSWORD not in audit_text


def schedule(hours: str) -> dict[str, Any]:
    days = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
    return {
        "time_zone": "UTC",
        "windows": [{"name": "morning", "days": days, "hours": hours, "batch": {"size": 1}}],
    }


class TestOperatingWindows:
    def test_run_outside_a_window_stops_normally(self, cli: Cli) -> None:
        cli.data["schedule"] = schedule("10:00-11:00")
        assert cli("run", "--execute", "--confirm-host", "cht.example.org") == EXIT_OK
        assert "stopped: window_closed (next window opens at 2026-03-01T10:00:00+00:00)" in (
            cli.output
        )
        assert cli.couch.purge_requests() == []

    def test_wait_for_the_window(self, cli: Cli) -> None:
        cli.data["schedule"] = schedule("10:00-11:00")
        args = ("run", "--execute", "--confirm-host", "cht.example.org", "--when-closed", "wait")
        assert cli(*args) == EXIT_OK
        assert "waiting for the next window at 2026-03-01T10:00:00+00:00" in cli.output
        assert len(cli.couch.purge_requests()) == 1
        assert cli.audit()[0]["window"] == "morning"
        assert "[window morning]" in cli.output

    def test_status_shows_the_window(self, cli: Cli) -> None:
        cli.data["schedule"] = schedule("08:00-10:00")
        assert cli("status") == EXIT_OK
        assert "window: open (morning), closes at 2026-03-01T10:00:00+00:00" in cli.output

    def test_status_without_schedule(self, cli: Cli) -> None:
        assert cli("status") == EXIT_OK
        assert "window: always open (no schedule configured)" in cli.output


class TestCheckConfig:
    def test_reports_the_configuration_as_key_values_without_network_or_secrets(
        self, cli: Cli
    ) -> None:
        assert cli("check-config", environ={}) == EXIT_OK
        assert cli.out.getvalue().splitlines() == [
            "valid=true",
            "instance=example",
            "host=cht.example.org",
            "environment=test",
            "target=document",
            "database=medic",
            "targets=document",
        ]
        assert cli.couch.requests == []

    def test_an_invalid_configuration_fails(self, cli: Cli) -> None:
        cli.data["batch"]["size"] = 1001
        assert cli("check-config", environ={}) == EXIT_ERROR
        assert "batch.size" in cli.err.getvalue()


class TestSeveralTargets:
    @pytest.fixture
    def several(self, cli: Cli) -> Cli:
        cli.data = several_targets_data()
        return cli

    def test_check_config_lists_every_target(self, several: Cli) -> None:
        assert several("check-config", environ={}) == EXIT_OK
        assert several.out.getvalue().splitlines() == [
            "valid=true",
            "instance=example",
            "host=cht.example.org",
            "environment=test",
            "targets=document,info",
        ]

    def test_check_config_of_one_target(self, several: Cli) -> None:
        assert several("check-config", "--target", "info", environ={}) == EXIT_OK
        lines = several.out.getvalue().splitlines()
        assert "target=info" in lines
        assert "database=medic-sentinel" in lines
        assert lines[-1] == "targets=document,info"

    @pytest.mark.parametrize("command", ["validate", "plan", "status", "health", "run", "verify"])
    def test_commands_on_a_target_need_one(self, several: Cli, command: str) -> None:
        assert several(command) == EXIT_ERROR
        assert "several targets (document, info): choose one with --target" in several.output
        assert several.couch.requests == []

    def test_an_unknown_target_is_refused(self, several: Cli) -> None:
        assert several("plan", "--target", "other") == EXIT_ERROR
        assert "no target 'other'" in several.output

    def test_a_single_target_file_accepts_its_own_name(self, cli: Cli) -> None:
        assert cli("plan", "--target", "document") == EXIT_OK
        assert cli("plan", "--target", "info") == EXIT_ERROR


NO_WAIT = {"max_attempts": 3, "max_wait_seconds": 1, "first_delay_seconds": 0}
EXECUTE = ("--execute", "--confirm-host", "cht.example.org")


class TestTransientFailures:
    def test_a_transient_failure_is_retried_logged_and_counted(self, cli: Cli) -> None:
        cli.data["instance"]["retries"] = NO_WAIT
        failure = httpx.Response(503, text="no server available")
        cli.couch.failures[("POST", "/medic/_bulk_get")] = [failure]
        assert cli("run", *EXECUTE) == EXIT_OK
        assert (
            "retry POST /medic/_bulk_get: HTTP 503 no server available; attempt 2 after 0.0s"
            in (cli.output)
        )
        assert "retries 1" in cli.output
        (batch,) = cli.audit()
        assert batch["purged"] == ["a", "b"]
        assert [r["operation"] for r in batch["retries"]] == ["POST /medic/_bulk_get"]
        assert cli.runs()[-1]["retries"] == 1

    def test_a_persistent_failure_stops_the_run_as_before(self, cli: Cli) -> None:
        cli.data["instance"]["retries"] = NO_WAIT
        cli.couch.failures[("POST", "/medic/_bulk_get")] = [httpx.Response(503)] * 3
        assert cli("run", *EXECUTE) == EXIT_ALERT
        assert "unexpected_response" in cli.output
        assert "(3 attempts)" in cli.output
        assert cli.couch.purge_requests() == []


class TestTimes:
    def test_each_batch_line_shows_its_duration(self, cli: Cli) -> None:
        assert cli("run") == EXIT_OK
        assert "batch 1 [2019 0-1] 0.0s, requested 2" in cli.output

    def test_the_summary_shows_the_wall_clock_time_and_its_breakdown(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--max-batches", "2") == EXIT_OK
        output = cli.output
        assert (
            "2 batch(es) (1 purged, 1 nothing to purge), 2 document(s) purged, 0 retries" in output
        )
        assert (
            "started 2026-03-01T09:00:00+00:00, ended 2026-03-01T09:00:30+00:00, "
            "wall-clock 30.0s" in output
        )
        assert (
            "time: fetch 0.0s, purge 0.0s, index catch-up 0.0s, pause 30.0s (100%), "
            "state recording 0.0s, health checks 0.0s, other 0.0s" in output
        )
        assert "rate: 240 documents/h, 240.0 batches/h" in output

    def test_status_shows_the_last_run_and_its_times(self, cli: Cli) -> None:
        cli("run", *EXECUTE, "--max-batches", "2")
        cli.out.truncate(0)
        assert cli("status") == EXIT_OK
        output = cli.output
        assert "last run: 2 batch(es), 2 document(s) purged, 0 retries" in output
        assert "wall-clock 30.0s" in output
        assert "pause 30.0s (100%)" in output
        assert "rate: 240 documents/h" in output

    def test_the_run_record_keeps_the_times(self, cli: Cli) -> None:
        cli("run", *EXECUTE, "--max-batches", "2")
        run = cli.runs()[-1]
        assert run["purged"] == 2
        assert run["timing"]["wall_seconds"] == 30.0
        assert run["timing"]["phases"]["pause"] == 30.0


class TestServerPurgeLimit:
    def test_a_batch_larger_than_the_server_accepts_is_refused_before_any_batch(
        self, cli: Cli
    ) -> None:
        limited = {"max_document_id_number": "1"}
        cli.couch.purge_config = {node: limited for node in cli.couch.cluster_nodes}
        assert cli("run", *EXECUTE) == EXIT_ALERT
        assert "batch_size_over_server_limit" in cli.output
        assert "batch size 2 exceeds the 1 document ids" in cli.output
        assert cli.couch.purge_requests() == []

    def test_the_summary_shows_the_server_limits(self, cli: Cli) -> None:
        assert cli("run") == EXIT_OK
        assert "server purge limits: 100 document ids, 1000 revisions per request" in cli.output

    def test_unreadable_limits_are_said_and_do_not_stop_the_run(self, cli: Cli) -> None:
        cli.couch.config_refused = httpx.Response(403, json={"error": "forbidden"})
        assert cli("run", *EXECUTE) == EXIT_OK
        assert "server purge limits: unknown document ids, unknown revisions" in cli.output

    def test_the_json_event_carries_the_limits(self, cli: Cli) -> None:
        assert cli("run", "--log-format", "json") == EXIT_OK
        lines = [json.loads(line) for line in cli.out.getvalue().splitlines()]
        (stopped,) = [e for e in lines if e["event"] == "run_stopped"]
        assert stopped["server_purge_limits"] == {"document_ids": 100, "revisions": 1000}
