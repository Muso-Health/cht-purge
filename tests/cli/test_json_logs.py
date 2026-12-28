import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from cht_purge.cli import render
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
    assert stop["catch_up_wait"] == {
        "median_seconds": 0.0,
        "max_seconds": 0.0,
        "batches_over_30s": 0,
    }


def test_the_summary_shows_the_catch_up_waits(cli: Cli) -> None:
    assert cli("run", *EXECUTE) == EXIT_OK
    assert (
        "index catch-up per batch: median 0.0s, longest 0.0s, 0 batch(es) over 30s"
        in cli.out.getvalue()
    )


VIEW_COMPACTION = {
    "node": "couchdb@node1",
    "type": "view_compaction",
    "database": "shards/e0000000-ffffffff/medic.1700000000",
    "design_document": "_design/medic-client",
    "phase": "ids",
    "progress": 0,
    "changes_done": 347604,
    "total_changes": 55988339,
}


class TestCompactions:
    def test_a_compaction_is_shown_in_batch_lines_and_the_summary(self, cli: Cli) -> None:
        cli.couch.active_tasks = [VIEW_COMPACTION]
        assert cli("run", *EXECUTE, "--max-batches", "1") == EXIT_OK
        text = cli.out.getvalue()
        assert "| compacting index medic _design/medic-client 0%" in text
        assert "compactions seen: 1" in text
        assert (
            "  index compaction of _design/medic-client on shards/e0000000-ffffffff/"
            "medic.1700000000, phase ids, 347604/55988339 (0%)"
        ) in text
        (run,) = cli.runs()[-1:]
        assert run["compactions"][0]["design_document"] == "_design/medic-client"

    def test_status_shows_the_compactions_of_the_last_run(self, cli: Cli) -> None:
        cli.couch.active_tasks = [VIEW_COMPACTION]
        cli("run", *EXECUTE, "--max-batches", "1")
        cli.out.truncate(0)
        assert cli("status") == EXIT_OK
        assert "  compactions seen: 1" in cli.out.getvalue()

    def test_the_stop_event_lists_compactions(self, cli: Cli) -> None:
        cli.couch.active_tasks = [VIEW_COMPACTION]
        assert cli("run", *EXECUTE, "--max-batches", "1", "--log-format", "json") == EXIT_OK
        (stop,) = of_kind(cli, "run_stopped")
        (compaction,) = stop["compactions"]
        assert compaction["kind"] == "index"
        assert compaction["changes_done"] == 347604

    def test_waiting_for_a_compaction_is_one_event_and_ends_normally(self, cli: Cli) -> None:
        cli.data["compaction"] = {"index": {"action": "wait", "max_wait_seconds": 60}}
        cli.couch.active_tasks = [VIEW_COMPACTION]
        assert cli("run", *EXECUTE, "--log-format", "json") == EXIT_OK
        (wait,) = of_kind(cli, "compaction_wait")
        assert wait["severity"] == "NOTICE"
        assert wait["compactions"][0]["design_document"] == "_design/medic-client"
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["stop_reason"] == "compaction_wait_exceeded"
        assert stop["end"] == "stopped"
        assert cli.couch.purge_requests() == []
        (ended,) = of_kind(cli, "compaction_wait_ended")
        assert list(ended)[:4] == list(wait)[:4] == ["severity", "time", "event", "message"]
        assert ended["severity"] == "NOTICE"
        assert ended["message"] == "wait for compaction exceeded its maximum after 60s, 3 readings"
        assert (ended["outcome"], ended["waited_seconds"], ended["readings"]) == ("exceeded", 60, 3)

    def test_a_wait_through_server_errors_ends_by_resuming(self, cli: Cli) -> None:
        cli.data["compaction"] = {"index": {"action": "wait"}}
        cli.data["instance"]["retries"] = {"max_attempts": 2, "first_delay_seconds": 0}
        cli.couch.failures[("GET", "/_active_tasks")] = [httpx.Response(500)] * 2
        assert cli("run", *EXECUTE, "--log-format", "json") == EXIT_OK
        (wait,) = of_kind(cli, "compaction_wait")
        assert wait["compactions"] == []
        assert "cannot be read" in wait["message"]
        (ended,) = of_kind(cli, "compaction_wait_ended")
        assert (ended["outcome"], ended["waited_seconds"], ended["readings"]) == ("resumed", 90, 4)
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["stop_reason"] == "max_batches_reached"
        assert stop["phases"]["waiting"] == 90
        assert len(cli.couch.purge_requests()) == 1

    def test_the_end_of_a_wait_is_one_line_of_text(self, cli: Cli) -> None:
        cli.data["compaction"] = {"index": {"action": "wait", "max_wait_seconds": 60}}
        cli.couch.active_tasks = [VIEW_COMPACTION]
        assert cli("run", *EXECUTE) == EXIT_OK
        assert "wait for compaction exceeded its maximum after 60s, 3 readings" in cli.output


SUSPENDED_VIEW = {**VIEW_COMPACTION, "updated_on": 1700000000}
BUSY_DATABASE = {
    "node": "couchdb@node2",
    "type": "database_compaction",
    "database": "shards/00000000-1fffffff/medic.1700000000",
    "phase": "document_copy",
    "progress": 20,
    "changes_done": 200,
    "total_changes": 1000,
    "updated_on": 1700007190,
}
TWO_HOURS_LATER = "Wed, 15 Nov 2023 00:13:20 GMT"


class TestStalledCompactions:
    def test_a_stalled_compaction_is_ignored_and_reported(self, cli: Cli) -> None:
        cli.data["compaction"] = {"index": {"action": "wait"}, "database": {"action": "wait"}}
        cli.couch.active_tasks = [SUSPENDED_VIEW]
        cli.couch.date = TWO_HOURS_LATER
        assert cli("run", *EXECUTE, "--max-batches", "1", "--log-format", "json") == EXIT_OK
        assert of_kind(cli, "compaction_wait") == []
        (stalled,) = of_kind(cli, "compaction_stalled")
        assert stalled["severity"] == "NOTICE"
        assert stalled["message"] == (
            "ignoring a stalled compaction: index compaction of _design/medic-client on "
            "shards/e0000000-ffffffff/medic.1700000000, phase ids, 347604/55988339 (0%), "
            "no progress for 7200s"
        )
        (compaction,) = stalled["compactions"]
        assert compaction["phase"] == "ids"
        assert compaction["progress"] == 0
        assert compaction["stalled_seconds"] == 7200
        assert compaction["measured_by"] == "server"
        assert len(cli.couch.purge_requests()) == 1
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["stop_reason"] == "max_batches_reached"
        assert stop["compactions"][0]["stalled_seconds"] == 7200

    def test_the_summary_says_a_compaction_was_ignored(self, cli: Cli) -> None:
        cli.data["compaction"] = {"index": {"action": "wait"}}
        cli.couch.active_tasks = [SUSPENDED_VIEW]
        cli.couch.date = TWO_HOURS_LATER
        assert cli("run", *EXECUTE, "--max-batches", "1") == EXIT_OK
        assert "ignored as stalled after 7200s without progress" in cli.out.getvalue()
        assert "ignoring a stalled compaction: index compaction" in cli.output

    def test_a_wait_names_the_stalled_compactions_it_ignores(self, cli: Cli) -> None:
        cli.data["compaction"] = {
            "index": {"action": "wait"},
            "database": {"action": "wait", "max_wait_seconds": 60},
        }
        cli.couch.active_tasks = [SUSPENDED_VIEW, BUSY_DATABASE]
        cli.couch.date = TWO_HOURS_LATER
        assert cli("run", *EXECUTE, "--log-format", "json") == EXIT_OK
        (wait,) = of_kind(cli, "compaction_wait")
        assert [c["type"] for c in wait["compactions"]] == ["database_compaction"]
        (ignored,) = wait["stalled"]
        assert (ignored["type"], ignored["stalled_seconds"]) == ("view_compaction", 7200)
        assert wait["message"].endswith(
            "; ignoring stalled: index compaction of _design/medic-client on "
            "shards/e0000000-ffffffff/medic.1700000000, phase ids, 347604/55988339 (0%), "
            "no progress for 7200s"
        )
        (ended,) = of_kind(cli, "compaction_wait_ended")
        assert ended["outcome"] == "exceeded"
        assert [c["type"] for c in ended["stalled"]] == ["view_compaction"]


class TestSpace:
    def test_the_summary_shows_how_each_size_changed(self, cli: Cli) -> None:
        cli.couch.database_sizes = {"file": 9_000_000_000, "active": 6_000_000_000}
        assert cli("run", *EXECUTE, "--max-batches", "1") == EXIT_OK
        text = cli.out.getvalue()
        assert "space at the end against the start:" in text
        assert "  database:medic: file 9.00 GB (+0 B), live data 6.00 GB (+0 B)" in text
        assert "  view:medic: file 4.10 kB (+0 B), live data 2.05 kB (+0 B)" in text
        assert "  nouveau:medic/contacts: file 8.19 kB (+0 B)" in text

    def test_status_shows_the_space_of_the_last_run(self, cli: Cli) -> None:
        cli("run", *EXECUTE, "--max-batches", "1")
        cli.out.truncate(0)
        assert cli("status") == EXIT_OK
        assert "  space at the end against the start:" in cli.out.getvalue()

    def test_the_stop_event_carries_both_readings(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--max-batches", "1", "--log-format", "json") == EXIT_OK
        (stop,) = of_kind(cli, "run_stopped")
        start, end = stop["space_start"], stop["space_end"]
        assert start["sizes"][0] == {
            "subject": "database:medic",
            "file_bytes": 9000,
            "active_bytes": 6000,
        }
        assert end["taken_at"] >= start["taken_at"]
        (change,) = [c for c in stop["space_change"] if c["subject"] == "database:medic"]
        assert change == {
            "subject": "database:medic",
            "file_bytes_change": 0,
            "active_bytes_change": 0,
        }


def test_sizes_are_written_in_decimal_units() -> None:
    assert render.size_text(0) == "0 B"
    assert render.size_text(999) == "999 B"
    assert render.size_text(1_234) == "1.23 kB"
    assert render.size_text(52_000_000_000) == "52.0 GB"
    assert render.size_text(1_500_000_000_000) == "1.50 TB"
    assert render.signed_size(-2_500_000) == "-2.50 MB"
    assert render.signed_size(0) == "+0 B"


class TestPaceOptions:
    def test_options_set_the_pace_of_this_run_only(self, cli: Cli) -> None:
        args = ("--batch-size", "3", "--pause-seconds", "0", "--fetch-concurrency", "4")
        assert cli("run", *EXECUTE, *args) == EXIT_OK
        text = cli.out.getvalue()
        assert "pace for this run: batch size 3, pause 0s, fetch concurrency 4" in text
        assert (
            "pace used: batch size 3, pause 0s, fetch concurrency 4"
            " (given for this run: batch size, pause, fetch concurrency)"
        ) in text
        (batch,) = cli.audit()
        assert batch["requested"] == ["a", "b", "c"]
        assert batch["pace"] == {"batch_size": 3, "pause_seconds": 0.0, "fetch_concurrency": 4}
        run = cli.runs()[-1]
        assert run["pace_override"] == {
            "batch_size": 3,
            "pause_seconds": 0.0,
            "fetch_concurrency": 4,
        }

    def test_without_options_the_configured_pace_is_shown(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE) == EXIT_OK
        text = cli.out.getvalue()
        assert "pace used: batch size 2, pause 30s, fetch concurrency 1\n" in text
        assert "pace for this run: batch size 2, pause 30s, fetch concurrency 1\n" in text

    def test_a_window_with_its_own_pace_is_named(self, cli: Cli) -> None:
        window = {"days": ["sun"], "hours": "00:00-00:00"}
        cli.data["schedule"] = {
            "time_zone": "UTC",
            "windows": [
                {"name": "fast", **window, "batch": {"size": 3}},
                {"name": "usual", "days": ["mon"], "hours": "00:00-00:00"},
            ],
        }
        assert cli("run") == EXIT_OK
        text = cli.out.getvalue()
        assert "pace in window fast: batch size 3, pause 30s, fetch concurrency 1\n" in text
        assert "pace in window usual" not in text

    def test_only_the_given_values_change(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--fetch-concurrency", "4") == EXIT_OK
        assert (
            "pace used: batch size 2, pause 30s, fetch concurrency 4"
            " (given for this run: fetch concurrency)"
        ) in cli.out.getvalue()

    def test_out_of_range_values_are_refused_before_anything_runs(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--batch-size", "1001") == EXIT_ERROR
        assert "--batch-size: batch size must be between 1 and 1000" in cli.output
        assert cli.couch.requests == []
        assert cli("run", "--fetch-concurrency", "0") == EXIT_ERROR
        assert "--fetch-concurrency: fetch_concurrency must be between 1 and 32" in cli.output
        assert cli("run", "--pause-seconds", "-1") == EXIT_ERROR
        assert "--pause-seconds: pause_seconds must not be negative" in cli.output

    def test_a_batch_size_over_the_server_limit_is_an_alarm(self, cli: Cli) -> None:
        cli.couch.purge_config = {
            node: {"max_document_id_number": "2"} for node in ("couchdb@node1", "couchdb@node2")
        }
        assert cli("run", *EXECUTE, "--batch-size", "3") == EXIT_ALERT
        assert "batch_size_over_server_limit" in cli.out.getvalue()
        assert cli.couch.purge_requests() == []

    def test_the_confirmed_host_is_still_required(self, cli: Cli) -> None:
        assert cli("run", "--execute", "--batch-size", "3") == EXIT_ERROR
        assert cli.couch.requests == []

    def test_the_stop_event_carries_the_paces(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, "--batch-size", "3", "--log-format", "json") == EXIT_OK
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["paces"] == [{"batch_size": 3, "pause_seconds": 30.0, "fetch_concurrency": 1}]
        assert stop["pace_override"]["batch_size"] == 3


def test_the_stop_event_counts_batches_by_result(cli: Cli) -> None:
    assert cli("run", "--max-batches", "2", "--log-format", "json") == EXIT_OK
    (stop,) = of_kind(cli, "run_stopped")
    assert stop["batches"] == 2
    assert stop["batch_results"] == {"dry_run": 2}


def catching_up_only_when_forced(cli: Cli) -> None:
    """The index is one purge behind until something queries it."""
    cli.couch.views["medic"] = {"purge_seq": 0}


INDEX_PATHS = [
    "/_dbs_info",
    "/medic/_design/medic/_info",
    "/medic/_design/medic/_nouveau_info/contacts",
]


class TestForcedUpdates:
    ON = "--forced-index-update"
    OFF = "--no-forced-index-update"

    @pytest.fixture(autouse=True)
    def lagging(self, cli: Cli) -> None:
        catching_up_only_when_forced(cli)

    @staticmethod
    def after_the_purge(cli: Cli) -> list[str]:
        paths = [r.url.path for r in cli.couch.requests]
        return paths[paths.index("/medic/_purge") + 1 :]

    def test_the_option_turns_them_on_for_one_run(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, self.ON, "--log-format", "json") == EXIT_OK
        assert "/medic/_design/medic/_view/by_type" in self.after_the_purge(cli)
        (batch,) = of_kind(cli, "batch")
        view, nouveau = batch["batch"]["catch_up"]
        assert view["caught_up"]
        assert view["initial_purge_seq_behind"] == 1
        assert (view["forced_attempts"], view["forced_result"]) == (1, "updated")
        assert view["forced_seconds"] >= 0
        assert (nouveau["forced_attempts"], nouveau["forced_result"]) == (0, None)
        (stop,) = of_kind(cli, "run_stopped")
        assert stop["forced_updates"] == {
            "enabled": True,
            "batches": 1,
            "attempts": 1,
            "timeouts": 0,
            "disabled": False,
            "refused": [],
        }

    def test_the_start_of_the_run_says_what_applies(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE, self.ON) == EXIT_OK
        text = cli.out.getvalue()
        assert (
            "forced index updates for this run: on (after 5s, 2 at once, 20s each, "
            "at most 5 per index and wait)\n"
        ) in text
        assert "s (forced 1, updated), nouveau:medic/contacts 0.0s |" in text
        assert "forced index updates: 1 in 1 batch(es), 0 timed out" in text

    def test_off_by_default_the_requests_are_those_of_a_plain_wait(self, cli: Cli) -> None:
        assert cli("run", *EXECUTE) == EXIT_ALERT
        text = cli.out.getvalue()
        assert "forced index updates for this run: off\n" in text
        assert "forced index updates: " not in text
        paths = self.after_the_purge(cli)
        assert set(paths[: paths.index("/_membership")]) == set(INDEX_PATHS)
        assert not any("_view" in p or "_nouveau/" in p for p in paths)
        assert "/medic/_design/medic" not in paths

    def test_the_option_turns_a_configured_feature_off(self, cli: Cli) -> None:
        cli.data["indexes"]["forced_update"] = {"enabled": True}
        assert cli("run", *EXECUTE, self.OFF) == EXIT_ALERT
        assert "forced index updates for this run: off\n" in cli.out.getvalue()
        assert "/medic/_design/medic" not in self.after_the_purge(cli)

    def test_the_configuration_alone_turns_them_on(self, cli: Cli) -> None:
        cli.data["indexes"]["forced_update"] = {"enabled": True}
        assert cli("run", *EXECUTE) == EXIT_OK

    def test_a_dry_run_says_it_never_forces(self, cli: Cli) -> None:
        cli.couch.views["medic"] = {}
        assert cli("run", self.ON) == EXIT_OK
        assert "forced index updates for this run: off (a dry run never forces one)\n" in (
            cli.out.getvalue()
        )

    def test_the_option_is_checked_against_the_wait_limit(self, cli: Cli) -> None:
        cli.data["indexes"]["catch_up_timeout_seconds"] = 5
        assert cli("run", *EXECUTE, self.ON) == EXIT_ERROR
        assert "after_seconds must be less than catch_up_timeout_seconds" in cli.output
        assert cli.couch.requests == []

    def test_a_refusal_is_named_in_the_summary(self, cli: Cli) -> None:
        cli.couch.overrides["GET", "/medic/_design/medic"] = httpx.Response(403, json={})
        assert cli("run", *EXECUTE, self.ON) == EXIT_ALERT
        text = cli.out.getvalue()
        assert "refused for view:medic" in text
