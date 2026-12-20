"""The Grafana dashboard, data source and alert rules shipped for the team running Grafana."""

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools import grafana_dashboard

from tests.adapters.postgresql.test_reporting_views import (
    REPORTING_VIEWS,
    assert_no_scan_of_large_tables,
)

ROOT = Path(__file__).resolve().parents[2] / "deploy" / "grafana"
DASHBOARD = ROOT / "dashboards" / "cht-purge.json"
DATASOURCE = ROOT / "provisioning" / "datasources" / "cht-purge.yaml"
PROVIDER = ROOT / "provisioning" / "dashboards" / "cht-purge.yaml"
ALERTS = ROOT / "provisioning" / "alerting" / "cht-purge.yaml"
CORE_PANELS = {"row", "stat", "bargauge", "timeseries", "table"}
QUESTIONS = (
    "Where are we",
    "When does it finish",
    "Is it getting slower",
    "Which index is the bottleneck",
    "What is the server compacting",
    "How much space came back",
    "Are users affected",
    "What stopped and why",
    "Did purged documents come back",
)
WRITES = re.compile(
    r"\b(INSERT|UPDATE|DELETE|TRUNCATE|DROP|ALTER|CREATE|GRANT|COPY|CALL|DO)\b", re.IGNORECASE
)
RELATION = re.compile(r"\b(?:FROM|JOIN)\s+(?!LATERAL\b)([A-Za-z_][\w.]*)", re.IGNORECASE)
FUNCTION_SOURCES = {"generate_series", "unnest"}


def relations_of(query: str) -> set[str]:
    without_extract = re.sub(r"\bextract\s*\([^)]*\)", "", query, flags=re.IGNORECASE)
    return set(RELATION.findall(without_extract)) - FUNCTION_SOURCES


def dashboard() -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    return loaded


def alerts() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(ALERTS.read_text(encoding="utf-8"))
    return loaded


def panels() -> list[dict[str, Any]]:
    return [p for p in dashboard()["panels"] if p["type"] != "row"]


def dashboard_queries() -> dict[str, str]:
    found = {f"panel {p['title']}": t["rawSql"] for p in panels() for t in p["targets"]}
    for variable in dashboard()["templating"]["list"]:
        if variable["type"] == "query":
            found[f"variable {variable['name']}"] = variable["query"]
    for annotation in dashboard()["annotations"]["list"]:
        found[f"annotation {annotation['name']}"] = annotation["target"]["rawSql"]
    return found


def alert_queries() -> dict[str, str]:
    return {
        f"alert {rule['title']}": data["model"]["rawSql"]
        for group in alerts()["groups"]
        for rule in group["rules"]
        for data in rule["data"]
        if data["datasourceUid"] != "__expr__"
    }


def all_queries() -> dict[str, str]:
    return {**dashboard_queries(), **alert_queries()}


class GrafanaMacros:
    """The subset of Grafana's PostgreSQL macros and variables the dashboard uses."""

    def __init__(self, list_name: str, target: str, partitions: list[str], days: int) -> None:
        now = datetime.now(UTC)
        self.start = (now - timedelta(days=days)).isoformat()
        self.end = now.isoformat()
        self.values = {
            "${list}": list_name,
            "${target}": target,
            "$partition": ", ".join(f"'{p}'" for p in partitions),
        }

    def expand(self, query: str) -> str:
        query = re.sub(
            r"\$__timeGroupAlias\((\w+),\s*\$__interval(?:,\s*\w+)?\)",
            r'floor(extract(epoch FROM \1) / 3600) * 3600 AS "time"',
            query,
        )
        query = re.sub(
            r"\$__timeFilter\((\w+)\)", rf"\1 BETWEEN '{self.start}' AND '{self.end}'", query
        )
        query = query.replace("$__timeFrom()", f"'{self.start}'::timestamptz")
        query = query.replace("$__timeTo()", f"'{self.end}'::timestamptz")
        for name, value in self.values.items():
            query = query.replace(name, value)
        assert "$" not in query, query
        return query


class TestDashboard:
    def test_identity_and_version(self) -> None:
        loaded = dashboard()
        assert loaded["uid"] == "cht-purge-progress"
        assert loaded["schemaVersion"] == 38
        assert "id" not in loaded

    def test_core_panel_types_only(self) -> None:
        assert {p["type"] for p in dashboard()["panels"]} <= CORE_PANELS

    def test_rows_answer_the_questions_in_order(self) -> None:
        rows = [p["title"] for p in dashboard()["panels"] if p["type"] == "row"]
        assert tuple(rows) == QUESTIONS

    def test_no_data_source_uid_is_hard_coded(self) -> None:
        refs = [p["datasource"] for p in panels()]
        refs += [t["datasource"] for p in panels() for t in p["targets"]]
        refs += [v["datasource"] for v in dashboard()["templating"]["list"] if "datasource" in v]
        refs += [a["datasource"] for a in dashboard()["annotations"]["list"]]
        assert refs
        assert all(ref == {"type": "postgres", "uid": "${datasource}"} for ref in refs)

    def test_variables_pick_data_source_list_target_and_partition(self) -> None:
        variables = {v["name"]: v for v in dashboard()["templating"]["list"]}
        assert list(variables) == ["datasource", "list", "target", "partition"]
        assert variables["datasource"]["type"] == "datasource"
        assert variables["datasource"]["query"] == "postgres"
        assert variables["partition"]["includeAll"]
        assert variables["partition"]["multi"]

    def test_panels_do_not_overlap(self) -> None:
        taken: set[tuple[int, int]] = set()
        for panel in dashboard()["panels"]:
            grid = panel["gridPos"]
            assert grid["x"] + grid["w"] <= 24
            cells = {
                (x, y)
                for x in range(grid["x"], grid["x"] + grid["w"])
                for y in range(grid["y"], grid["y"] + grid["h"])
            }
            assert not cells & taken, panel["title"]
            taken |= cells


class TestQueries:
    @pytest.mark.parametrize("name", sorted(all_queries()))
    def test_reads_reporting_views_only(self, name: str) -> None:
        query = all_queries()[name]
        assert not WRITES.search(query), name
        relations = relations_of(query)
        assert relations, name
        assert relations <= set(REPORTING_VIEWS), (name, relations - set(REPORTING_VIEWS))

    def test_every_reporting_view_is_used(self) -> None:
        used = {r for q in all_queries().values() for r in relations_of(q)}
        assert used == set(REPORTING_VIEWS)


class TestProvisioning:
    def test_data_source_takes_its_connection_from_the_environment(self) -> None:
        (source,) = yaml.safe_load(DATASOURCE.read_text(encoding="utf-8"))["datasources"]
        assert source["uid"] == "cht-purge-postgresql"
        assert source["type"] == "postgres"
        assert source["url"] == "${CHT_PURGE_GRAFANA_DB_HOST}"
        assert source["user"] == "${CHT_PURGE_GRAFANA_DB_USER}"
        assert source["jsonData"]["database"] == "${CHT_PURGE_GRAFANA_DB_NAME}"
        assert source["secureJsonData"] == {"password": "${CHT_PURGE_GRAFANA_DB_PASSWORD}"}
        assert source["jsonData"]["sslmode"] in {"require", "verify-ca", "verify-full"}

    def test_provider_loads_the_dashboard_directory(self) -> None:
        (provider,) = yaml.safe_load(PROVIDER.read_text(encoding="utf-8"))["providers"]
        assert provider["type"] == "file"
        assert provider["options"]["path"].endswith("/cht-purge")
        assert provider["folder"] != dashboard()["title"]

    def test_alert_rules_use_the_provisioned_data_source(self) -> None:
        rules = [rule for group in alerts()["groups"] for rule in group["rules"]]
        assert [rule["uid"] for rule in rules] == [
            "cht-purge-run-alarm",
            "cht-purge-stalled",
            "cht-purge-slow-catch-up",
            "cht-purge-reappeared",
        ]
        for rule in rules:
            sources = {data["datasourceUid"] for data in rule["data"]}
            assert sources == {"cht-purge-postgresql", "__expr__"}
            assert rule["labels"]["tool"] == "cht-purge"
            assert rule["noDataState"] == "OK"

    def test_thresholds_are_variables_with_defaults(self) -> None:
        loaded = alerts()
        assert loaded["x-thresholds"] == {"stalled_minutes": 60, "catch_up_seconds": 300}
        text = ALERTS.read_text(encoding="utf-8")
        assert text.count("*stalled_minutes") == 1
        assert text.count("*catch_up_seconds") == 1
        params = {
            rule["uid"]: data["model"]["conditions"][0]["evaluator"]["params"][0]
            for group in loaded["groups"]
            for rule in group["rules"]
            for data in rule["data"]
            if data["datasourceUid"] == "__expr__"
        }
        assert params == {
            "cht-purge-run-alarm": 0,
            "cht-purge-stalled": 60,
            "cht-purge-slow-catch-up": 300,
            "cht-purge-reappeared": 0,
        }


def execute(database: Any, query: str) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = database.connection.execute(query.encode()).fetchall()
    return rows


class TestAgainstPostgresql:
    @pytest.mark.parametrize("name", sorted(all_queries()))
    def test_runs_on_generated_history(self, demo_database: Any, name: str) -> None:
        macros = GrafanaMacros("demo-reports", "document", ["2016", "2017", "2018"], 8)
        rows = execute(demo_database, macros.expand(all_queries()[name]))
        if name.startswith(("panel", "variable")):
            assert rows, name

    @pytest.mark.parametrize("name", sorted(all_queries()))
    def test_stays_fast_at_scale(self, scale_database: Any, name: str) -> None:
        macros = GrafanaMacros("big", "document", [str(y) for y in range(2016, 2022)], 2)
        assert_no_scan_of_large_tables(scale_database, macros.expand(all_queries()[name]))

    def test_the_stalled_alert_fires_on_a_stalled_open_run(self, database: Any) -> None:
        database.connection.execute(
            "INSERT INTO candidate_list (name) VALUES ('l');"
            "INSERT INTO target (list, name, database, document_id_template)"
            " VALUES ('l', 'document', 'medic', '{candidate_id}');"
            "INSERT INTO run (list, target, run_id, mode, started_at, source_fingerprint)"
            " VALUES ('l', 'document', 'r1', 'execute', now() - interval '2 hours', 'x')"
        )
        (rows,) = [
            execute(database, query)
            for name, query in alert_queries().items()
            if "no progress" in name
        ]
        assert rows[0][:2] == ("l", "document")
        assert float(rows[0][2]) > alerts()["x-thresholds"]["stalled_minutes"]

    def test_the_reappeared_alert_fires_while_findings_are_open(self, database: Any) -> None:
        database.connection.execute(
            "INSERT INTO candidate_list (name) VALUES ('l');"
            "INSERT INTO target (list, name, database, document_id_template)"
            " VALUES ('l', 'document', 'medic', '{candidate_id}');"
            "INSERT INTO verification_pass (list, target, pass_id, scope_key, started_at,"
            " checked, reappeared, repaired, left_alone)"
            " VALUES ('l', 'document', 'p1', 'all', now(), 100, 3, 1, 1)"
        )
        (rows,) = [
            execute(database, query)
            for name, query in alert_queries().items()
            if "reappeared" in name
        ]
        assert rows == [("l", "document", 1)]


class TestPreview:
    COMPOSE = ROOT / "preview" / "compose.yaml"

    def services(self) -> dict[str, Any]:
        loaded: dict[str, Any] = yaml.safe_load(self.COMPOSE.read_text(encoding="utf-8"))
        return loaded["services"]  # type: ignore[no-any-return]

    def test_listens_on_localhost_only(self) -> None:
        for service in self.services().values():
            assert all(str(port).startswith("127.0.0.1:") for port in service["ports"])

    def test_provisions_the_shipped_files(self) -> None:
        mounts = {
            volume.split(":")[1]: (self.COMPOSE.parent / volume.split(":")[0]).resolve()
            for volume in self.services()["grafana"]["volumes"]
        }
        assert mounts == {
            "/etc/grafana/provisioning/datasources": DATASOURCE.parent,
            "/etc/grafana/provisioning/dashboards": PROVIDER.parent,
            "/etc/grafana/provisioning/alerting": ALERTS.parent,
            "/etc/grafana/dashboards/cht-purge": DASHBOARD.parent,
        }
        (provider,) = yaml.safe_load(PROVIDER.read_text(encoding="utf-8"))["providers"]
        assert provider["options"]["path"] == "/etc/grafana/dashboards/cht-purge"

    def test_runs_the_minimum_grafana_with_encrypted_postgresql(self) -> None:
        services = self.services()
        assert services["grafana"]["image"].endswith("grafana/grafana-oss:10.0.13}")
        assert "ssl=on" in services["postgres"]["command"]
        assert services["postgres"]["tmpfs"] == ["/var/lib/postgresql/data"]


def test_the_committed_dashboard_is_what_the_generator_produces() -> None:
    committed = (ROOT / "dashboards" / "cht-purge.json").read_text(encoding="utf-8")
    assert committed == grafana_dashboard.rendered(), "run make grafana-dashboard"


def test_the_generator_check_mode(tmp_path: Path) -> None:
    stale = tmp_path / "dashboard.json"
    stale.write_text("{}\n", encoding="utf-8")
    assert grafana_dashboard.main(["--output", str(stale), "--check"]) == 1
    assert grafana_dashboard.main(["--output", str(stale)]) == 0
    assert grafana_dashboard.main(["--output", str(stale), "--check"]) == 0
