"""Generates the Grafana dashboard from the reporting views: python -m tools.grafana_dashboard.

Writes deploy/grafana/dashboards/cht-purge.json; --check only compares and exits 1 on a
difference. Panels use core panel types only and run on Grafana 10.0 and later.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

JSON = dict[str, Any]

OUTPUT = (
    Path(__file__).resolve().parents[1] / "deploy" / "grafana" / "dashboards" / "cht-purge.json"
)
GRID_WIDTH = 24
DATASOURCE: JSON = {"type": "postgres", "uid": "${datasource}"}
TARGET = "list = '${list}' AND target = '${target}'"
IN_RANGE = "$__timeFilter(time)"
GROUP = "$__timeGroupAlias(time, $__interval, NULL)"
TABLE: JSON = {"showHeader": True, "cellHeight": "sm"}
TEXT_COLOR: JSON = {"color": {"mode": "fixed", "fixedColor": "text"}}
WHOLE: JSON = {"decimals": 0, **TEXT_COLOR}

END_COLORS: JSON = {
    "type": "value",
    "options": {
        "alarm": {"color": "red", "index": 0},
        "stopped": {"color": "green", "index": 1},
        "finished": {"color": "blue", "index": 2},
        "running": {"color": "yellow", "index": 3},
    },
}
REPAIR_COLORS: JSON = {
    "type": "value",
    "options": {
        "open": {"color": "red", "index": 0},
        "repaired": {"color": "green", "index": 1},
        "left_alone": {"color": "orange", "index": 2},
    },
}


def query(sql: str, fmt: str = "table", ref: str = "A") -> JSON:
    return {
        "refId": ref,
        "datasource": DATASOURCE,
        "editorMode": "code",
        "format": fmt,
        "rawQuery": True,
        "rawSql": " ".join(sql.split()),
    }


def colored(column: str, mapping: JSON) -> JSON:
    return {
        "matcher": {"id": "byName", "options": column},
        "properties": [
            {"id": "mappings", "value": [mapping]},
            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
        ],
    }


def on_right(column: str, *extra: JSON) -> JSON:
    return {
        "matcher": {"id": "byName", "options": column},
        "properties": [{"id": "custom.axisPlacement", "value": "right"}, *extra],
    }


class Layout:
    """Places panels left to right in rows of the 24-column grid, numbering them in order."""

    def __init__(self) -> None:
        self.panels: list[JSON] = []
        self._next_id = 1
        self._y = 0
        self._x = 0
        self._row_height = 0

    def row(self, title: str) -> None:
        self.panels.append(
            {
                "type": "row",
                "id": self._next_id,
                "title": title,
                "collapsed": False,
                "gridPos": {"h": 1, "w": GRID_WIDTH, "x": 0, "y": self._y},
                "panels": [],
            }
        )
        self._next_id += 1
        self._y += 1

    def end_row(self) -> None:
        self._y += self._row_height
        self._x = 0
        self._row_height = 0

    def panel(
        self,
        kind: str,
        title: str,
        width: int,
        height: int,
        sql: str,
        *,
        fmt: str = "table",
        description: str = "",
        unit: str | None = None,
        options: JSON | None = None,
        defaults: JSON | None = None,
        overrides: list[JSON] | None = None,
    ) -> JSON:
        if self._x + width > GRID_WIDTH:
            self.end_row()
        field_defaults = dict(defaults or {})
        if unit:
            field_defaults["unit"] = unit
        added: JSON = {
            "type": kind,
            "id": self._next_id,
            "title": title,
            "description": description,
            "datasource": DATASOURCE,
            "gridPos": {"h": height, "w": width, "x": self._x, "y": self._y},
            "targets": [query(sql, fmt)],
            "fieldConfig": {"defaults": field_defaults, "overrides": overrides or []},
            "options": options or {},
        }
        self.panels.append(added)
        self._next_id += 1
        self._x += width
        self._row_height = max(self._row_height, height)
        return added

    def stat(
        self,
        title: str,
        width: int,
        sql: str,
        *,
        unit: str | None = None,
        description: str = "",
        defaults: JSON | None = None,
        text_mode: str = "value",
    ) -> None:
        self.panel(
            "stat",
            title,
            width,
            4,
            sql,
            unit=unit,
            description=description,
            defaults=defaults,
            options={
                "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                "colorMode": "value",
                "graphMode": "none",
                "justifyMode": "auto",
                "textMode": text_mode,
                "orientation": "auto",
            },
        )

    def series(
        self,
        title: str,
        width: int,
        height: int,
        sql: str,
        *,
        unit: str | None = None,
        description: str = "",
        stacked: bool = False,
        bars: bool = False,
        counts: bool = False,
        overrides: list[JSON] | None = None,
        interval: str = "5m",
    ) -> None:
        custom = {
            "drawStyle": "bars" if bars else "line",
            "fillOpacity": 60 if (stacked or bars) else 10,
            "lineWidth": 1,
            "showPoints": "never",
            "spanNulls": False,
            "stacking": {"mode": "normal" if stacked else "none", "group": "A"},
        }
        defaults: JSON = {"custom": custom, **({"min": 0, "decimals": 0} if counts else {})}
        added = self.panel(
            "timeseries",
            title,
            width,
            height,
            sql,
            fmt="time_series",
            unit=unit,
            description=description,
            defaults=defaults,
            overrides=overrides,
            options={
                "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                "tooltip": {"mode": "multi", "sort": "none"},
            },
        )
        added["interval"] = interval

    def table(
        self,
        title: str,
        width: int,
        height: int,
        sql: str,
        *,
        overrides: list[JSON] | None = None,
    ) -> None:
        self.panel("table", title, width, height, sql, overrides=overrides, options=TABLE)


def where_are_we(layout: Layout) -> None:
    layout.row("Where are we")
    layout.stat(
        "Done",
        6,
        f'SELECT percent_done AS "Done" FROM report_target_progress WHERE {TARGET}',
        unit="percent",
        description="Candidates settled (purged, absent or skipped) out of all candidates.",
        defaults={
            "min": 0,
            "max": 100,
            "decimals": 2,
            "color": {"mode": "thresholds"},
            "thresholds": {"mode": "absolute", "steps": [{"color": "blue", "value": None}]},
        },
    )
    layout.stat(
        "Candidates",
        18,
        'SELECT purged AS "Purged", absent AS "Absent", skipped AS "Skipped",'
        f' pending AS "Pending", total AS "Total" FROM report_target_progress WHERE {TARGET}',
        description="Purged: removed by this tool. Absent: already gone. Skipped: not eligible. "
        "Pending: not handled yet.",
        defaults=WHOLE,
        text_mode="value_and_name",
    )
    layout.panel(
        "bargauge",
        "Done per partition",
        8,
        8,
        f"SELECT partition, percent_done FROM report_progress WHERE {TARGET}"
        " AND partition IN ($partition) ORDER BY partition",
        unit="percent",
        defaults={
            "min": 0,
            "max": 100,
            "decimals": 1,
            "color": {"mode": "fixed", "fixedColor": "blue"},
        },
        options={
            "reduceOptions": {
                "calcs": ["lastNotNull"],
                "fields": "/^percent_done$/",
                "values": True,
            },
            "orientation": "horizontal",
            "displayMode": "basic",
            "showUnfilled": True,
        },
    )
    layout.table(
        "Partitions",
        16,
        8,
        'SELECT partition AS "Partition", total AS "Total", purged AS "Purged",'
        ' absent AS "Absent", skipped AS "Skipped", pending AS "Pending",'
        f' percent_done AS "% done" FROM report_progress WHERE {TARGET}'
        " AND partition IN ($partition) ORDER BY partition",
    )
    layout.series(
        "Documents in the database",
        24,
        6,
        f'SELECT {GROUP}, min(doc_count) AS "Documents", max(doc_del_count) AS'
        f' "Deleted documents" FROM report_database WHERE {IN_RANGE} AND {TARGET}'
        " AND mode = 'execute' GROUP BY 1 ORDER BY 1",
        description="Document counts of the target database, read after each batch.",
        overrides=[on_right("Deleted documents")],
    )
    layout.end_row()


def when_does_it_finish(layout: Layout) -> None:
    layout.row("When does it finish")
    layout.stat(
        "Estimated completion",
        6,
        'SELECT extract(epoch FROM estimated_completion) * 1000 AS "Estimated completion"'
        f" FROM report_forecast WHERE {TARGET}",
        unit="dateTimeAsIso",
        description="Pending candidates divided by the average pace of the last 7 days, hours "
        "outside operating windows included.",
        defaults=TEXT_COLOR,
    )
    layout.stat(
        "Candidates per hour (7 days)",
        6,
        f'SELECT candidates_per_hour AS "Candidates per hour" FROM report_forecast WHERE {TARGET}',
        defaults=WHOLE,
    )
    layout.stat(
        "Purged per hour (24 h)",
        6,
        f'SELECT documents_per_hour AS "Purged per hour" FROM report_forecast WHERE {TARGET}',
        defaults=WHOLE,
    )
    layout.stat(
        "Purged in the last 24 h",
        6,
        f'SELECT purged_last_24h AS "Purged, last 24 h" FROM report_forecast WHERE {TARGET}',
        defaults=WHOLE,
    )
    layout.series(
        "Documents purged, cumulative",
        12,
        8,
        f'SELECT {GROUP}, max(purged_total) AS "Purged (cumulative)" FROM report_purge_timeline'
        f" WHERE {IN_RANGE} AND {TARGET} GROUP BY 1 ORDER BY 1",
        description="Running total for the target, all partitions.",
    )
    layout.series(
        "Documents purged per interval",
        12,
        8,
        f'SELECT {GROUP}, sum(purged) AS "Purged" FROM report_purge_timeline'
        f" WHERE {IN_RANGE} AND {TARGET} AND partition IN ($partition) GROUP BY 1 ORDER BY 1",
        bars=True,
        interval="1h",
    )
    layout.end_row()


def is_it_getting_slower(layout: Layout) -> None:
    layout.row("Is it getting slower")
    layout.series(
        "Time per batch, by step (average)",
        16,
        9,
        f'SELECT {GROUP}, avg(fetch_seconds) AS "Fetch", avg(purge_seconds) AS "Purge",'
        ' avg(catch_up_seconds) AS "Index catch-up", avg(health_seconds) AS "Health checks",'
        ' avg(state_seconds) AS "State recording", avg(other_seconds) AS "Other"'
        f" FROM report_batch_timing WHERE {IN_RANGE} AND {TARGET} AND mode = 'execute'"
        " AND partition IN ($partition) GROUP BY 1 ORDER BY 1",
        unit="s",
        stacked=True,
        description="Where the time of a batch goes. Pauses between batches are not included.",
    )
    layout.series(
        "Batch duration",
        8,
        9,
        f'SELECT {GROUP}, avg(total_seconds) AS "Average", max(total_seconds) AS "Slowest"'
        f" FROM report_batch_timing WHERE {IN_RANGE} AND {TARGET} AND mode = 'execute'"
        " AND partition IN ($partition) GROUP BY 1 ORDER BY 1",
        unit="s",
    )
    layout.end_row()


def which_index_is_the_bottleneck(layout: Layout) -> None:
    layout.row("Which index is the bottleneck")
    layout.series(
        "Index catch-up time (average)",
        16,
        9,
        f"SELECT {GROUP}, index_label AS metric, avg(seconds) AS seconds FROM report_index_catch_up"
        f" WHERE {IN_RANGE} AND {TARGET} AND mode = 'execute' GROUP BY 1, 2 ORDER BY 1",
        unit="s",
        description="Time each watched index needed to catch up after a purge.",
    )
    layout.panel(
        "bargauge",
        "Slowest indexes over the range",
        8,
        9,
        "SELECT index_label, avg(seconds) AS average_seconds FROM report_index_catch_up"
        f" WHERE {IN_RANGE} AND {TARGET} AND mode = 'execute' GROUP BY 1 ORDER BY 2 DESC",
        unit="s",
        defaults={"decimals": 1, "min": 0, "color": {"mode": "continuous-GrYlRd"}},
        options={
            "reduceOptions": {
                "calcs": ["lastNotNull"],
                "fields": "/^average_seconds$/",
                "values": True,
            },
            "orientation": "horizontal",
            "displayMode": "gradient",
            "showUnfilled": True,
        },
    )
    layout.end_row()


def what_is_the_server_compacting(layout: Layout) -> None:
    layout.row("What is the server compacting")
    layout.table(
        "Compactions seen during runs",
        24,
        8,
        'SELECT first_seen AS "First seen", last_seen AS "Last seen", kind AS "Kind",'
        ' design_document AS "Design document", shard AS "Shard", phase AS "Phase",'
        ' progress AS "Progress", seconds_seen AS "Seen for", run_id AS "Run"'
        f" FROM report_compactions WHERE {TARGET} AND first_seen <= $__timeTo()"
        " AND last_seen >= $__timeFrom() ORDER BY first_seen DESC LIMIT 200",
        overrides=[
            {
                "matcher": {"id": "byName", "options": "Seen for"},
                "properties": [{"id": "unit", "value": "s"}],
            },
            {
                "matcher": {"id": "byName", "options": "Progress"},
                "properties": [{"id": "unit", "value": "percent"}],
            },
        ],
    )
    layout.end_row()


def how_much_space_came_back(layout: Layout) -> None:
    sizes = f"FROM report_sizes WHERE {IN_RANGE} AND {TARGET}"
    reclaimed = f"FROM report_space_reclaimed WHERE {IN_RANGE} AND {TARGET}"
    bytes_overrides = [
        {
            "matcher": {"id": "byName", "options": name},
            "properties": [{"id": "unit", "value": "bytes"}],
        }
        for name in ("File", "Live data")
    ]
    layout.row("How much space came back")
    layout.stat(
        "Database file given back",
        6,
        f"SELECT sum(file_bytes_reclaimed) AS file_bytes {reclaimed} AND kind = 'database'",
        unit="bytes",
        description="How much smaller the database file was at the end of runs than at their"
        " start, over the range. Only a compaction shrinks the file.",
        defaults=TEXT_COLOR,
    )
    layout.stat(
        "Live data removed",
        6,
        f"SELECT sum(active_bytes_reclaimed) AS active_bytes {reclaimed} AND kind = 'database'",
        unit="bytes",
        description="Drop in the database's live data across runs, over the range.",
        defaults=TEXT_COLOR,
    )
    layout.stat(
        "Reclaimable now",
        6,
        f"SELECT time, reclaimable_bytes {sizes} AND kind = 'database' ORDER BY time",
        unit="bytes",
        description="File size minus live data at the latest reading: what a database"
        " compaction can give back.",
        defaults=TEXT_COLOR,
    )
    layout.stat(
        "Index files given back",
        6,
        f"SELECT sum(file_bytes_reclaimed) AS file_bytes {reclaimed} AND kind <> 'database'",
        unit="bytes",
        defaults=TEXT_COLOR,
    )
    layout.series(
        "Database file and live data",
        12,
        8,
        f'SELECT time, file_bytes AS "File", active_bytes AS "Live data" {sizes}'
        " AND kind = 'database' ORDER BY 1",
        unit="bytes",
        description="Sizes read at the start and the end of every run.",
    )
    layout.series(
        "Index file sizes",
        12,
        8,
        f"SELECT time, subject AS metric, file_bytes {sizes} AND kind <> 'database' ORDER BY 1",
        unit="bytes",
        description="File size of each watched index, read at the start and the end of runs.",
    )
    layout.table(
        "Space given back per run",
        24,
        8,
        'SELECT time AS "Run ended", subject AS "Object", file_bytes_reclaimed AS "File",'
        ' active_bytes_reclaimed AS "Live data", run_id AS "Run"'
        f" {reclaimed} ORDER BY time DESC, subject LIMIT 300",
        overrides=bytes_overrides,
    )
    layout.end_row()


def are_users_affected(layout: Layout) -> None:
    health = f"FROM report_application_health WHERE {IN_RANGE} AND {TARGET} GROUP BY 1 ORDER BY 1"
    layout.row("Are users affected")
    layout.series(
        "Application response time",
        12,
        8,
        f'SELECT {GROUP}, avg(median_latency_ms) AS "Median (average)",'
        f' max(median_latency_ms) AS "Median (worst)" {health}',
        unit="ms",
        description="Median response time of the CHT probes, after each batch.",
    )
    layout.series(
        "Sentinel backlog",
        12,
        8,
        f'SELECT {GROUP}, max(sentinel_backlog) AS "Sentinel backlog" {health}',
        description="Changes Sentinel has not processed yet.",
    )
    layout.series(
        "Probe error rate",
        12,
        6,
        f'SELECT {GROUP}, max(error_rate) AS "Error rate" {health}',
        unit="percentunit",
    )
    layout.series(
        "Cluster nodes missing or unreachable",
        12,
        6,
        f'SELECT {GROUP}, max(nodes_missing + nodes_unreachable) AS "Nodes missing" {health}',
        bars=True,
        interval="1h",
    )
    layout.end_row()


def what_stopped_and_why(layout: Layout) -> None:
    layout.row("What stopped and why")
    layout.table(
        "Now",
        24,
        4,
        'SELECT last_run_end AS "Last run", last_stop_reason AS "Stop reason",'
        ' last_stop_detail AS "Detail", last_progress_at AS "Last batch",'
        ' window_name AS "Window", window_opens_at AS "Window opens",'
        ' window_closes_at AS "Window closes", expecting_progress AS "Expecting progress",'
        ' round(minutes_without_progress::numeric) AS "Minutes without progress"'
        f" FROM report_target_status WHERE {TARGET}",
        overrides=[colored("Last run", END_COLORS)],
    )
    layout.table(
        "Stops",
        12,
        10,
        'SELECT time AS "Time", run_end AS "Ended", stop_reason AS "Reason",'
        ' stop_detail AS "Detail", mode AS "Mode" FROM report_stops'
        f" WHERE {IN_RANGE} AND {TARGET} ORDER BY time DESC LIMIT 200",
        overrides=[colored("Ended", END_COLORS)],
    )
    layout.table(
        "Runs",
        12,
        10,
        'SELECT started_at AS "Started", finished_at AS "Finished", mode AS "Mode",'
        ' run_end AS "Ended", stop_reason AS "Reason", batches AS "Batches",'
        ' purged AS "Purged", duration_seconds AS "Duration",'
        ' round(documents_per_hour) AS "Documents/h", retries AS "Retries" FROM report_runs'
        f" WHERE {TARGET} AND started_at <= $__timeTo()"
        " AND coalesce(finished_at, now()) >= $__timeFrom() ORDER BY started_at DESC LIMIT 100",
        overrides=[
            colored("Ended", END_COLORS),
            {
                "matcher": {"id": "byName", "options": "Duration"},
                "properties": [{"id": "unit", "value": "s"}],
            },
        ],
    )
    layout.end_row()


def did_purged_documents_come_back(layout: Layout) -> None:
    in_range = "AND started_at <= $__timeTo() AND coalesce(finished_at, now()) >= $__timeFrom()"
    layout.row("Did purged documents come back")
    layout.stat(
        "Open reappeared documents",
        6,
        f'SELECT open_reappeared AS "Open" FROM report_verification_status WHERE {TARGET}',
        description="Documents the last verification pass found again and that were neither "
        "purged again nor left alone. Run verify --repair to handle them.",
        defaults={
            "decimals": 0,
            "color": {"mode": "thresholds"},
            "thresholds": {
                "mode": "absolute",
                "steps": [{"color": "green", "value": None}, {"color": "red", "value": 1}],
            },
        },
    )
    layout.stat(
        "Last verification pass",
        18,
        'SELECT checked AS "Checked", checked - reappeared AS "Still absent",'
        ' reappeared AS "Reappeared", repaired AS "Purged again",'
        f' left_alone AS "Left alone" FROM report_verification_status WHERE {TARGET}',
        description="Counts of the latest verification pass of the target, complete or not.",
        defaults=WHOLE,
        text_mode="value_and_name",
    )
    layout.series(
        "Reappeared documents found",
        12,
        8,
        f'SELECT {GROUP}, count(*) AS "Reappeared" FROM report_reappeared'
        f" WHERE {IN_RANGE} AND {TARGET} AND partition IN ($partition) GROUP BY 1 ORDER BY 1",
        bars=True,
        counts=True,
        interval="1h",
        description="Purged documents found in the database again, at the time a pass found them.",
    )
    layout.series(
        "Candidates checked",
        12,
        8,
        f'SELECT {GROUP}, sum(checked) AS "Checked", sum(reappeared) AS "Reappeared"'
        f" FROM report_verification_checks WHERE {IN_RANGE} AND {TARGET}"
        " AND partition IN ($partition) GROUP BY 1 ORDER BY 1",
        bars=True,
        counts=True,
        interval="1h",
        overrides=[
            on_right(
                "Reappeared",
                {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}},
                {"id": "min", "value": 0},
            )
        ],
    )
    layout.table(
        "Verification passes",
        16,
        8,
        'SELECT started_at AS "Started", finished_at AS "Finished", scope_key AS "Scope",'
        ' checked AS "Checked", reappeared AS "Reappeared", repaired AS "Purged again",'
        ' left_alone AS "Left alone", open_reappeared AS "Open",'
        f' check_method AS "Check" FROM report_verification_passes WHERE {TARGET}'
        f" {in_range} ORDER BY started_at DESC LIMIT 50",
    )
    layout.table(
        "Reappeared per partition (last pass)",
        8,
        8,
        'SELECT partition AS "Partition", checked AS "Checked", reappeared AS "Reappeared",'
        ' percent_reappeared AS "% reappeared" FROM report_verification_partitions'
        f" WHERE {TARGET} AND partition IN ($partition) AND pass_id = (SELECT last_pass_id"
        f" FROM report_verification_status WHERE {TARGET}) ORDER BY partition",
    )
    layout.table(
        "Reappeared documents",
        14,
        9,
        'SELECT time AS "Found", partition AS "Partition", candidate_id AS "Candidate",'
        ' document_id AS "Document", revision AS "Revision", deleted AS "Deleted",'
        ' repair AS "Repair", repair_detail AS "Detail" FROM report_reappeared'
        f" WHERE {IN_RANGE} AND {TARGET} AND partition IN ($partition)"
        " ORDER BY time DESC LIMIT 200",
        overrides=[colored("Repair", REPAIR_COLORS)],
    )
    layout.table(
        "Verification runs",
        10,
        9,
        'SELECT started_at AS "Started", run_end AS "Ended", stop_reason AS "Reason",'
        ' repair AS "Repair", checked AS "Checked", reappeared AS "Reappeared",'
        f' repaired AS "Purged again" FROM report_verification_runs WHERE {TARGET}'
        f" {in_range} ORDER BY started_at DESC LIMIT 100",
        overrides=[colored("Ended", END_COLORS)],
    )
    layout.end_row()


ROWS = (
    where_are_we,
    when_does_it_finish,
    is_it_getting_slower,
    which_index_is_the_bottleneck,
    what_is_the_server_compacting,
    how_much_space_came_back,
    are_users_affected,
    what_stopped_and_why,
    did_purged_documents_come_back,
)


def variable(name: str, label: str, sql: str, **extra: object) -> JSON:
    return {
        "name": name,
        "label": label,
        "type": "query",
        "datasource": DATASOURCE,
        "definition": sql,
        "query": sql,
        "refresh": 1,
        "sort": 1,
        "hide": 0,
        "includeAll": False,
        "multi": False,
        "current": {},
        "options": [],
        **extra,
    }


def dashboard() -> JSON:
    layout = Layout()
    for build_row in ROWS:
        build_row(layout)
    stops = (
        "SELECT time, run_end AS tags, stop_reason || ': ' || stop_detail AS text"
        f" FROM report_stops WHERE {IN_RANGE} AND {TARGET} AND alert"
    )
    return {
        "uid": "cht-purge-progress",
        "title": "CHT purge progress",
        "description": "Progress, pace, index catch-up, application health and stops of a CHT "
        "purge, read from the reporting views of the cht-purge PostgreSQL system of record.",
        "tags": ["cht-purge", "cht"],
        "editable": True,
        "graphTooltip": 1,
        "schemaVersion": 38,
        "version": 1,
        "time": {"from": "now-7d", "to": "now"},
        "refresh": "1m",
        "timezone": "",
        "fiscalYearStartMonth": 0,
        "liveNow": False,
        "links": [],
        "weekStart": "",
        "timepicker": {},
        "annotations": {
            "list": [
                {
                    "name": "Stops",
                    "datasource": DATASOURCE,
                    "enable": True,
                    "iconColor": "red",
                    "rawQuery": stops,
                    "target": query(stops, ref="Anno"),
                }
            ]
        },
        "templating": {
            "list": [
                {
                    "name": "datasource",
                    "label": "Data source",
                    "type": "datasource",
                    "query": "postgres",
                    "regex": "",
                    "hide": 0,
                    "current": {},
                    "options": [],
                    "refresh": 1,
                },
                variable(
                    "list", "Candidate list", "SELECT DISTINCT list FROM report_targets ORDER BY 1"
                ),
                variable(
                    "target",
                    "Target",
                    "SELECT target FROM report_targets WHERE list = '${list}' ORDER BY 1",
                ),
                variable(
                    "partition",
                    "Partition",
                    f"SELECT partition FROM report_progress WHERE {TARGET} ORDER BY 1",
                    includeAll=True,
                    multi=True,
                    current={"selected": True, "text": ["All"], "value": ["$__all"]},
                ),
            ]
        },
        "panels": layout.panels,
    }


def rendered() -> str:
    return json.dumps(dashboard(), indent=2) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate the Grafana dashboard JSON.")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument(
        "--check", action="store_true", help="exit 1 if the file differs, write nothing"
    )
    args = parser.parse_args(argv)
    text = rendered()
    if args.check:
        current = args.output.read_text(encoding="utf-8") if args.output.exists() else ""
        if current != text:
            print(f"{args.output} is out of date: run make grafana-dashboard", file=sys.stderr)
            return 1
        return 0
    args.output.write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
