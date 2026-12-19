"""Plain-text rendering of reports for the terminal."""

from __future__ import annotations

from collections import Counter
from datetime import datetime

from cht_purge.application.use_cases import HealthReport, Preview, RunReport, StatusReport
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.health import HealthSnapshot
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import Stop

from .config import Config


def header(config: Config) -> str:
    instance = config.instance
    return (
        f"job {config.name} | instance {instance.name} ({instance.environment}) | "
        f"host {instance.hostname} | database {config.settings.database}"
    )


def mode_banner(mode: RunMode, max_batches: int) -> str:
    if mode is RunMode.EXECUTE:
        return f"mode: EXECUTE, documents will be permanently purged (max {max_batches} batch(es))"
    return f"mode: DRY RUN, nothing will be purged (max {max_batches} batch(es))"


def stop_line(stop: Stop | None) -> str:
    if stop is None:
        return "stopped: no stop reason recorded"
    prefix = "ALERT " if stop.reason.is_alert else ""
    return f"{prefix}stopped: {stop.reason} ({stop.detail})"


def _health_brief(snapshot: HealthSnapshot | None) -> str:
    if snapshot is None:
        return "health n/a"
    app = snapshot.application
    latency = f"{app.median_latency_ms:.0f} ms" if app.median_latency_ms is not None else "n/a"
    nodes = len(snapshot.cluster.all_nodes) - len(snapshot.cluster.missing_nodes)
    expected = len(snapshot.cluster.cluster_nodes)
    return f"app {latency}, {app.error_rate:.0%} errors, nodes {nodes}/{expected}"


def batch_line(record: BatchRecord) -> str:
    end = record.offset + len(record.requested) - 1
    kinds = Counter(d.kind.value for d in record.discarded)
    discarded = f"discarded {len(record.discarded)}"
    if kinds:
        discarded += " (" + ", ".join(f"{k} {n}" for k, n in sorted(kinds.items())) + ")"
    purge = f"purge {record.purge.status}"
    if record.purge.latency_ms is not None:
        purge += f" {record.purge.latency_ms:.0f} ms"
    if record.purge.detail:
        purge += f" ({record.purge.detail})"
    catch_up = ", ".join(
        f"{c.index.label} {c.seconds:.1f}s" if c.seconds is not None else f"{c.index.label} LATE"
        for c in record.catch_up
    )
    return (
        f"batch {record.batch_number} [{record.partition} {record.offset}-{end}] "
        f"requested {len(record.requested)}, purged {len(record.purged)}, {discarded} | "
        f"{purge} | catch-up {catch_up or 'n/a'} | {_health_brief(record.health)}"
    )


def run_summary(report: RunReport) -> list[str]:
    lines = []
    if report.preflight is not None and not report.preflight.healthy:
        lines.append("pre-flight health check failed:")
        lines.extend(f"  {s.reason}: {s.detail}" for s in report.preflight.stops)
    purged = sum(len(r.purged) for r in report.records)
    lines.append(f"{len(report.records)} batch(es), {purged} document(s) purged")
    lines.append(stop_line(report.stop))
    return lines


def preview(report: Preview, status: StatusReport) -> list[str]:
    lines = [f"{p.key}: {p.consumed}/{p.total} done" for p in status.summary.partitions]
    if report.position is None:
        lines.append("nothing left to purge")
        return lines
    position = report.position
    lines.append(
        f"next batch {position.batch_number}: partition {position.partition}, "
        f"offset {position.offset}, {len(report.candidates)} candidate(s)"
    )
    lines.append("candidates: " + ", ".join(report.candidates))
    if tuple(report.document_ids) != tuple(str(c) for c in report.candidates):
        lines.append("document ids: " + ", ".join(report.document_ids))
    return lines


def health(report: HealthReport) -> list[str]:
    lines: list[str] = []
    snapshot = report.snapshot
    if snapshot is not None:
        cluster = snapshot.cluster
        up = len(cluster.all_nodes) - len(cluster.missing_nodes)
        lines.append(f"cluster: {up}/{len(cluster.cluster_nodes)} node(s) up")
        for node in cluster.nodes:
            state = "ok" if node.reachable else "UNREACHABLE"
            lines.append(
                f"  {node.name}: {state}, run_queue {node.run_queue}, "
                f"processes {node.process_count}"
            )
        lines.extend(
            f"  indexer {t.design_document} on {t.database}: "
            f"{t.changes_done}/{t.total_changes} changes"
            for t in cluster.indexer_tasks
        )
        app = snapshot.application
        latency = f"{app.median_latency_ms:.0f} ms" if app.median_latency_ms is not None else "n/a"
        backlog = app.sentinel_backlog if app.sentinel_backlog is not None else "n/a"
        lines.append(
            f"application: median {latency}, error rate {app.error_rate:.0%}, "
            f"sentinel backlog {backlog}, version {app.version or 'n/a'}"
        )
    if report.database is not None:
        db = report.database
        lines.append(
            f"database: {db.doc_count} docs, {db.doc_del_count} deleted, "
            f"update_seq {db.update_seq.number}, purge_seq {db.purge_seq.number}"
        )
    if report.lags:
        lines.append("indexes:")
        behind = {lag.index for lag in report.laggards}
        for lag in report.lags:
            state = "behind" if lag.index in behind else "caught up"
            lines.append(
                f"  {lag.index.label}: {lag.pending_changes} pending, "
                f"purge_seq {lag.purge_seq_behind} behind, {state}"
            )
    if report.healthy:
        lines.append("result: HEALTHY")
    else:
        lines.append("result: UNHEALTHY")
        lines.extend(f"  {s.reason}: {s.detail}" for s in report.stops)
    return lines


def _when(moment: datetime | None) -> str:
    return moment.isoformat(timespec="seconds") if moment else "n/a"


def status(report: StatusReport) -> list[str]:
    summary = report.summary
    lines = [
        f"{'partition':<20} {'total':>10} {'done':>10} {'purged':>10} {'remaining':>10} {'%':>7}"
    ]
    for p in summary.partitions:
        lines.append(
            f"{p.key:<20} {p.total:>10} {p.consumed:>10} {p.purged:>10} "
            f"{p.remaining:>10} {p.percent:>6.1f}%"
        )
    lines.append(f"total remaining: {summary.total_remaining}")
    if report.batches_recorded == 0:
        lines.append("no batch recorded yet")
        return lines
    if summary.rate is not None:
        lines.append(
            f"rate (latest run): {summary.rate.candidates_per_hour:.0f} candidates/h, "
            f"{summary.rate.purged_per_hour:.0f} purged/h"
        )
        lines.append(
            f"estimated completion: {_when(summary.estimated_completion)} "
            f"(in {summary.estimated_remaining})"
        )
    if not report.source_matches_checkpoint:
        lines.append("WARNING: the candidate file differs from the one recorded progress refers to")
    lines.append("last " + stop_line(summary.last_stop))
    if summary.last_alerts:
        lines.append("last alerts:")
        lines.extend(
            f"  {_when(a.at)} batch {a.batch_number} ({a.mode}) {a.stop.reason}: {a.stop.detail}"
            for a in summary.last_alerts
        )
    return lines
