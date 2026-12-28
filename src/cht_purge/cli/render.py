"""Plain-text rendering of reports for the terminal."""

from __future__ import annotations

from collections import Counter
from datetime import datetime
from typing import TYPE_CHECKING

from cht_purge.application.settings import PurgeSettings
from cht_purge.application.use_cases import (
    HealthReport,
    Preview,
    RunReport,
    StatusReport,
    VerificationReport,
)
from cht_purge.domain.audit import BatchRecord, IndexCatchUp, RunRecord
from cht_purge.domain.batch import PurgeLimits
from cht_purge.domain.candidate_files import FileImport, ImportResult, ImportSummary
from cht_purge.domain.candidates import PartitionLimit
from cht_purge.domain.compaction import (
    CompactionSighting,
    CompactionWaitEnd,
    StalledCompaction,
    WaitOutcome,
)
from cht_purge.domain.health import ActiveTask, CompactionKind, HealthSnapshot
from cht_purge.domain.indexes import ForcedUpdateTotals
from cht_purge.domain.pace import Pace, PaceOverride
from cht_purge.domain.retry import Retry
from cht_purge.domain.run import BatchResult, RunMode
from cht_purge.domain.schedule import WindowState
from cht_purge.domain.space import SpaceReading, space_change
from cht_purge.domain.stop import Stop
from cht_purge.domain.timing import LONG_CATCH_UP_SECONDS, CatchUpWaits, Phase, RunTiming
from cht_purge.domain.verification import VerificationBatch, VerificationPass, VerificationScope

from .config import Config, ConfigFile

if TYPE_CHECKING:
    from cht_purge.adapters.postgresql import ReportingGrant


def config_facts(loaded: ConfigFile, chosen: Config | None) -> list[str]:
    """Stable ``key=value`` lines, for scripts; target and database only for a chosen target."""
    instance = loaded.configs[0].instance
    facts = [
        "valid=true",
        f"instance={instance.name}",
        f"host={instance.hostname}",
        f"environment={instance.environment}",
    ]
    if chosen is not None:
        target = chosen.settings.target
        facts += [f"target={target.name}", f"database={target.database}"]
    return [*facts, f"targets={','.join(loaded.names)}"]


def file_header(loaded: ConfigFile) -> str:
    instance = loaded.configs[0].instance
    return (
        f"job {loaded.name} | instance {instance.name} ({instance.environment}) | "
        f"host {instance.hostname} | targets {', '.join(loaded.names)}"
    )


def header(config: Config) -> str:
    instance = config.instance
    target = config.settings.target
    return (
        f"job {config.name} | instance {instance.name} ({instance.environment}) | "
        f"host {instance.hostname} | target {target.name} | database {target.database}"
    )


def mode_banner(mode: RunMode, max_batches: int | None) -> str:
    limit = "no batch limit" if max_batches is None else f"max {max_batches} batch(es)"
    if mode is RunMode.EXECUTE:
        return f"mode: EXECUTE, documents will be permanently purged ({limit})"
    return f"mode: DRY RUN, nothing will be purged ({limit})"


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


def _span(record: BatchRecord) -> str:
    if record.offset is None:
        return record.partition
    return f"{record.partition} {record.offset}-{record.offset + len(record.requested) - 1}"


def _compacting(snapshot: HealthSnapshot | None) -> str:
    """Compactions running on any database when the batch's health was taken."""
    if snapshot is None:
        return ""
    seen: list[str] = []
    for task in snapshot.cluster.active_tasks:
        if task.compaction is None:
            continue
        what = f"{task.compaction} {task.database_name or '?'}"
        if task.compaction is CompactionKind.INDEX and task.design_document:
            what += f" {task.design_document}"
        if task.progress is not None:
            what += f" {task.progress}%"
        if what not in seen:
            seen.append(what)
    return f" | compacting {', '.join(seen)}" if seen else ""


def _catch_up(entry: IndexCatchUp) -> str:
    took = f"{entry.seconds:.1f}s" if entry.seconds is not None else "LATE"
    forced = ""
    if entry.forced_attempts:
        forced = f" (forced {entry.forced_attempts}, {entry.forced_result})"
    return f"{entry.index.label} {took}{forced}"


def batch_line(record: BatchRecord) -> str:
    kinds = Counter(d.kind.value for d in record.discarded)
    discarded = f"discarded {len(record.discarded)}"
    if kinds:
        discarded += " (" + ", ".join(f"{k} {n}" for k, n in sorted(kinds.items())) + ")"
    fetch = f", fetch {record.fetch_seconds:.1f}s" if record.fetch_seconds is not None else ""
    purge = f"purge {record.purge.status}"
    if record.purge.latency_ms is not None:
        purge += f" {record.purge.latency_ms:.0f} ms"
    if record.purge.detail:
        purge += f" ({record.purge.detail})"
    catch_up = ", ".join(map(_catch_up, record.catch_up))
    window = f" [window {record.window}]" if record.window else ""
    retries = f" | retries {len(record.retries)}" if record.retries else ""
    took = f" {record.duration_seconds:.1f}s," if record.duration_seconds is not None else ""
    return (
        f"batch {record.batch_number} [{_span(record)}]{window}{took} "
        f"requested {len(record.requested)}, purged {len(record.purged)}, {discarded}{fetch} | "
        f"{purge} | catch-up {catch_up or 'n/a'} | {_health_brief(record.health)}{retries}"
        f"{_compacting(record.health)}"
    )


def retry_line(retry: Retry) -> str:
    return (
        f"retry {retry.operation}: {retry.reason}; "
        f"attempt {retry.attempt + 1} after {retry.wait_seconds:.1f}s"
    )


def file_import_line(imported: FileImport) -> str:
    if imported.earlier:
        return f"{imported.file.location}: already loaded (import {imported.import_id})"
    return (
        f"{imported.file.location}: rows {imported.rows}, new {imported.new}, "
        f"already known {imported.known} (import {imported.import_id})"
    )


def import_summary(summary: ImportSummary, list_name: str) -> list[str]:
    lines = [
        f"source {summary.source} into list {list_name}: {summary.listed} file(s), "
        f"{len(summary.loaded)} loaded now, {len(summary.earlier)} already loaded, "
        f"{summary.empty} empty skipped",
        f"loaded now: rows {summary.loaded_rows}, new candidates {summary.loaded_new}, "
        f"already known {summary.loaded_known}",
        "every file of the source, per partition:",
    ]
    lines.extend(
        f"  {c.partition}: rows {c.rows}, new {c.new}, already known {c.known}"
        for c in summary.partitions
    )
    lines.append(f"  total: rows {summary.rows}, new {summary.new}, already known {summary.known}")
    if summary.result is ImportResult.MATCHED:
        lines.append(f"expected total {summary.expected_rows}: matches")
    return lines


def import_mismatch(summary: ImportSummary) -> str:
    return (
        f"expected total {summary.expected_rows} does not match: the files of "
        f"{summary.source} hold {summary.rows} rows"
    )


def reporting_grant(grant: ReportingGrant, schema: str) -> list[str]:
    lines = [f"role {grant.role} can read {len(grant.views)} reporting views in schema {schema}"]
    if grant.search_path_set:
        lines.append(f"queries by role {grant.role} find them without naming the schema")
    else:
        lines.append(
            "could not set the role's search_path; ask a database administrator to run: "
            f"{grant.search_path_statement}"
        )
    lines.append("run grant-reporting again after each migrate, for views added later")
    return lines


def compaction_wait_line(
    tasks: tuple[ActiveTask, ...], stalled: tuple[StalledCompaction, ...] = ()
) -> str:
    if not tasks:
        text = "waiting: the running tasks cannot be read, so a compaction may be running"
    else:
        text = "waiting for compaction to end: " + "; ".join(t.describe() for t in tasks)
    if stalled:
        text += "; ignoring stalled: " + "; ".join(s.describe() for s in stalled)
    return text


def compaction_stalled_line(stalled: tuple[StalledCompaction, ...]) -> str:
    noun = "a stalled compaction" if len(stalled) == 1 else f"{len(stalled)} stalled compactions"
    return f"ignoring {noun}: " + "; ".join(s.describe() for s in stalled)


_WAIT_OUTCOMES = {
    WaitOutcome.RESUMED: "ended",
    WaitOutcome.EXCEEDED: "exceeded its maximum",
    WaitOutcome.CUT_SHORT: "was cut short",
}


def compaction_wait_end_line(end: CompactionWaitEnd) -> str:
    return (
        f"wait for compaction {_WAIT_OUTCOMES[end.outcome]} after {end.waited_seconds:.0f}s, "
        f"{end.readings} readings"
    )


def compaction_lines(sightings: tuple[CompactionSighting, ...]) -> list[str]:
    if not sightings:
        return []
    return [f"compactions seen: {len(sightings)}"] + [
        f"  {s.describe()}, seen {_when(s.first_seen)} to {_when(s.last_seen)}" for s in sightings
    ]


_UNITS = ("kB", "MB", "GB", "TB", "PB")


def size_text(size: int) -> str:
    if abs(size) < 1000:
        return f"{size} B"
    value = float(size)
    for unit in _UNITS:
        value /= 1000
        if abs(value) < 1000 or unit == _UNITS[-1]:
            break
    decimals = 0 if abs(value) >= 100 else 1 if abs(value) >= 10 else 2
    return f"{value:.{decimals}f} {unit}"


def signed_size(change: int) -> str:
    return ("-" if change < 0 else "+") + size_text(abs(change))


def _size_part(label: str, after: int | None, change: int | None) -> str | None:
    if after is None:
        return None
    moved = signed_size(change) if change is not None else "change unknown"
    return f"{label} {size_text(after)} ({moved})"


def space_lines(start: SpaceReading | None, end: SpaceReading | None) -> list[str]:
    changes = space_change(start, end)
    if not changes:
        return [] if start is None and end is None else ["space: read only at one end of the run"]
    lines = ["space at the end against the start:"]
    for change in changes:
        parts = [
            part
            for part in (
                _size_part("file", change.file_after, change.file_change),
                _size_part("live data", change.active_after, change.active_change),
            )
            if part
        ]
        lines.append(f"  {change.subject}: {', '.join(parts) or 'not reported'}")
    return lines


_OPTION_NAMES = {
    "batch_size": "batch size",
    "pause_seconds": "pause",
    "fetch_concurrency": "fetch concurrency",
}


def pace_line(label: str, pace: Pace, override: PaceOverride | None = None) -> str:
    line = (
        f"{label}: batch size {pace.batch_size.value}, pause {pace.pause_seconds:g}s, "
        f"fetch concurrency {pace.fetch_concurrency}"
    )
    if override is not None:
        line += f" (given for this run: {', '.join(_OPTION_NAMES[n] for n in override.given)})"
    return line


def starting_lines(settings: PurgeSettings, mode: RunMode) -> list[str]:
    """What this run starts with: its pace, that of any window with its own, forced updates."""
    windows = settings.schedule.windows if settings.schedule else ()
    lines = [pace_line("pace for this run", settings.pace)]
    lines.extend(
        pace_line(f"pace in window {window.name}", window.pace)
        for window in windows
        if window.pace != settings.pace
    )
    forced = settings.forced_update
    if not forced.enabled:
        state = "off"
    elif mode is RunMode.DRY_RUN:
        state = "off (a dry run never forces one)"
    else:
        state = (
            f"on (after {forced.after_seconds:g}s, {forced.concurrency} at once, "
            f"{forced.timeout_seconds:g}s each, at most {forced.max_attempts} per index and wait)"
        )
    return [*lines, f"forced index updates for this run: {state}"]


def pace_lines(paces: tuple[Pace, ...], override: PaceOverride | None) -> list[str]:
    return [pace_line("pace used", pace, override) for pace in paces]


def waiting_line(moment: datetime) -> str:
    return f"outside operating windows; waiting for the next window at {_when(moment)}"


def window_line(state: WindowState | None) -> str:
    if state is None:
        return "window: always open (no schedule configured)"
    if state.window is not None:
        return f"window: open ({state.window.name}), closes at {_when(state.closes_at)}"
    if state.next_opens_at is None:
        return "window: closed, no window opens again"
    return f"window: closed, next opens at {_when(state.next_opens_at)}"


def duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes, rest = divmod(round(seconds), 60)
    if minutes < 60:
        return f"{minutes}m{rest:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m{rest:02d}s"


_RESULT_NAMES = {
    BatchResult.PURGED: "purged",
    BatchResult.NOTHING_TO_PURGE: "nothing to purge",
    BatchResult.DRY_RUN: "dry run",
    BatchResult.STOPPED_BEFORE_PURGE: "stopped before purging",
    BatchResult.PURGE_FAILED: "purge failed",
}


def counts_line(
    batches: int,
    purged: int,
    retries: int,
    results: tuple[tuple[BatchResult, int], ...] | None = None,
) -> str:
    split = ""
    if results:
        split = " (" + ", ".join(f"{count} {_RESULT_NAMES[r]}" for r, count in results) + ")"
    return f"{batches} batch(es){split}, {purged} document(s) purged, {retries} retries"


def times_lines(
    started_at: datetime | None,
    finished_at: datetime | None,
    timing: RunTiming | None,
    batches: int,
    purged: int,
) -> list[str]:
    """When, how long, where the time went (the parts add up to the wall-clock time), how fast."""
    if timing is None:
        return []
    wall = timing.wall_seconds
    parts = []
    for phase in Phase:
        seconds = timing.phases[phase]
        if phase is Phase.WAITING and seconds == 0:
            continue
        share = f" ({seconds / wall:.0%})" if wall > 0 and seconds > 0 else ""
        parts.append(f"{phase.label} {duration(seconds)}{share}")
    lines = [
        f"started {_when(started_at)}, ended {_when(finished_at)}, wall-clock {duration(wall)}",
        "time: " + ", ".join(parts),
    ]
    documents, rate = timing.per_hour(purged), timing.per_hour(batches)
    if documents is not None and rate is not None:
        lines.append(f"rate: {documents:.0f} documents/h, {rate:.1f} batches/h")
    return lines


def catch_up_waits_line(waits: CatchUpWaits) -> str:
    return (
        f"index catch-up per batch: median {duration(waits.median_seconds)}, "
        f"longest {duration(waits.max_seconds)}, "
        f"{waits.long_waits} batch(es) over {LONG_CATCH_UP_SECONDS:g}s"
    )


def forced_updates_line(totals: ForcedUpdateTotals) -> str:
    line = (
        f"forced index updates: {totals.attempts} in {totals.batches} batch(es), "
        f"{totals.timeouts} timed out"
    )
    if totals.disabled:
        line += "; given up for the run after too many failures in a row"
    if totals.refused:
        line += f"; refused for {', '.join(index.label for index in totals.refused)}"
    return line


def limits_line(limits: PurgeLimits) -> str:
    def known(value: int | None) -> str:
        return "unknown" if value is None else str(value)

    return (
        f"server purge limits: {known(limits.max_document_ids)} document ids, "
        f"{known(limits.max_revisions)} revisions per request"
    )


def run_summary(report: RunReport) -> list[str]:
    lines = []
    if report.preflight is not None and not report.preflight.healthy:
        lines.append("pre-flight health check failed:")
        lines.extend(f"  {s.reason}: {s.detail}" for s in report.preflight.stops)
    if report.records_error is not None:
        lines.append(f"WARNING records unavailable: {report.records_error}")
    lines.append(counts_line(report.batches, report.purged, report.retries, report.batch_results))
    if report.server_limits is not None:
        lines.append(limits_line(report.server_limits))
    lines.extend(
        times_lines(
            report.started_at, report.finished_at, report.timing, report.batches, report.purged
        )
    )
    if report.catch_up_waits is not None:
        lines.append(catch_up_waits_line(report.catch_up_waits))
    if report.forced_updates.enabled:
        lines.append(forced_updates_line(report.forced_updates))
    lines.extend(compaction_lines(report.compactions))
    lines.extend(pace_lines(report.paces, report.pace_override))
    lines.extend(space_lines(report.space_start, report.space_end))
    lines.append(stop_line(report.stop))
    return lines


def last_run(run: RunRecord) -> list[str]:
    lines = [f"last run: {counts_line(run.batches, run.purged, run.retries)} (run {run.run_id})"]
    lines.extend(
        f"  {line}"
        for line in times_lines(
            run.started_at, run.finished_at, run.timing, run.batches, run.purged
        )
    )
    lines.extend(f"  {line}" for line in compaction_lines(run.compactions))
    lines.extend(f"  {line}" for line in pace_lines(run.paces, run.pace_override))
    lines.extend(f"  {line}" for line in space_lines(run.space_start, run.space_end))
    return lines


def scope_line(scope: VerificationScope) -> str:
    parts = [
        "partitions " + (", ".join(scope.partitions) if scope.partitions else "all"),
    ]
    if scope.purged_after is not None:
        parts.append(f"purged from {_when(scope.purged_after)}")
    if scope.purged_before is not None:
        parts.append(f"purged before {_when(scope.purged_before)}")
    if scope.sample is not None:
        sample = scope.sample
        parts.append(
            f"sample of {sample.percent:g}%"
            if sample.percent is not None
            else f"sample of about {sample.size}"
        )
    return "; ".join(parts)


def verification_banner(scope: VerificationScope, repair: RunMode | None) -> str:
    if repair is None:
        what = "read-only"
    elif repair is RunMode.DRY_RUN:
        what = "repair as a DRY RUN: nothing will be purged"
    else:
        what = "REPAIR: reappeared eligible documents WILL BE PURGED"
    return f"verification ({what}): {scope_line(scope)}"


def verification_counts(verification: VerificationPass) -> str:
    return (
        f"{verification.checked} checked, {verification.absent} still absent, "
        f"{verification.reappeared} reappeared"
    )


def verification_batch_line(batch: VerificationBatch) -> str:
    reappeared = batch.reappeared
    line = (
        f"check {batch.partition}: {len(batch.findings)} checked, {len(reappeared)} reappeared "
        f"in {batch.check_seconds:.1f}s ({batch.check_method}) | {_health_brief(batch.health)}"
    )
    if batch.retries:
        line += f" | retries {len(batch.retries)}"
    if batch.stop is not None:
        line += f" | stop {batch.stop.reason}"
    return line


def verification_summary(report: VerificationReport) -> list[str]:
    verification = report.verification
    if verification is None:
        return [stop_line(report.stop)]
    lines = [f"pass {verification.pass_id}: {scope_line(verification.scope)}"]
    if report.already_complete:
        lines.append(
            f"already complete: {verification_counts(verification)}; "
            "use --new-pass to check this scope again"
        )
        return lines
    if report.preflight is not None and not report.preflight.healthy:
        lines.append("pre-flight health check failed:")
        lines.extend(f"  {s.reason}: {s.detail}" for s in report.preflight.stops)
    for batch in report.batches:
        lines.extend(
            f"reappeared: {f.candidate_id} (revision {f.revision}"
            + (", deleted" if f.deleted else "")
            + ")"
            for f in batch.reappeared
        )
    if report.repair_records:
        lines.append(
            f"repair: {len(report.repair_records)} batch(es), "
            f"{sum(len(r.purged) for r in report.repair_records)} document(s) purged again"
        )
    state = "pass complete" if verification.complete else "pass open"
    lines.append(f"{state}: {verification_counts(verification)}")
    if verification.reappeared:
        lines.append(
            f"open: {verification.open_reappeared}, purged again: {verification.repaired}, "
            f"left alone: {verification.left_alone}"
        )
    lines.append(stop_line(report.stop))
    return lines


def last_verification(verification: VerificationPass | None) -> list[str]:
    if verification is None:
        return ["no verification pass recorded yet"]
    state = f"complete {_when(verification.finished_at)}" if verification.complete else "open"
    return [
        f"last verification pass {verification.pass_id} ({state}): "
        f"{scope_line(verification.scope)}",
        f"  {verification.checked} checked, {verification.reappeared} reappeared, "
        f"{verification.open_reappeared} open, {verification.repaired} purged again, "
        f"{verification.left_alone} left alone",
    ]


def preview(
    report: Preview, status: StatusReport, up_to: PartitionLimit | None = None
) -> list[str]:
    lines = [f"{p.key}: {p.done}/{p.total} done" for p in status.summary.partitions]
    candidates = report.candidates
    if report.beyond_limit is not None and up_to is not None:
        lines.append(
            f"nothing left to purge up to partition {up_to.last}: "
            f"the next pending candidate is in partition {report.beyond_limit}"
        )
        return lines
    if candidates is None:
        lines.append("nothing left to purge")
        return lines
    where = f", offset {candidates.offset}" if candidates.offset is not None else ""
    lines.append(
        f"next batch {report.batch_number}: partition {candidates.partition}{where}, "
        f"{len(candidates.ids)} candidate(s)"
    )
    lines.append("candidates: " + ", ".join(candidates.ids))
    if report.document_ids != tuple(str(c) for c in candidates.ids):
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
        lines.extend(f"  task: {t.describe()}" for t in cluster.active_tasks)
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
        f"{'partition':<16} {'total':>10} {'purged':>10} {'absent':>10} {'skipped':>10} "
        f"{'pending':>10} {'%':>7}"
    ]
    for p in summary.partitions:
        lines.append(
            f"{p.key:<16} {p.total:>10} {p.purged:>10} {p.absent:>10} {p.skipped:>10} "
            f"{p.pending:>10} {p.percent:>6.1f}%"
        )
    lines.append(f"total pending: {summary.total_pending}")
    lines.append(window_line(report.window))
    if not report.source_matches_checkpoint:
        lines.append("WARNING: the candidate list differs from the one recorded progress refers to")
    if summary.rate is not None:
        lines.append(
            f"rate (latest run): {summary.rate.candidates_per_hour:.0f} candidates/h, "
            f"{summary.rate.purged_per_hour:.0f} purged/h"
        )
        lines.append(
            f"estimated completion: {_when(summary.estimated_completion)} "
            f"(in {summary.estimated_remaining})"
        )
    if summary.last_run is not None and not summary.last_run_unfinished:
        lines.extend(last_run(summary.last_run))
    if summary.last_run_unfinished:
        lines.append("last run: unfinished (still running, or ended without recording its end)")
    elif summary.last_stop is None:
        lines.append("no run recorded yet")
    else:
        lines.append("last " + stop_line(summary.last_stop))
    if summary.last_alerts:
        lines.append("last alerts:")
        lines.extend(
            f"  {_when(a.at)} run {a.run_id} ({a.mode}) {a.stop.reason}: {a.stop.detail}"
            for a in summary.last_alerts
        )
    if report.verification_kept:
        lines.extend(last_verification(report.last_verification))
    return lines
