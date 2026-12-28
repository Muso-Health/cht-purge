"""What the CLI prints: lines for a terminal, or one JSON event per line for a log collector.

JSON events carry ``severity`` and ``message``, the fields Google Cloud Logging and most
collectors read, plus ``event`` and its own fields.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol, TextIO

from cht_purge.adapters.audit_codec import (
    encode,
    encode_compaction,
    encode_pace,
    encode_phases,
    encode_space,
)
from cht_purge.application.use_cases.check_health import HealthReport
from cht_purge.application.use_cases.run_until_stopped import RunReport
from cht_purge.application.use_cases.verify_purged import VerificationReport
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.candidate_files import FileImport, ImportResult, ImportSummary
from cht_purge.domain.compaction import CompactionWaitEnd, StalledCompaction
from cht_purge.domain.health import ActiveTask
from cht_purge.domain.indexes import ForcedUpdateTotals
from cht_purge.domain.retry import Retry
from cht_purge.domain.space import space_change
from cht_purge.domain.stop import RunEnd
from cht_purge.domain.timing import LONG_CATCH_UP_SECONDS, CatchUpWaits
from cht_purge.domain.verification import VerificationBatch

from . import render


class LogFormat(StrEnum):
    TEXT = "text"
    JSON = "json"


class Output(Protocol):
    def line(self, text: str) -> None: ...

    def batch(self, record: BatchRecord) -> None: ...

    def retry(self, retry: Retry) -> None: ...

    def compaction_wait(
        self, tasks: tuple[ActiveTask, ...], stalled: tuple[StalledCompaction, ...] = ()
    ) -> None: ...

    def compaction_wait_ended(self, end: CompactionWaitEnd) -> None: ...

    def compaction_stalled(self, stalled: tuple[StalledCompaction, ...]) -> None: ...

    def stopped(self, report: RunReport, end: RunEnd, exit_code: int) -> None: ...

    def health(self, report: HealthReport) -> None: ...

    def verification_batch(self, batch: VerificationBatch) -> None: ...

    def verification_stopped(
        self, report: VerificationReport, end: RunEnd | None, exit_code: int
    ) -> None: ...

    def file_imported(self, imported: FileImport) -> None: ...

    def import_finished(self, summary: ImportSummary, list_name: str, exit_code: int) -> None: ...

    def warning(self, message: str) -> None: ...

    def error(self, message: str) -> None: ...


def make_output(log_format: LogFormat, out: TextIO, err: TextIO) -> Output:
    if log_format is LogFormat.JSON:
        return JsonOutput(out, err)
    return TextOutput(out, err)


class TextOutput:
    def __init__(self, out: TextIO, err: TextIO) -> None:
        self._out = out
        self._err = err

    def line(self, text: str) -> None:
        print(text, file=self._out, flush=True)

    def batch(self, record: BatchRecord) -> None:
        self.line(render.batch_line(record))

    def retry(self, retry: Retry) -> None:
        self.line(render.retry_line(retry))

    def compaction_wait(
        self, tasks: tuple[ActiveTask, ...], stalled: tuple[StalledCompaction, ...] = ()
    ) -> None:
        self.line(render.compaction_wait_line(tasks, stalled))

    def compaction_wait_ended(self, end: CompactionWaitEnd) -> None:
        self.line(render.compaction_wait_end_line(end))

    def compaction_stalled(self, stalled: tuple[StalledCompaction, ...]) -> None:
        self.line(render.compaction_stalled_line(stalled))

    def stopped(self, report: RunReport, end: RunEnd, exit_code: int) -> None:
        for text in render.run_summary(report):
            self.line(text)

    def health(self, report: HealthReport) -> None:
        for text in render.health(report):
            self.line(text)

    def verification_batch(self, batch: VerificationBatch) -> None:
        self.line(render.verification_batch_line(batch))

    def verification_stopped(
        self, report: VerificationReport, end: RunEnd | None, exit_code: int
    ) -> None:
        for text in render.verification_summary(report):
            self.line(text)

    def file_imported(self, imported: FileImport) -> None:
        self.line(render.file_import_line(imported))

    def import_finished(self, summary: ImportSummary, list_name: str, exit_code: int) -> None:
        for text in render.import_summary(summary, list_name):
            self.line(text)
        if summary.result is ImportResult.MISMATCH:
            self.error(render.import_mismatch(summary))

    def warning(self, message: str) -> None:
        print(message, file=self._err, flush=True)

    def error(self, message: str) -> None:
        print(f"error: {message}", file=self._err, flush=True)


class JsonOutput:
    def __init__(self, out: TextIO, err: TextIO) -> None:
        self._out = out
        self._err = err

    def line(self, text: str) -> None:
        self._emit(self._out, "INFO", "message", text)

    def batch(self, record: BatchRecord) -> None:
        self._emit(self._out, "INFO", "batch", render.batch_line(record), batch=encode(record))

    def retry(self, retry: Retry) -> None:
        self._emit(
            self._out,
            "WARNING",
            "retry",
            render.retry_line(retry),
            operation=retry.operation,
            attempt=retry.attempt,
            reason=retry.reason,
            wait_seconds=retry.wait_seconds,
        )

    def compaction_wait(
        self, tasks: tuple[ActiveTask, ...], stalled: tuple[StalledCompaction, ...] = ()
    ) -> None:
        self._emit(
            self._out,
            "NOTICE",
            "compaction_wait",
            render.compaction_wait_line(tasks, stalled),
            compactions=[_task(t) for t in tasks],
            stalled=[_stalled(s) for s in stalled],
        )

    def compaction_stalled(self, stalled: tuple[StalledCompaction, ...]) -> None:
        self._emit(
            self._out,
            "NOTICE",
            "compaction_stalled",
            render.compaction_stalled_line(stalled),
            compactions=[_stalled(s) for s in stalled],
        )

    def compaction_wait_ended(self, end: CompactionWaitEnd) -> None:
        self._emit(
            self._out,
            "NOTICE",
            "compaction_wait_ended",
            render.compaction_wait_end_line(end),
            outcome=end.outcome.value,
            waited_seconds=end.waited_seconds,
            readings=end.readings,
            stalled=[_stalled(s) for s in end.stalled],
        )

    def stopped(self, report: RunReport, end: RunEnd, exit_code: int) -> None:
        stop, preflight, timing = report.stop, report.preflight, report.timing
        self._emit(
            self._out,
            "ERROR" if end is RunEnd.ALARM else "NOTICE",
            "run_stopped",
            " ".join(render.run_summary(report)),
            run_id=report.run_id,
            mode=report.mode.value,
            end=end.value,
            stop_reason=stop.reason.value if stop else None,
            stop_detail=stop.detail if stop else None,
            batches=report.batches,
            purged=report.purged,
            started_at=report.started_at.isoformat() if report.started_at else None,
            finished_at=report.finished_at.isoformat() if report.finished_at else None,
            wall_seconds=timing.wall_seconds if timing else None,
            phases=encode_phases(timing.phases) if timing else None,
            documents_per_hour=timing.per_hour(report.purged) if timing else None,
            batches_per_hour=timing.per_hour(report.batches) if timing else None,
            records_error=report.records_error,
            server_purge_limits=(
                {
                    "document_ids": report.server_limits.max_document_ids,
                    "revisions": report.server_limits.max_revisions,
                }
                if report.server_limits
                else None
            ),
            preflight_stops=[
                {"reason": s.reason.value, "detail": s.detail}
                for s in (preflight.stops if preflight else ())
            ],
            abandoned_runs=list(report.abandoned),
            retries=report.retries,
            compactions=[encode_compaction(c) for c in report.compactions],
            batch_results={result.value: count for result, count in report.batch_results},
            paces=[encode_pace(p) for p in report.paces],
            pace_override=(
                {
                    "batch_size": report.pace_override.batch_size,
                    "pause_seconds": report.pace_override.pause_seconds,
                    "fetch_concurrency": report.pace_override.fetch_concurrency,
                }
                if report.pace_override
                else None
            ),
            space_start=encode_space(report.space_start),
            space_end=encode_space(report.space_end),
            space_change=[
                {
                    "subject": c.subject,
                    "file_bytes_change": c.file_change,
                    "active_bytes_change": c.active_change,
                }
                for c in space_change(report.space_start, report.space_end)
            ],
            catch_up_wait=_waits(report.catch_up_waits),
            forced_updates=_forced(report.forced_updates),
            exit_code=exit_code,
        )

    def health(self, report: HealthReport) -> None:
        self._emit(
            self._out,
            "INFO" if report.healthy else "WARNING",
            "health",
            " | ".join(render.health(report)),
            healthy=report.healthy,
            stops=[{"reason": s.reason.value, "detail": s.detail} for s in report.stops],
        )

    def verification_batch(self, batch: VerificationBatch) -> None:
        reappeared = batch.reappeared
        self._emit(
            self._out,
            "WARNING" if reappeared else "INFO",
            "verification_batch",
            render.verification_batch_line(batch),
            pass_id=batch.pass_id,
            run_id=batch.run_id,
            partition=batch.partition,
            checked=len(batch.findings),
            reappeared=[
                {
                    "candidate_id": f.candidate_id,
                    "document_id": f.document_id,
                    "revision": f.revision,
                    "deleted": f.deleted,
                }
                for f in reappeared
            ],
            check_seconds=batch.check_seconds,
            check_method=batch.check_method,
            stop_reason=batch.stop.reason.value if batch.stop else None,
        )

    def verification_stopped(
        self, report: VerificationReport, end: RunEnd | None, exit_code: int
    ) -> None:
        verification, stop = report.verification, report.stop
        self._emit(
            self._out,
            "ERROR" if end is RunEnd.ALARM else "NOTICE",
            "verification_stopped",
            " ".join(render.verification_summary(report)),
            pass_id=verification.pass_id if verification else None,
            run_id=report.run_id,
            scope=verification.scope.key if verification else None,
            complete=bool(verification and verification.complete),
            already_complete=report.already_complete,
            end=end.value if end else None,
            stop_reason=stop.reason.value if stop else None,
            stop_detail=stop.detail if stop else None,
            checked=verification.checked if verification else 0,
            reappeared=verification.reappeared if verification else 0,
            open_reappeared=verification.open_reappeared if verification else 0,
            abandoned_runs=list(report.abandoned),
            exit_code=exit_code,
        )

    def file_imported(self, imported: FileImport) -> None:
        self._emit(
            self._out,
            "INFO",
            "candidate_file",
            render.file_import_line(imported),
            location=imported.file.location,
            size=imported.file.size,
            import_id=imported.import_id,
            already_loaded=imported.earlier,
            rows=imported.rows,
            new=imported.new,
            known=imported.known,
            partitions={c.partition: c.rows for c in imported.partitions},
        )

    def import_finished(self, summary: ImportSummary, list_name: str, exit_code: int) -> None:
        mismatch = summary.result is ImportResult.MISMATCH
        self._emit(
            self._out,
            "ERROR" if mismatch else "NOTICE",
            "import_finished",
            render.import_mismatch(summary)
            if mismatch
            else " ".join(render.import_summary(summary, list_name)[:2]),
            list=list_name,
            source=summary.source,
            result=summary.result.value,
            files_listed=summary.listed,
            files_empty=summary.empty,
            files_already_loaded=len(summary.earlier),
            files_loaded=len(summary.loaded),
            rows=summary.rows,
            expected_rows=summary.expected_rows,
            loaded_rows=summary.loaded_rows,
            new=summary.loaded_new,
            known=summary.loaded_known,
            partitions={
                c.partition: {"rows": c.rows, "new": c.new, "known": c.known}
                for c in summary.partitions
            },
            exit_code=exit_code,
        )

    def warning(self, message: str) -> None:
        self._emit(self._err, "WARNING", "warning", message)

    def error(self, message: str) -> None:
        self._emit(self._err, "ERROR", "error", message)

    @staticmethod
    def _emit(stream: TextIO, severity: str, event: str, message: str, **fields: Any) -> None:
        entry = {
            "severity": severity,
            "time": datetime.now(UTC).isoformat(),
            "event": event,
            "message": message,
            **fields,
        }
        print(json.dumps(entry, default=str, separators=(",", ":")), file=stream, flush=True)


def _waits(waits: CatchUpWaits | None) -> dict[str, float] | None:
    if waits is None:
        return None
    return {
        "median_seconds": waits.median_seconds,
        "max_seconds": waits.max_seconds,
        f"batches_over_{LONG_CATCH_UP_SECONDS:g}s": waits.long_waits,
    }


def _forced(totals: ForcedUpdateTotals) -> dict[str, object]:
    return {
        "enabled": totals.enabled,
        "batches": totals.batches,
        "attempts": totals.attempts,
        "timeouts": totals.timeouts,
        "disabled": totals.disabled,
        "refused": [index.label for index in totals.refused],
    }


def _task(task: ActiveTask) -> dict[str, object]:
    return {
        "type": task.type,
        "database": task.database,
        "design_document": task.design_document,
        "phase": task.phase,
        "progress": task.progress,
        "changes_done": task.changes_done,
        "total_changes": task.total_changes,
    }


def _stalled(stalled: StalledCompaction) -> dict[str, object]:
    return {
        **_task(stalled.task),
        "updated_on": stalled.task.updated_on.isoformat() if stalled.task.updated_on else None,
        "stalled_seconds": stalled.stalled_seconds,
        "measured_by": stalled.measured_by.value,
    }
