"""What the CLI prints: lines for a terminal, or one JSON event per line for a log collector.

JSON events carry ``severity`` and ``message``, the fields Google Cloud Logging and most
collectors read, plus ``event`` and its own fields.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol, TextIO

from cht_purge.adapters.audit_codec import encode
from cht_purge.application.use_cases.check_health import HealthReport
from cht_purge.application.use_cases.run_until_stopped import RunReport
from cht_purge.domain.audit import BatchRecord
from cht_purge.domain.stop import RunEnd

from . import render


class LogFormat(StrEnum):
    TEXT = "text"
    JSON = "json"


class Output(Protocol):
    def line(self, text: str) -> None: ...

    def batch(self, record: BatchRecord) -> None: ...

    def stopped(self, report: RunReport, end: RunEnd, exit_code: int) -> None: ...

    def health(self, report: HealthReport) -> None: ...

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

    def stopped(self, report: RunReport, end: RunEnd, exit_code: int) -> None:
        for text in render.run_summary(report):
            self.line(text)

    def health(self, report: HealthReport) -> None:
        for text in render.health(report):
            self.line(text)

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

    def stopped(self, report: RunReport, end: RunEnd, exit_code: int) -> None:
        stop = report.stop
        preflight = report.preflight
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
            batches=len(report.records),
            purged=sum(len(r.purged) for r in report.records),
            preflight_stops=[
                {"reason": s.reason.value, "detail": s.detail}
                for s in (preflight.stops if preflight else ())
            ],
            abandoned_runs=list(report.abandoned),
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
