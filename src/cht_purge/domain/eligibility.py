"""Eligibility policy: which fetched documents may be purged."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol

from .documents import StoredDocument

_MISSING = object()


def _resolve(body: Mapping[str, object], path: str) -> object:
    current: object = body
    for part in path.split("."):
        if not isinstance(current, Mapping) or part not in current:
            return _MISSING
        current = current[part]
    return current


def _same(left: object, right: object) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    return left == right


class Rule(Protocol):
    @property
    def field(self) -> str: ...

    def check(self, body: Mapping[str, object]) -> str | None:
        """Return ``None`` when the body satisfies the rule, else the reason it does not."""
        ...


@dataclass(frozen=True)
class FieldEquals:
    field: str
    value: object

    def check(self, body: Mapping[str, object]) -> str | None:
        actual = _resolve(body, self.field)
        if actual is _MISSING:
            return f"field {self.field!r} is missing"
        if _same(actual, self.value):
            return None
        return f"field {self.field!r} is {actual!r}, expected {self.value!r}"


@dataclass(frozen=True)
class FieldIn:
    field: str
    values: tuple[object, ...]

    def __post_init__(self) -> None:
        if not self.values:
            raise ValueError(f"rule on {self.field!r} needs at least one value")

    def check(self, body: Mapping[str, object]) -> str | None:
        actual = _resolve(body, self.field)
        if actual is _MISSING:
            return f"field {self.field!r} is missing"
        if any(_same(actual, value) for value in self.values):
            return None
        return f"field {self.field!r} is {actual!r}, not in {list(self.values)!r}"


class DateFormat(StrEnum):
    EPOCH_MILLIS = "epoch_millis"
    EPOCH_SECONDS = "epoch_seconds"
    ISO8601 = "iso8601"


def _to_datetime(value: object, date_format: DateFormat) -> datetime | None:
    if date_format is DateFormat.ISO8601:
        if not isinstance(value, str):
            return None
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    seconds = value / 1000 if date_format is DateFormat.EPOCH_MILLIS else value
    try:
        return datetime.fromtimestamp(seconds, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


@dataclass(frozen=True)
class DateBefore:
    field: str
    boundary: datetime
    date_format: DateFormat

    def __post_init__(self) -> None:
        if self.boundary.tzinfo is None:
            raise ValueError(f"date boundary for {self.field!r} must carry a timezone")

    def check(self, body: Mapping[str, object]) -> str | None:
        actual = _resolve(body, self.field)
        if actual is _MISSING:
            return f"field {self.field!r} is missing"
        moment = _to_datetime(actual, self.date_format)
        if moment is None:
            return f"field {self.field!r} is not a valid {self.date_format} date: {actual!r}"
        if moment < self.boundary:
            return None
        return (
            f"field {self.field!r} is {moment.isoformat()}, not before {self.boundary.isoformat()}"
        )


@dataclass(frozen=True)
class Verdict:
    eligible: bool
    reason: str | None = None


@dataclass(frozen=True)
class EligibilityPolicy:
    """All rules must hold for every live leaf revision of a document."""

    rules: tuple[Rule, ...]

    def __post_init__(self) -> None:
        if not self.rules:
            raise ValueError("an eligibility policy needs at least one rule")

    def evaluate(self, document: StoredDocument) -> Verdict:
        for leaf in document.live_leaves:
            for rule in self.rules:
                reason = rule.check(leaf.body)
                if reason is not None:
                    return Verdict(False, f"rev {leaf.revision}: {reason}")
        return Verdict(True)
