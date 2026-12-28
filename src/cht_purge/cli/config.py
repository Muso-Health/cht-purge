"""Loading and validation of a YAML target configuration: one target, or several sharing one
instance, candidate list and pace."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, tzinfo
from functools import partial
from pathlib import Path
from typing import Any, ClassVar
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from cht_purge.application.settings import PurgeSettings, VerificationSettings
from cht_purge.domain.batch import MAX_BATCH_SIZE, BatchSize
from cht_purge.domain.candidate_files import CandidateFields, FileFormat
from cht_purge.domain.compaction import CompactionAction, CompactionPolicy, CompactionRule
from cht_purge.domain.eligibility import (
    DateBefore,
    DateFormat,
    EligibilityPolicy,
    FieldEquals,
    FieldIn,
    Rule,
)
from cht_purge.domain.health import HealthThresholds
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.indexes import (
    MAX_FORCED_CONCURRENCY,
    MIN_POLL_SECONDS,
    CatchUpPolicy,
    ForcedUpdatePolicy,
    PollSchedule,
    WatchedIndex,
)
from cht_purge.domain.pace import MAX_FETCH_CONCURRENCY, Pace
from cht_purge.domain.retry import RetryPolicy
from cht_purge.domain.schedule import (
    DateExclusion,
    DateRangeExclusion,
    Exclusion,
    RecurringExclusion,
    Schedule,
    TimeRange,
    Weekday,
    Window,
)
from cht_purge.domain.targets import Target
from cht_purge.domain.verification import MAX_CHECK_SIZE

SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SQL_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class ConfigError(Exception):
    """The configuration cannot be used; the message lists every problem found."""


@dataclass(frozen=True)
class Credentials:
    username_env: str
    password_env: str


@dataclass(frozen=True)
class InstanceConfig:
    name: str
    environment: str
    base_url: str
    credentials: Credentials
    request_timeout_seconds: float
    allow_insecure_http: bool
    retries: RetryPolicy = field(default_factory=RetryPolicy)
    fetch_revisions: str = "auto"

    @property
    def hostname(self) -> str:
        return urlsplit(self.base_url).hostname or ""


@dataclass(frozen=True)
class PostgresqlConfig:
    dsn_env: str
    schema: str
    password_env: str | None = None
    reconnect_attempts: int = 5
    reconnect_delay_seconds: float = 2.0


@dataclass(frozen=True)
class CandidateImportConfig:
    """``file_format`` None: each file's name says its format."""

    fields: CandidateFields = field(default_factory=CandidateFields)
    file_format: FileFormat | None = None


@dataclass(frozen=True)
class PostgresqlCandidatesConfig:
    kind: ClassVar[str] = "postgresql"
    list: str
    importing: CandidateImportConfig = field(default_factory=CandidateImportConfig)


@dataclass(frozen=True)
class JsonlAuditConfig:
    kind: ClassVar[str] = "jsonl"
    directory: Path


@dataclass(frozen=True)
class PostgresqlAuditConfig:
    kind: ClassVar[str] = "postgresql"


@dataclass(frozen=True)
class CsvCandidatesConfig:
    kind: ClassVar[str] = "csv"
    path: Path
    id_column: str
    partition_column: str | None
    delimiter: str


@dataclass(frozen=True)
class ProbeConfig:
    probe_paths: tuple[str, ...]
    probes_per_path: int


PRESENCE_CHECKS = ("auto", "bulk", "per_document")
FETCH_METHODS = ("auto", "bulk", "per_document")


@dataclass(frozen=True)
class VerificationConfig:
    settings: VerificationSettings = field(default_factory=VerificationSettings)
    presence_check: str = "auto"


@dataclass(frozen=True)
class Config:
    name: str
    instance: InstanceConfig
    settings: PurgeSettings
    candidates: CsvCandidatesConfig | PostgresqlCandidatesConfig
    probes: ProbeConfig
    audit: JsonlAuditConfig | PostgresqlAuditConfig
    postgresql: PostgresqlConfig | None = None
    verification: VerificationConfig = field(default_factory=VerificationConfig)

    @property
    def audit_path(self) -> Path | None:
        if not isinstance(self.audit, JsonlAuditConfig):
            return None
        return self.audit.directory / f"{self.instance.name}--{self.name}.jsonl"


@dataclass(frozen=True)
class ConfigFile:
    """Every target of one configuration file, in file order."""

    name: str
    configs: tuple[Config, ...]

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(config.settings.target.name for config in self.configs)

    def select(self, target: str | None = None) -> Config:
        if target is None:
            if len(self.configs) == 1:
                return self.configs[0]
            raise ConfigError(
                f"this configuration holds several targets ({', '.join(self.names)}): "
                "choose one with --target"
            )
        for config in self.configs:
            if config.settings.target.name == target:
                return config
        raise ConfigError(
            f"no target {target!r} in this configuration (targets: {', '.join(self.names)})"
        )


def read_credentials(instance: InstanceConfig, environ: Mapping[str, str]) -> tuple[str, str]:
    values = []
    for variable in (instance.credentials.username_env, instance.credentials.password_env):
        value = environ.get(variable)
        if not value:
            raise ConfigError(f"environment variable {variable} is not set")
        values.append(value)
    return values[0], values[1]


def read_database_password(config: Config, environ: Mapping[str, str]) -> str | None:
    if config.postgresql is None or config.postgresql.password_env is None:
        return None
    variable = config.postgresql.password_env
    value = environ.get(variable)
    if not value:
        raise ConfigError(f"environment variable {variable} is not set")
    return value


def read_dsn(config: Config, environ: Mapping[str, str]) -> str:
    if config.postgresql is None:
        raise ConfigError("no postgresql section in the configuration")
    variable = config.postgresql.dsn_env
    value = environ.get(variable)
    if not value:
        raise ConfigError(f"environment variable {variable} is not set")
    return value


def load_config(path: Path, target: str | None = None) -> Config:
    return load_config_file(path).select(target)


def load_config_file(path: Path) -> ConfigFile:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as error:
        raise ConfigError(f"cannot read configuration {path}: {error}") from error
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise ConfigError(f"{path}: invalid YAML: {error}") from error
    return parse_config_file(data, path.parent)


_MISSING: Any = object()


class _Section:
    """A mapping being read, with every problem collected under its dotted path."""

    def __init__(self, data: object, path: str, errors: list[str]) -> None:
        self.path = path
        self.errors = errors
        if not isinstance(data, dict):
            errors.append(f"{path or 'configuration'}: must be a mapping")
            data = {}
        self._data: dict[str, Any] = data
        self._used: set[str] = set()

    def where(self, key: str) -> str:
        return f"{self.path}.{key}" if self.path else key

    def error(self, key: str, message: str) -> None:
        self.errors.append(f"{self.where(key)}: {message}")

    def raw(self, key: str, default: Any = _MISSING) -> Any:
        self._used.add(key)
        if key in self._data and self._data[key] is not None:
            return self._data[key]
        if default is _MISSING:
            self.error(key, "required")
        return default

    def section(self, key: str, *, required: bool = True) -> _Section:
        value = self.raw(key, _MISSING if required else {})
        return _Section(value if value is not _MISSING else {}, self.where(key), self.errors)

    def typed[T](
        self, key: str, kind: type[T], default: Any, check: Callable[[T], str | None] | None = None
    ) -> T:
        value = self.raw(key, default)
        if value is _MISSING:
            return default  # type: ignore[no-any-return]
        if kind is float and isinstance(value, int) and not isinstance(value, bool):
            value = float(value)
        if not isinstance(value, kind) or (kind is not bool and isinstance(value, bool)):
            self.error(key, f"must be {kind.__name__}")
            return default  # type: ignore[no-any-return]
        problem = check(value) if check else None
        if problem:
            self.error(key, problem)
        return value

    def text(
        self, key: str, default: Any = _MISSING, pattern: re.Pattern[str] | None = None
    ) -> str:
        def check(value: str) -> str | None:
            if not value:
                return "must not be empty"
            if pattern and not pattern.match(value):
                return f"must match {pattern.pattern}"
            return None

        result = self.typed(key, str, default, check)
        return result if isinstance(result, str) else ""

    def number(self, key: str, default: Any = _MISSING, *, positive: bool = False) -> float:
        def check(value: float) -> str | None:
            if positive and value <= 0:
                return "must be greater than 0"
            if value < 0:
                return "must not be negative"
            return None

        result = self.typed(key, float, default, check)
        return result if isinstance(result, float) else 1.0

    def integer(
        self, key: str, default: Any = _MISSING, *, low: int = 0, high: int | None = None
    ) -> int:
        def check(value: int) -> str | None:
            if high is not None and not low <= value <= high:
                return f"must be between {low} and {high}"
            if value < low:
                return f"must be at least {low}"
            return None

        result = self.typed(key, int, default, check)
        return result if isinstance(result, int) else low

    def optional_integer(self, key: str, *, low: int = 0) -> int | None:
        if self.raw(key, None) is None:
            return None
        return self.integer(key, low=low)

    def flag(self, key: str, default: bool) -> bool:
        return bool(self.typed(key, bool, default))

    def strings(self, key: str, default: Any = _MISSING) -> tuple[str, ...]:
        value = self.raw(key, default)
        if value is _MISSING:
            return ()
        if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
            self.error(key, "must be a list of non-empty strings")
            return ()
        return tuple(value)

    def items(self, key: str) -> list[_Section]:
        value = self.raw(key, [])
        if not isinstance(value, list):
            self.error(key, "must be a list")
            return []
        return [_Section(v, f"{self.where(key)}[{i}]", self.errors) for i, v in enumerate(value)]

    def finish(self) -> None:
        for key in sorted(set(self._data) - self._used):
            self.error(key, "unknown key")


def _optional_text(section: _Section, key: str) -> str | None:
    value = section.raw(key, None)
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        section.error(key, "must be a non-empty string")
        return None
    return value


def _guard[T](errors: list[str], where: str, build: Callable[[], T]) -> T | None:
    try:
        return build()
    except ValueError as error:
        errors.append(f"{where}: {error}")
        return None


def _instance(root: _Section) -> InstanceConfig:
    section = root.section("instance")
    name = section.text("name", pattern=SAFE_NAME)
    environment = section.text("environment")
    base_url = section.text("base_url").rstrip("/")
    allow_insecure = section.flag("allow_insecure_http", False)
    timeout = section.number("request_timeout_seconds", 30.0, positive=True)
    credentials = section.section("credentials")
    username_env = credentials.text("username_env", pattern=ENV_NAME)
    password_env = credentials.text("password_env", pattern=ENV_NAME)
    credentials.finish()
    retries = _retries(section)
    fetch_revisions = section.text("fetch_revisions", "auto")
    if fetch_revisions not in FETCH_METHODS:
        section.error("fetch_revisions", f"must be one of {', '.join(FETCH_METHODS)}")
    section.finish()
    if base_url:
        parts = urlsplit(base_url)
        if parts.scheme not in ("https", "http") or not parts.hostname:
            section.error("base_url", "must be an http(s) URL with a host name")
        elif parts.scheme == "http" and not allow_insecure:
            section.error("base_url", "plain http requires allow_insecure_http: true")
        if "@" in parts.netloc:
            section.error("base_url", "must not embed credentials; use the credentials section")
    return InstanceConfig(
        name,
        environment,
        base_url,
        Credentials(username_env, password_env),
        timeout,
        allow_insecure,
        retries,
        fetch_revisions,
    )


def _retries(instance: _Section) -> RetryPolicy:
    section = instance.section("retries", required=False)
    default = RetryPolicy()
    attempts = section.integer("max_attempts", default.max_attempts, low=1, high=20)
    max_wait = section.number("max_wait_seconds", default.max_wait_seconds)
    first_delay = section.number("first_delay_seconds", default.first_delay_seconds)
    section.finish()
    policy = _guard(
        section.errors, section.path, partial(RetryPolicy, attempts, max_wait, first_delay)
    )
    return policy or default


def _boundary(section: _Section) -> datetime | None:
    value = section.raw("before")
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, date):
        moment = datetime(value.year, value.month, value.day)
        moment = moment.replace(tzinfo=UTC)
    elif isinstance(value, str):
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            section.error("before", "must be an ISO 8601 date or date-time")
            return None
        if len(value) == 10:
            moment = moment.replace(tzinfo=UTC)
    else:
        section.error("before", "must be an ISO 8601 date or date-time")
        return None
    if moment.tzinfo is None:
        section.error("before", "a date-time must carry a timezone, e.g. 2021-01-01T00:00:00Z")
        return None
    return moment


def _rule(section: _Section) -> Rule | None:
    field_name = section.text("field")
    conditions = [key for key in ("equals", "in", "before") if section.raw(key, None) is not None]
    rule: Rule | None = None
    if len(conditions) != 1:
        section.errors.append(f"{section.path}: needs exactly one of equals, in, before")
    elif conditions == ["equals"]:
        rule = FieldEquals(field_name, section.raw("equals"))
    elif conditions == ["in"]:
        values = section.raw("in")
        if not isinstance(values, list) or not values:
            section.error("in", "must be a non-empty list")
        else:
            rule = FieldIn(field_name, tuple(values))
    else:
        boundary = _boundary(section)
        date_format = section.text("format")
        known = [f.value for f in DateFormat]
        if date_format and date_format not in known:
            section.error("format", f"must be one of {known}")
        elif boundary is not None and date_format:
            rule = DateBefore(field_name, boundary, DateFormat(date_format))
    section.raw("format", None)
    section.finish()
    return rule


def _policy(owner: _Section) -> EligibilityPolicy | None:
    section = owner.section("eligibility")
    rules = [_rule(item) for item in section.items("rules")]
    section.finish()
    built = tuple(rule for rule in rules if rule is not None)
    if len(built) != len(rules):
        return None
    return _guard(owner.errors, section.where("rules"), lambda: EligibilityPolicy(built))


def _indexes(section: _Section) -> tuple[WatchedIndex, ...]:
    watched: list[WatchedIndex] = []
    for name in section.strings("views", []):
        try:
            watched.append(WatchedIndex.view(name))
        except ValueError as error:
            section.error("views", str(error))
    for item in section.items("nouveau"):
        design_doc, name = item.text("design_doc"), item.text("index")
        item.finish()
        if design_doc and name:
            try:
                watched.append(WatchedIndex.nouveau(design_doc, name))
            except ValueError as error:
                section.errors.append(f"{item.path}: {error}")
    if not watched:
        section.errors.append(
            f"{section.path}: watch at least one view design document or Nouveau index"
        )
    return tuple(watched)


def _target(section: _Section, default_name: str = _MISSING) -> Target | None:
    name = section.text("name", default_name, pattern=SAFE_NAME)
    database = section.text("database")
    template = section.text("document_id_template", "{candidate_id}")
    requires = _optional_text(section, "requires")
    return _guard(
        section.errors,
        section.path,
        lambda: Target(name, database, DocumentIdTemplate(template), requires),
    )


def _pace(section: _Section, where: str, base: Pace | None = None) -> Pace | None:
    size = section.integer(
        "size", base.batch_size.value if base else _MISSING, low=1, high=MAX_BATCH_SIZE
    )
    pause = section.number("pause_seconds", base.pause_seconds if base else 30.0)
    concurrency = section.integer(
        "fetch_concurrency",
        base.fetch_concurrency if base else 1,
        low=1,
        high=MAX_FETCH_CONCURRENCY,
    )
    section.finish()
    return _guard(section.errors, where, lambda: Pace(BatchSize(size), pause, concurrency))


_DAYS = {
    **{day.name.lower(): day for day in Weekday},
    **{day.name.lower()[:3]: day for day in Weekday},
}


def _days(section: _Section) -> frozenset[Weekday]:
    days: set[Weekday] = set()
    for name in section.strings("days"):
        day = _DAYS.get(name.strip().lower())
        if day is None:
            section.error("days", f"{name!r} is not a day (mon, tue, ... or monday, tuesday, ...)")
        else:
            days.add(day)
    return frozenset(days)


def _hours(section: _Section) -> TimeRange | None:
    text = section.text("hours")
    return _guard(section.errors, section.where("hours"), lambda: TimeRange.parse(text))


def _day(section: _Section, key: str) -> date | None:
    value = section.raw(key)
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    if value is not _MISSING:
        section.error(key, "must be a date (YYYY-MM-DD)")
    return None


def _window(item: _Section, base: Pace) -> Window | None:
    name = item.text("name", pattern=SAFE_NAME)
    days = _days(item)
    hours = _hours(item)
    pace = _pace(item.section("batch", required=False), item.where("batch"), base)
    item.finish()
    if hours is None or pace is None:
        return None
    return _guard(item.errors, item.path, lambda: Window(name, days, hours, pace))


def _exclusion(item: _Section) -> Exclusion | None:
    exclusion: Exclusion | None = None
    if item.raw("date", None) is not None:
        day = _day(item, "date")
        exclusion = DateExclusion(day) if day else None
    elif item.raw("from", None) is not None:
        first, last = _day(item, "from"), _day(item, "to")
        if first and last:
            exclusion = _guard(item.errors, item.path, lambda: DateRangeExclusion(first, last))
    elif item.raw("days", None) is not None:
        days, hours = _days(item), _hours(item)
        if hours is not None:
            exclusion = _guard(item.errors, item.path, lambda: RecurringExclusion(days, hours))
    else:
        item.errors.append(f"{item.path}: needs 'date', 'from' and 'to', or 'days' and 'hours'")
    item.finish()
    return exclusion


@dataclass(frozen=True)
class _ScheduleOptions:
    schedule: Schedule | None
    max_run_seconds: float | None


def _schedule(root: _Section, base: Pace | None) -> _ScheduleOptions:
    if root.raw("schedule", None) is None:
        return _ScheduleOptions(None, None)
    section = root.section("schedule")
    zone_name = section.text("time_zone")
    zone: tzinfo | None = None
    try:
        zone = ZoneInfo(zone_name) if zone_name else None
    except (ZoneInfoNotFoundError, ValueError):
        section.error("time_zone", f"unknown time zone {zone_name!r}")
    minutes = section.raw("max_run_minutes", None)
    max_run = section.number("max_run_minutes", positive=True) if minutes is not None else None
    items = section.items("windows")
    if not items:
        section.error("windows", "at least one window is required")
    windows = [_window(item, base) for item in items] if base else []
    exclusions = [_exclusion(item) for item in section.items("exclusions")]
    section.finish()
    if zone is None or None in windows or None in exclusions:
        return _ScheduleOptions(None, None)
    return _ScheduleOptions(
        Schedule(
            zone,
            tuple(w for w in windows if w is not None),
            tuple(e for e in exclusions if e is not None),
        ),
        max_run * 60 if max_run is not None else None,
    )


def _postgresql(root: _Section) -> PostgresqlConfig | None:
    if root.raw("postgresql", None) is None:
        return None
    section = root.section("postgresql")
    password_env = _optional_text(section, "password_env")
    if password_env is not None and not ENV_NAME.match(password_env):
        section.error("password_env", f"must match {ENV_NAME.pattern}")
    config = PostgresqlConfig(
        dsn_env=section.text("dsn_env", pattern=ENV_NAME),
        schema=section.text("schema", "cht_purge", pattern=SQL_NAME),
        password_env=password_env,
        reconnect_attempts=section.integer("reconnect_attempts", 5, low=0, high=20),
        reconnect_delay_seconds=section.number("reconnect_delay_seconds", 2.0),
    )
    section.finish()
    return config


def _candidates(root: _Section, base_dir: Path) -> CsvCandidatesConfig | PostgresqlCandidatesConfig:
    section = root.section("candidates")
    kind = section.text("type", "csv")
    if kind == "postgresql":
        list_name = section.text("list", pattern=SAFE_NAME)
        importing = _importing(section.section("import", required=False))
        section.finish()
        return PostgresqlCandidatesConfig(list_name, importing)
    if kind != "csv":
        section.error("type", "must be csv or postgresql")
    path = section.text("path")
    config = CsvCandidatesConfig(
        path=base_dir / path if path else base_dir,
        id_column=section.text("id_column"),
        partition_column=_optional_text(section, "partition_column"),
        delimiter=section.text("delimiter", ","),
    )
    section.finish()
    return config


def _importing(section: _Section) -> CandidateImportConfig:
    file_format = section.text("format", "auto")
    formats = ["auto", *(f.value for f in FileFormat)]
    if file_format not in formats:
        section.error("format", f"must be one of {', '.join(formats)}")
    fields = section.section("fields", required=False)
    defaults = CandidateFields()
    names = {key: fields.text(key, getattr(defaults, key)) for key in ("id", "form", "partition")}
    fields.finish()
    section.finish()
    built = _guard(section.errors, fields.path, lambda: CandidateFields(**names))
    return CandidateImportConfig(
        built or defaults, None if file_format not in formats[1:] else FileFormat(file_format)
    )


def _audit(
    root: _Section, base_dir: Path, candidates: str
) -> JsonlAuditConfig | PostgresqlAuditConfig:
    section = root.section("audit", required=candidates == "csv")
    kind = section.text("type", "jsonl" if candidates == "csv" else "postgresql")
    expected = "jsonl" if candidates == "csv" else "postgresql"
    if kind != expected:
        section.error("type", f"must be {expected} with {candidates} candidates")
    if expected == "postgresql":
        if section.raw("directory", None) is not None:
            section.error("directory", "only used by the jsonl audit log")
        section.finish()
        return PostgresqlAuditConfig()
    directory = section.text("directory")
    section.finish()
    return JsonlAuditConfig(base_dir / directory)


@dataclass(frozen=True)
class _IndexOptions:
    indexes: tuple[WatchedIndex, ...]
    polling: PollSchedule | None
    catch_up_timeout_seconds: float
    tolerance: int
    compare_purge_seq: bool
    forced_update: ForcedUpdatePolicy


def _forced_update(owner: _Section) -> ForcedUpdatePolicy:
    section = owner.section("forced_update", required=False)
    default = ForcedUpdatePolicy()
    build = partial(
        ForcedUpdatePolicy,
        enabled=section.flag("enabled", default.enabled),
        after_seconds=section.number("after_seconds", default.after_seconds),
        concurrency=section.integer(
            "concurrency", default.concurrency, low=1, high=MAX_FORCED_CONCURRENCY
        ),
        timeout_seconds=section.number("timeout_seconds", default.timeout_seconds, positive=True),
        max_attempts=section.integer("max_attempts", default.max_attempts, low=1),
        max_pending_changes=section.integer(
            "max_pending_changes", default.max_pending_changes, low=1
        ),
    )
    section.finish()
    try:
        return build()
    except ValueError:
        return default  # every bad value is already reported under its own key


def _index_options(owner: _Section) -> _IndexOptions:
    section = owner.section("indexes")
    default = PollSchedule()
    longest = section.number("poll_interval_seconds", default.max_seconds, positive=True)
    first = section.number(
        "first_poll_interval_seconds", min(default.first_seconds, longest), positive=True
    )
    backoff = section.number("poll_backoff", default.factor, positive=True)
    polling: PollSchedule | None = None
    if first < MIN_POLL_SECONDS:
        section.error("first_poll_interval_seconds", f"must be at least {MIN_POLL_SECONDS}")
    elif first > longest:
        section.error("first_poll_interval_seconds", "must not exceed poll_interval_seconds")
    elif backoff < 1:
        section.error("poll_backoff", "must be at least 1")
    else:
        polling = PollSchedule(first, longest, backoff)
    options = _IndexOptions(
        indexes=_indexes(section),
        polling=polling,
        catch_up_timeout_seconds=section.number("catch_up_timeout_seconds", 900.0, positive=True),
        tolerance=section.integer("caught_up_tolerance", 0),
        compare_purge_seq=section.flag("compare_purge_seq", True),
        forced_update=_forced_update(section),
    )
    section.finish()
    return options


def _thresholds(root: _Section) -> HealthThresholds | None:
    section = root.section("thresholds", required=False)
    values = (
        section.number("max_response_time_ms", 3000.0, positive=True),
        section.number("max_error_rate", 0.0),
        section.optional_integer("max_sentinel_backlog"),
        section.optional_integer("expected_nodes", low=1),
        section.integer("rebuild_pending_changes", 20_000, low=1),
    )
    section.finish()
    return _guard(root.errors, "thresholds", partial(HealthThresholds, *values))


def _probes(root: _Section) -> ProbeConfig:
    section = root.section("health", required=False)
    probe_paths = section.strings("probe_paths", ["/api/info"])
    probes_per_path = section.integer("probes_per_path", 3, low=1, high=20)
    for path in probe_paths:
        if not path.startswith("/"):
            section.error("probe_paths", f"{path!r} must start with '/'")
    section.finish()
    return ProbeConfig(probe_paths, probes_per_path)


def _compaction_rule(owner: _Section, key: str) -> CompactionRule:
    section = owner.section(key, required=False)
    default = CompactionRule()
    action = section.text("action", default.action.value)
    if action not in CompactionAction:
        section.error("action", f"must be one of {', '.join(CompactionAction)}")
        action = default.action.value
    max_wait = section.number("max_wait_seconds", default.max_wait_seconds, positive=True)
    section.finish()
    return CompactionRule(CompactionAction(action), max(max_wait, 1.0))


def _compaction(root: _Section) -> CompactionPolicy:
    section = root.section("compaction", required=False)
    poll = section.number("poll_interval_seconds", CompactionPolicy().poll_seconds, positive=True)
    clear = section.integer("clear_readings", CompactionPolicy().clear_readings, low=1)
    stalled = section.number(
        "stalled_after_seconds", CompactionPolicy().stalled_after_seconds, positive=True
    )
    policy = CompactionPolicy(
        index=_compaction_rule(section, "index"),
        database=_compaction_rule(section, "database"),
        poll_seconds=max(poll, 1.0),
        clear_readings=max(clear, 1),
        stalled_after_seconds=max(stalled, 1.0),
    )
    section.finish()
    return policy


def _verification(root: _Section) -> VerificationConfig:
    section = root.section("verification", required=False)
    check_size = section.integer("check_size", 500, low=1, high=MAX_CHECK_SIZE)
    pause = section.number("pause_seconds", 2.0)
    presence_check = section.text("presence_check", "auto")
    if presence_check not in PRESENCE_CHECKS:
        section.error("presence_check", f"must be one of {', '.join(PRESENCE_CHECKS)}")
    section.finish()
    settings = _guard(root.errors, "verification", partial(VerificationSettings, check_size, pause))
    return VerificationConfig(settings or VerificationSettings(), presence_check)


def _fail(errors: list[str]) -> ConfigError:
    return ConfigError("invalid configuration:\n  " + "\n  ".join(errors))


@dataclass(frozen=True)
class _TargetParts:
    """What differs from one target to the next: where, what is eligible, which indexes."""

    path: str
    target: Target | None
    policy: EligibilityPolicy | None
    indexes: _IndexOptions


_TARGET_KEYS = ("target", "eligibility", "indexes")


def _single_target(root: _Section) -> list[_TargetParts]:
    section = root.section("target")
    target = _target(section, "document")
    section.finish()
    return [_TargetParts("target", target, _policy(root), _index_options(root))]


def _several_targets(root: _Section) -> list[_TargetParts]:
    for key in _TARGET_KEYS:
        if root.raw(key, None) is not None:
            root.error(key, "not allowed with targets; give each target its own")
    items = root.items("targets")
    if not items:
        root.error("targets", "at least one target is required")
    parts: list[_TargetParts] = []
    for item in items:
        target = _target(item)
        parts.append(_TargetParts(item.path, target, _policy(item), _index_options(item)))
        item.finish()
    _check_target_names(parts, root.errors)
    return parts


def _check_target_names(parts: list[_TargetParts], errors: list[str]) -> None:
    every = {p.target.name for p in parts if p.target is not None}
    seen: dict[str, str] = {}
    for part in parts:
        if part.target is None:
            continue
        name, requires = part.target.name, part.target.requires
        if name in seen:
            errors.append(f"{part.path}.name: name {name!r} is used by {seen[name]}")
        if requires is not None and requires != name:
            if requires not in every:
                errors.append(f"{part.path}.requires: no target {requires!r} in this file")
            elif requires not in seen:
                errors.append(f"{part.path}.requires: {requires!r} must come before {name!r}")
        seen.setdefault(name, part.path)


def parse_config(data: object, base_dir: Path) -> Config:
    return parse_config_file(data, base_dir).select()


def parse_config_file(data: object, base_dir: Path) -> ConfigFile:
    errors: list[str] = []
    root = _Section(data, "", errors)
    name = root.text("name", pattern=SAFE_NAME)
    instance = _instance(root)
    several = root.raw("targets", None) is not None
    parts = _several_targets(root) if several else _single_target(root)
    candidates = _candidates(root, base_dir)
    pace = _pace(root.section("batch"), "batch")
    schedule = _schedule(root, pace)
    if candidates.kind == "csv":
        errors.extend(
            f"{part.path}.requires: needs a candidate source that keeps outcomes (postgresql)"
            for part in parts
            if part.target is not None and part.target.requires is not None
        )
    thresholds = _thresholds(root)
    compaction = _compaction(root)
    probes = _probes(root)
    verification = _verification(root)
    audit = _audit(root, base_dir, candidates.kind)
    postgresql = _postgresql(root)
    if postgresql is None and candidates.kind == "postgresql":
        errors.append("postgresql: required with postgresql candidates")
    root.finish()
    settings = [_settings(part, pace, thresholds, schedule, compaction, errors) for part in parts]
    if errors or pace is None or thresholds is None:
        raise _fail(errors)
    configs: list[Config] = []
    for built in settings:
        if built is None:
            raise _fail(errors)
        configs.append(
            Config(
                name=f"{name}.{built.target.name}" if several else name,
                instance=instance,
                settings=built,
                candidates=candidates,
                probes=probes,
                audit=audit,
                postgresql=postgresql,
                verification=verification,
            )
        )
    return ConfigFile(name, tuple(configs))


def _settings(
    part: _TargetParts,
    pace: Pace | None,
    thresholds: HealthThresholds | None,
    schedule: _ScheduleOptions,
    compaction: CompactionPolicy,
    errors: list[str],
) -> PurgeSettings | None:
    options = part.indexes
    index_path = "indexes" if part.path == "target" else f"{part.path}.indexes"
    catch_up = _guard(
        errors,
        index_path,
        partial(
            CatchUpPolicy,
            options.tolerance,
            options.compare_purge_seq,
            thresholds.rebuild_pending_changes if thresholds else 1,
        ),
    )
    target, policy = part.target, part.policy
    if target is None or policy is None or pace is None or thresholds is None:
        return None
    if catch_up is None or options.polling is None:
        return None
    return _guard(
        errors,
        "configuration" if part.path == "target" else part.path,
        partial(
            PurgeSettings,
            target=target,
            policy=policy,
            pace=pace,
            indexes=options.indexes,
            catch_up=catch_up,
            polling=options.polling,
            catch_up_timeout_seconds=options.catch_up_timeout_seconds,
            health=thresholds,
            schedule=schedule.schedule,
            max_run_seconds=schedule.max_run_seconds,
            compaction=compaction,
            forced_update=options.forced_update,
        ),
    )
