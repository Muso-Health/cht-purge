"""Composition root: the only place where adapters are chosen and wired to use cases."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from types import ModuleType
from typing import TYPE_CHECKING

import httpx

from cht_purge.adapters.cht import CHTApplicationHealth
from cht_purge.adapters.couchdb3 import (
    CouchDB3ClusterHealth,
    CouchDB3DocumentStore,
    CouchDB3IndexMonitor,
    CouchDB3IndexUpdater,
    FetchMethod,
    PresenceCheckMode,
)
from cht_purge.adapters.csv_source import CsvCandidateSource
from cht_purge.adapters.http import JsonHttp, make_client
from cht_purge.adapters.jsonl_audit import JsonlAuditLog
from cht_purge.adapters.local_files import LocalCandidateFiles
from cht_purge.adapters.retries import RetryRecorder
from cht_purge.application.ports import (
    AuditLog,
    CandidateFiles,
    CandidateSource,
    Clock,
    VerificationLog,
    VerificationSource,
)
from cht_purge.application.use_cases import (
    CheckHealth,
    ExecuteNextBatch,
    ImportCandidates,
    PlanRun,
    ReportStatus,
    RunUntilStopped,
    VerifyPurged,
)
from cht_purge.domain.retry import Retry

from .config import (
    Config,
    ConfigError,
    CsvCandidatesConfig,
    PostgresqlCandidatesConfig,
    read_credentials,
    read_database_password,
    read_dsn,
)

if TYPE_CHECKING:
    from cht_purge.adapters.postgresql import Database


def postgresql_adapters() -> ModuleType:
    """Imported on demand so that users without PostgreSQL need not install its driver."""
    try:
        from cht_purge.adapters import postgresql  # noqa: PLC0415
    except ImportError as error:
        raise ConfigError(
            "PostgreSQL support is not installed: pip install 'cht-purge[postgresql]'"
        ) from error
    return postgresql


def candidate_files(location: str) -> CandidateFiles:
    if not location.startswith("gs://"):
        return LocalCandidateFiles()
    try:
        from cht_purge.adapters.cloud_storage import CloudStorageCandidateFiles  # noqa: PLC0415
    except ImportError as error:
        raise ConfigError(
            "Cloud Storage support is not installed: pip install 'cht-purge[gcs]'"
        ) from error
    return CloudStorageCandidateFiles()


def import_candidates(database: Database, location: str, clock: Clock) -> ImportCandidates:
    loader = postgresql_adapters().PostgresCandidateLoader(database, clock)
    return ImportCandidates(candidate_files(location), loader)


@contextmanager
def postgresql_database(
    config: Config, environ: Mapping[str, str], *, check: bool = True
) -> Iterator[Database]:
    options = config.postgresql
    if options is None:
        raise ConfigError("this command needs a postgresql section in the configuration")
    adapters = postgresql_adapters()
    with adapters.Database(
        read_dsn(config, environ),
        options.schema,
        attempts=options.reconnect_attempts,
        delay_seconds=options.reconnect_delay_seconds,
        password=read_database_password(config, environ),
    ) as database:
        if check:
            database.run(lambda connection: adapters.check_schema(connection, options.schema))
        yield database


@dataclass(frozen=True)
class Bookkeeping:
    """Where candidates come from and where runs are recorded."""

    source: CandidateSource
    audit: AuditLog
    description: str
    verification: VerificationLog | None = None
    purged: VerificationSource | None = None


def _csv(config: Config, options: CsvCandidatesConfig) -> Bookkeeping:
    path = config.audit_path
    if path is None:
        raise ConfigError("csv candidates need a jsonl audit log")
    audit = JsonlAuditLog(path)
    source = CsvCandidateSource(
        options.path,
        id_column=options.id_column,
        partition_column=options.partition_column,
        delimiter=options.delimiter,
        records=audit.records,
    )
    return Bookkeeping(source, audit, f"csv {options.path} ({source.fingerprint()}), audit {path}")


@contextmanager
def bookkeeping(
    config: Config, environ: Mapping[str, str], *, register: bool = False
) -> Iterator[Bookkeeping]:
    """``register`` records the target in a database-backed list before its first run."""
    options = config.candidates
    if isinstance(options, CsvCandidatesConfig):
        yield _csv(config, options)
        return
    assert isinstance(options, PostgresqlCandidatesConfig)
    adapters = postgresql_adapters()
    target = config.settings.target
    with postgresql_database(config, environ) as database:
        source = adapters.PostgresCandidateSource(database, options.list)
        if register:
            source.register(target)
        audit = adapters.PostgresAuditLog(database, options.list, target.name)
        schema = config.postgresql.schema if config.postgresql else ""
        yield Bookkeeping(
            source,
            audit,
            f"postgresql schema {schema}, list {options.list}",
            adapters.PostgresVerificationLog(database, options.list, target.name),
            source,
        )


def plan_run(config: Config, books: Bookkeeping, clock: Clock) -> PlanRun:
    return PlanRun(books.source, books.audit, clock, config.settings)


def report_status(config: Config, books: Bookkeeping, clock: Clock) -> ReportStatus:
    return ReportStatus(books.source, books.audit, clock, config.settings, books.verification)


@dataclass(frozen=True)
class Remote:
    store: CouchDB3DocumentStore
    monitor: CouchDB3IndexMonitor
    updater: CouchDB3IndexUpdater
    cluster: CouchDB3ClusterHealth
    application: CHTApplicationHealth
    retries: RetryRecorder


@contextmanager
def remote(
    config: Config,
    environ: Mapping[str, str],
    transport: httpx.BaseTransport | None = None,
    on_retry: Callable[[Retry], None] | None = None,
) -> Iterator[Remote]:
    username, password = read_credentials(config.instance, environ)
    client = make_client(
        config.instance.base_url,
        username,
        password,
        config.instance.request_timeout_seconds,
        transport,
    )
    retries = RetryRecorder(on_retry)
    with client:
        http = JsonHttp(client, retry=config.instance.retries, retries=retries)
        database = config.settings.database
        yield Remote(
            store=CouchDB3DocumentStore(
                http,
                database,
                PresenceCheckMode(config.verification.presence_check),
                FetchMethod(config.instance.fetch_revisions),
            ),
            monitor=CouchDB3IndexMonitor(http, database),
            updater=CouchDB3IndexUpdater(http, database),
            cluster=CouchDB3ClusterHealth(http),
            application=CHTApplicationHealth(
                http, config.probes.probe_paths, config.probes.probes_per_path
            ),
            retries=retries,
        )


def check_health(config: Config, ports: Remote, clock: Clock) -> CheckHealth:
    return CheckHealth(
        ports.store, ports.monitor, ports.cluster, ports.application, clock, config.settings
    )


def run_until_stopped(
    config: Config, books: Bookkeeping, ports: Remote, clock: Clock
) -> RunUntilStopped:
    settings = config.settings
    return RunUntilStopped(
        PlanRun(books.source, books.audit, clock, settings),
        ExecuteNextBatch(
            books.source,
            ports.store,
            ports.monitor,
            ports.cluster,
            ports.application,
            books.audit,
            clock,
            settings,
            retries=ports.retries,
            updater=ports.updater,
        ),
        check_health(config, ports, clock),
        books.source,
        books.audit,
        clock,
        settings,
        cluster=ports.cluster,
        store=ports.store,
        monitor=ports.monitor,
        retries=ports.retries,
    )


def verify_purged(config: Config, books: Bookkeeping, ports: Remote, clock: Clock) -> VerifyPurged:
    if books.verification is None or books.purged is None:
        raise ConfigError("verify needs candidates of type postgresql")
    return VerifyPurged(
        books.purged,
        ports.store,
        books.verification,
        books.audit,
        check_health(config, ports, clock),
        ports.cluster,
        ports.application,
        clock,
        config.settings,
        config.verification.settings,
        plan=plan_run(config, books, clock),
        execute_batch=ExecuteNextBatch(
            books.source,
            ports.store,
            ports.monitor,
            ports.cluster,
            ports.application,
            books.audit,
            clock,
            config.settings,
            retries=ports.retries,
            updater=ports.updater,
        ),
        retries=ports.retries,
    )
