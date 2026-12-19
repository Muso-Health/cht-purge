"""Composition root: the only place where adapters are chosen and wired to use cases."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass

import httpx

from cht_purge.adapters.cht import CHTApplicationHealth
from cht_purge.adapters.couchdb3 import (
    CouchDB3ClusterHealth,
    CouchDB3DocumentStore,
    CouchDB3IndexMonitor,
)
from cht_purge.adapters.csv_source import CsvCandidateSource
from cht_purge.adapters.http import JsonHttp, make_client
from cht_purge.adapters.jsonl_audit import JsonlAuditLog
from cht_purge.application.ports import Clock
from cht_purge.application.use_cases import (
    CheckHealth,
    ExecuteNextBatch,
    PlanRun,
    ReportStatus,
    RunUntilStopped,
)

from .config import Config, read_credentials


def candidate_source(config: Config) -> CsvCandidateSource:
    options = config.candidates
    audit = audit_log(config)
    return CsvCandidateSource(
        options.path,
        id_column=options.id_column,
        partition_column=options.partition_column,
        delimiter=options.delimiter,
        records=audit.records,
    )


def audit_log(config: Config) -> JsonlAuditLog:
    return JsonlAuditLog(config.audit_path)


def plan_run(config: Config, clock: Clock) -> PlanRun:
    return PlanRun(candidate_source(config), audit_log(config), clock, config.settings)


def report_status(config: Config, clock: Clock) -> ReportStatus:
    return ReportStatus(candidate_source(config), audit_log(config), clock, config.settings)


@dataclass(frozen=True)
class Remote:
    store: CouchDB3DocumentStore
    monitor: CouchDB3IndexMonitor
    cluster: CouchDB3ClusterHealth
    application: CHTApplicationHealth


@contextmanager
def remote(
    config: Config,
    environ: Mapping[str, str],
    transport: httpx.BaseTransport | None = None,
) -> Iterator[Remote]:
    username, password = read_credentials(config.instance, environ)
    client = make_client(
        config.instance.base_url,
        username,
        password,
        config.instance.request_timeout_seconds,
        transport,
    )
    with client:
        http = JsonHttp(client)
        database = config.settings.database
        yield Remote(
            store=CouchDB3DocumentStore(http, database),
            monitor=CouchDB3IndexMonitor(http, database),
            cluster=CouchDB3ClusterHealth(http),
            application=CHTApplicationHealth(
                http, config.probes.probe_paths, config.probes.probes_per_path
            ),
        )


def check_health(config: Config, ports: Remote, clock: Clock) -> CheckHealth:
    return CheckHealth(
        ports.store, ports.monitor, ports.cluster, ports.application, clock, config.settings
    )


def run_until_stopped(config: Config, ports: Remote, clock: Clock) -> RunUntilStopped:
    source = candidate_source(config)
    audit = audit_log(config)
    settings = config.settings
    return RunUntilStopped(
        PlanRun(source, audit, clock, settings),
        ExecuteNextBatch(
            source,
            ports.store,
            ports.monitor,
            ports.cluster,
            ports.application,
            audit,
            clock,
            settings,
        ),
        check_health(config, ports, clock),
        source,
        audit,
        clock,
        settings,
    )
