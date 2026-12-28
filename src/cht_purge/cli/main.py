"""Command-line entry point."""

from __future__ import annotations

import argparse
import dataclasses
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, TextIO

import httpx

from cht_purge import __version__
from cht_purge.adapters.csv_source import CandidateFileError
from cht_purge.adapters.jsonl_audit import AuditLogError
from cht_purge.adapters.record_keeping import RecordKeepingError
from cht_purge.adapters.system_clock import SystemClock
from cht_purge.application.ports import (
    AuditLogBusyError,
    CandidateFilesError,
    CandidateImportBusyError,
    CandidateImportRefusedError,
    Clock,
)
from cht_purge.application.use_cases.import_candidates import ImportRequest
from cht_purge.domain.candidate_files import ImportResult, MalformedCandidateError
from cht_purge.domain.candidates import PartitionLimit
from cht_purge.domain.pace import PaceOverride
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WhenClosed
from cht_purge.domain.stop import RunEnd, run_end
from cht_purge.domain.verification import SampleSpec, VerificationScope

from . import composition, render
from .config import (
    Config,
    ConfigError,
    ConfigFile,
    PostgresqlCandidatesConfig,
    load_config_file,
    read_credentials,
)
from .output import LogFormat, Output, make_output

EXIT_OK = 0
"""Every normal ending: finished, or a clean stop; the run end says which."""
EXIT_ERROR = 1
EXIT_ALERT = 2
EXIT_INTERRUPTED = 130

_EXIT_OF_END = {RunEnd.STOPPED: EXIT_OK, RunEnd.FINISHED: EXIT_OK, RunEnd.ALARM: EXIT_ALERT}


def _batch_limit(value: str) -> int | None:
    if value == "unlimited":
        return None
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a positive integer or 'unlimited'") from None
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def _non_negative(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a whole number") from None
    if number < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cht-purge",
        description="Permanently remove selected documents from a CHT CouchDB "
        "in small, monitored, resumable batches.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", required=True, type=Path, help="target configuration (YAML)")
    common.add_argument(
        "--target",
        help="the target to work on, when the configuration holds several",
    )
    common.add_argument(
        "--log-format",
        choices=[f.value for f in LogFormat],
        default=LogFormat.TEXT.value,
        help="text for a terminal (default), json for one event per line (log collectors)",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "validate", parents=[common], help="check configuration, credentials and candidates"
    )
    commands.add_parser(
        "check-config",
        parents=[common],
        help="check the configuration file only, offline; prints key=value lines",
    )
    commands.add_parser(
        "migrate", parents=[common], help="apply pending PostgreSQL schema migrations"
    )
    grant = commands.add_parser(
        "grant-reporting",
        parents=[common],
        help="let an existing database role read the reporting views and nothing else",
    )
    grant.add_argument("--role", required=True, help="the dashboard's own database role")
    importer = commands.add_parser(
        "import-candidates",
        parents=[common],
        help="load candidate files (CSV or JSON Lines) into the candidate list",
    )
    importer.add_argument(
        "--source",
        "--file",
        dest="source",
        required=True,
        help="a file or a folder, read recursively; gs://bucket/object or gs://bucket/prefix/",
    )
    importer.add_argument(
        "--expected-total",
        type=_non_negative,
        metavar="ROWS",
        help="rows the source should hold in all, already loaded files included; "
        "a mismatch exits with an error",
    )
    plan = commands.add_parser(
        "plan", parents=[common], help="show progress and the next batch (no CHT access)"
    )
    _partition_limit_option(plan)
    commands.add_parser("health", parents=[common], help="read-only health snapshot")
    commands.add_parser(
        "status", parents=[common], help="progress, rate, window and last alerts (no CHT access)"
    )
    run = commands.add_parser("run", parents=[common], help="run batches (dry run by default)")
    run.add_argument("--execute", action="store_true", help="really purge documents")
    run.add_argument(
        "--confirm-host", help="must equal the configured instance host name with --execute"
    )
    run.add_argument(
        "--max-batches",
        type=_batch_limit,
        default=1,
        help="stop after this many batches, or 'unlimited' (default 1)",
    )
    run.add_argument(
        "--when-closed",
        choices=[w.value for w in WhenClosed],
        default=WhenClosed.STOP.value,
        help="outside operating windows: stop (default, for an external scheduler) "
        "or wait for the next window",
    )
    run.add_argument(
        "--batch-size", type=int, help="documents per batch for this run only (1 to 1000)"
    )
    run.add_argument("--pause-seconds", type=float, help="pause between batches for this run only")
    run.add_argument(
        "--fetch-concurrency",
        type=int,
        help="revision fetches in parallel for this run only (1 to 32)",
    )
    run.add_argument(
        "--forced-index-update",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="for this run only, update lagging indexes by request instead of only waiting for "
        "CouchDB (default: indexes.forced_update.enabled)",
    )
    _partition_limit_option(run)
    _verify_parser(commands, common)
    return parser


def _partition_limit_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--up-to-partition",
        metavar="PARTITION",
        help="only partitions up to and including this one, in partition order",
    )


def _partition_limit(args: argparse.Namespace) -> PartitionLimit | None:
    if args.up_to_partition is None:
        return None
    try:
        return PartitionLimit(args.up_to_partition)
    except ValueError as error:
        raise ConfigError(f"--up-to-partition: {error}") from None


def _verify_parser(commands: Any, common: argparse.ArgumentParser) -> None:
    verify = commands.add_parser(
        "verify",
        parents=[common],
        help="check that purged candidates are still absent (read-only)",
    )
    verify.add_argument(
        "--partition", action="append", default=[], help="only this partition (repeatable)"
    )
    verify.add_argument(
        "--purged-after", help="only candidates purged at or after this ISO 8601 time"
    )
    verify.add_argument("--purged-before", help="only candidates purged before this ISO 8601 time")
    sample = verify.add_mutually_exclusive_group()
    sample.add_argument("--sample-size", type=int, help="check a random sample of about N")
    sample.add_argument("--sample-percent", type=float, help="check a random P%% of the scope")
    verify.add_argument(
        "--repair",
        action="store_true",
        help="purge again reappeared documents that still meet the eligibility rules "
        "(dry run unless --execute)",
    )
    verify.add_argument("--execute", action="store_true", help="really purge, with --repair")
    verify.add_argument(
        "--confirm-host", help="must equal the configured instance host name with --execute"
    )
    verify.add_argument(
        "--new-pass",
        action="store_true",
        help="start a new pass even if one of the same scope is open or complete",
    )
    verify.add_argument(
        "--max-batches",
        type=_batch_limit,
        default=None,
        help="stop after this many checks, or 'unlimited' (default)",
    )
    verify.add_argument(
        "--when-closed",
        choices=[w.value for w in WhenClosed],
        default=WhenClosed.STOP.value,
        help="outside operating windows: stop (default) or wait for the next window",
    )


_ANY_TARGET = frozenset({"check-config", "migrate", "grant-reporting", "import-candidates"})
"""Commands that only use what every target of a file shares."""


@dataclass(frozen=True)
class _Context:
    args: argparse.Namespace
    loaded: ConfigFile
    chosen: Config | None
    environ: Mapping[str, str]
    transport: httpx.BaseTransport | None
    clock: Clock
    output: Output

    @property
    def config(self) -> Config:
        return self.chosen or self.loaded.configs[0]

    def say(self, line: str) -> None:
        self.output.line(line)

    def remote(self) -> AbstractContextManager[composition.Remote]:
        return composition.remote(self.config, self.environ, self.transport, self.output.retry)


def run_cli(
    argv: Sequence[str],
    *,
    environ: Mapping[str, str],
    out: TextIO,
    err: TextIO,
    transport: httpx.BaseTransport | None = None,
    clock: Clock | None = None,
) -> int:
    args = _parser().parse_args(argv)
    output = make_output(LogFormat(args.log_format), out, err)
    try:
        loaded = load_config_file(args.config)
        chosen = None
        if args.target is not None or args.command not in _ANY_TARGET or len(loaded.configs) == 1:
            chosen = loaded.select(args.target)
        context = _Context(args, loaded, chosen, environ, transport, clock or SystemClock(), output)
        if args.command != "check-config":
            output.line(render.header(chosen) if chosen else render.file_header(loaded))
        return _COMMANDS[args.command](context)
    except (
        ConfigError,
        CandidateFileError,
        AuditLogError,
        AuditLogBusyError,
        RecordKeepingError,
        CandidateFilesError,
        CandidateImportBusyError,
        CandidateImportRefusedError,
        MalformedCandidateError,
    ) as error:
        output.error(str(error))
        return EXIT_ERROR
    except KeyboardInterrupt:
        output.warning("interrupted; a rerun resumes after the last recorded batch")
        return EXIT_INTERRUPTED


def _validate(context: _Context) -> int:
    config, say = context.config, context.say
    say("configuration: valid")
    for variable in (
        config.instance.credentials.username_env,
        config.instance.credentials.password_env,
    ):
        if not context.environ.get(variable):
            raise ConfigError(f"environment variable {variable} is not set")
        say(f"credentials: {variable} is set")
    with composition.bookkeeping(config, context.environ) as books:
        say(f"candidates: {books.description}")
        for partition in books.source.progress(config.settings.target):
            say(f"  {partition.key}: {partition.total} candidates, {partition.pending} pending")
    return EXIT_OK


def _check_config(context: _Context) -> int:
    for line in render.config_facts(context.loaded, context.chosen):
        context.say(line)
    return EXIT_OK


def _migrate(context: _Context) -> int:
    adapters = composition.postgresql_adapters()
    schema = context.config.postgresql.schema if context.config.postgresql else ""
    with composition.postgresql_database(context.config, context.environ, check=False) as database:
        applied = database.run(lambda connection: adapters.migrate(connection, schema))
    for migration in applied:
        context.say(f"applied migration {migration.version:04d} {migration.name}")
    context.say(f"schema {schema} is up to date")
    return EXIT_OK


def _grant_reporting(context: _Context) -> int:
    adapters = composition.postgresql_adapters()
    schema = context.config.postgresql.schema if context.config.postgresql else ""
    role = context.args.role
    with composition.postgresql_database(context.config, context.environ) as database:
        grant = database.run(lambda connection: adapters.grant_reporting(connection, schema, role))
    for line in render.reporting_grant(grant, schema):
        context.say(line)
    return EXIT_OK


def _import_candidates(context: _Context) -> int:
    config = context.config
    if not isinstance(config.candidates, PostgresqlCandidatesConfig):
        raise ConfigError("import-candidates needs candidates of type postgresql")
    options = config.candidates
    request = ImportRequest(
        options.list,
        context.args.source,
        options.importing.fields,
        options.importing.file_format,
        context.args.expected_total,
    )
    with composition.postgresql_database(config, context.environ) as database:
        use_case = composition.import_candidates(database, request.source, context.clock)
        summary = use_case.execute(request, on_file=context.output.file_imported)
    code = EXIT_ERROR if summary.result is ImportResult.MISMATCH else EXIT_OK
    context.output.import_finished(summary, options.list, code)
    return code


def _plan(context: _Context) -> int:
    config, clock = context.config, context.clock
    with composition.bookkeeping(config, context.environ) as books:
        up_to = _partition_limit(context.args)
        preview = composition.plan_run(config, books, clock).preview(up_to)
        status = composition.report_status(config, books, clock).execute()
    for line in render.preview(preview, status, up_to):
        context.say(line)
    return EXIT_OK


def _status(context: _Context) -> int:
    config = context.config
    with composition.bookkeeping(config, context.environ) as books:
        report = composition.report_status(config, books, context.clock).execute()
    for line in render.status(report):
        context.say(line)
    return EXIT_OK


def _health(context: _Context) -> int:
    config = context.config
    with context.remote() as ports:
        report = composition.check_health(config, ports, context.clock).execute()
    context.output.health(report)
    return EXIT_OK if report.healthy else EXIT_ALERT


def _mode(args: argparse.Namespace, config: Config) -> RunMode:
    if not args.execute:
        if args.confirm_host:
            raise ConfigError("--confirm-host is only meaningful with --execute")
        return RunMode.DRY_RUN
    if not args.confirm_host:
        raise ConfigError("--execute requires --confirm-host <host name of the instance>")
    if args.confirm_host.strip().lower() != config.instance.hostname.lower():
        raise ConfigError(
            f"--confirm-host {args.confirm_host!r} does not match the configured host "
            f"{config.instance.hostname!r}"
        )
    return RunMode.EXECUTE


def _pace_override(args: argparse.Namespace) -> PaceOverride | None:
    """The pace options given, checked one by one so an error names its option."""
    given = {
        "batch_size": args.batch_size,
        "pause_seconds": args.pause_seconds,
        "fetch_concurrency": args.fetch_concurrency,
    }
    for name, value in given.items():
        if value is not None:
            try:
                PaceOverride(**{name: value})
            except ValueError as error:
                raise ConfigError(f"--{name.replace('_', '-')}: {error}") from None
    override = PaceOverride(**given)
    return None if override.empty else override


def _run(context: _Context) -> int:
    args, config, say = context.args, context.config, context.say
    mode = _mode(args, config)
    up_to = _partition_limit(args)
    override = _pace_override(args)
    if override is not None:
        config = dataclasses.replace(config, settings=config.settings.paced(override))
    if args.forced_index_update is not None:
        try:
            settings = config.settings.forcing_updates(args.forced_index_update)
        except ValueError as error:
            raise ConfigError(f"--forced-index-update: {error}") from None
        config = dataclasses.replace(config, settings=settings)
    for line in render.starting_lines(config.settings, mode):
        say(line)
    read_credentials(config.instance, context.environ)
    say(render.mode_banner(mode, args.max_batches))
    if up_to is not None:
        say(f"only partitions up to {up_to.last}")
    with (
        composition.bookkeeping(config, context.environ, register=True) as books,
        context.remote() as ports,
    ):
        runner = composition.run_until_stopped(config, books, ports, context.clock)
        report = runner.execute(
            mode,
            args.max_batches,
            on_batch=context.output.batch,
            when_closed=WhenClosed(args.when_closed),
            on_wait=lambda moment: say(render.waiting_line(moment)),
            on_compaction=context.output.compaction_wait,
            on_compaction_end=context.output.compaction_wait_ended,
            on_compaction_stalled=context.output.compaction_stalled,
            up_to=up_to,
        )
    end = run_end(report.stop)
    code = _EXIT_OF_END[end]
    context.output.stopped(report, end, code)
    return code


def _moment(option: str, value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        raise ConfigError(f"{option}: {value!r} is not an ISO 8601 time") from None


def _scope(args: argparse.Namespace) -> VerificationScope:
    after = _moment("--purged-after", args.purged_after)
    before = _moment("--purged-before", args.purged_before)
    try:
        sample = None
        if args.sample_size is not None or args.sample_percent is not None:
            sample = SampleSpec(percent=args.sample_percent, size=args.sample_size)
        return VerificationScope(tuple(args.partition), after, before, sample)
    except ValueError as error:
        raise ConfigError(str(error)) from None


def _verify(context: _Context) -> int:
    args, config, say = context.args, context.config, context.say
    if not isinstance(config.candidates, PostgresqlCandidatesConfig):
        raise ConfigError("verify needs candidates of type postgresql")
    if args.execute and not args.repair:
        raise ConfigError("--execute is only meaningful with --repair")
    repair = _mode(args, config) if args.repair else None
    scope = _scope(args)
    read_credentials(config.instance, context.environ)
    say(render.verification_banner(scope, repair))
    with (
        composition.bookkeeping(config, context.environ) as books,
        context.remote() as ports,
    ):
        verifier = composition.verify_purged(config, books, ports, context.clock)
        report = verifier.execute(
            scope,
            new_pass=args.new_pass,
            max_batches=args.max_batches,
            on_batch=context.output.verification_batch,
            when_closed=WhenClosed(args.when_closed),
            on_wait=lambda moment: say(render.waiting_line(moment)),
            repair=repair,
            on_repair=context.output.batch,
        )
    if report.resumed and report.verification is not None:
        say(f"resuming pass {report.verification.pass_id}")
    end = None if report.already_complete else run_end(report.stop)
    code = EXIT_OK if end is None else _EXIT_OF_END[end]
    context.output.verification_stopped(report, end, code)
    return code


_COMMANDS: dict[str, Callable[[_Context], int]] = {
    "validate": _validate,
    "check-config": _check_config,
    "migrate": _migrate,
    "grant-reporting": _grant_reporting,
    "import-candidates": _import_candidates,
    "plan": _plan,
    "status": _status,
    "health": _health,
    "run": _run,
    "verify": _verify,
}


def main() -> None:
    sys.exit(run_cli(sys.argv[1:], environ=os.environ, out=sys.stdout, err=sys.stderr))
