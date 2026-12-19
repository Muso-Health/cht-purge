"""Command-line entry point."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

import httpx

from cht_purge import __version__
from cht_purge.adapters.csv_source import CandidateFileError
from cht_purge.adapters.jsonl_audit import AuditLogError
from cht_purge.adapters.system_clock import SystemClock
from cht_purge.application.ports import AuditLogBusyError, Clock
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import WhenClosed

from . import composition, render
from .config import Config, ConfigError, load_config, read_credentials

Say = Callable[[str], None]

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_ALERT = 2
EXIT_INTERRUPTED = 130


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


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cht-purge",
        description="Permanently remove selected documents from a CHT CouchDB "
        "in small, monitored, resumable batches.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", required=True, type=Path, help="target configuration (YAML)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "validate", parents=[common], help="check configuration, credentials and candidate file"
    )
    commands.add_parser("plan", parents=[common], help="show progress and the next batch (offline)")
    commands.add_parser("health", parents=[common], help="read-only health snapshot")
    commands.add_parser("status", parents=[common], help="progress, rate and last alerts (offline)")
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
    return parser


@dataclass(frozen=True)
class _Context:
    args: argparse.Namespace
    config: Config
    environ: Mapping[str, str]
    transport: httpx.BaseTransport | None
    clock: Clock
    say: Say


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

    def say(line: str) -> None:
        print(line, file=out, flush=True)

    try:
        config = load_config(args.config)
        context = _Context(args, config, environ, transport, clock or SystemClock(), say)
        say(render.header(config))
        return _COMMANDS[args.command](context)
    except (ConfigError, CandidateFileError, AuditLogError, AuditLogBusyError) as error:
        print(f"error: {error}", file=err, flush=True)
        return EXIT_ERROR
    except KeyboardInterrupt:
        print("interrupted; a rerun resumes after the last recorded batch", file=err, flush=True)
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
    source = composition.candidate_source(config)
    say(f"candidates: {config.candidates.path} ({source.fingerprint()})")
    for key, size in source.sizes().items():
        say(f"  {key}: {size} candidates")
    say(f"audit log: {config.audit_path}")
    return EXIT_OK


def _plan(context: _Context) -> int:
    preview = composition.plan_run(context.config, context.clock).preview()
    status = composition.report_status(context.config, context.clock).execute()
    for line in render.preview(preview, status):
        context.say(line)
    return EXIT_OK


def _status(context: _Context) -> int:
    for line in render.status(composition.report_status(context.config, context.clock).execute()):
        context.say(line)
    return EXIT_OK


def _health(context: _Context) -> int:
    config = context.config
    with composition.remote(config, context.environ, context.transport) as ports:
        report = composition.check_health(config, ports, context.clock).execute()
    for line in render.health(report):
        context.say(line)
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


def _run(context: _Context) -> int:
    args, config, say = context.args, context.config, context.say
    mode = _mode(args, config)
    read_credentials(config.instance, context.environ)
    say(render.mode_banner(mode, args.max_batches))
    with composition.remote(config, context.environ, context.transport) as ports:
        runner = composition.run_until_stopped(config, ports, context.clock)
        report = runner.execute(
            mode,
            args.max_batches,
            on_batch=lambda record: say(render.batch_line(record)),
            when_closed=WhenClosed(args.when_closed),
            on_wait=lambda moment: say(render.waiting_line(moment)),
        )
    for line in render.run_summary(report):
        say(line)
    alert = report.stop is not None and report.stop.reason.is_alert
    return EXIT_ALERT if alert else EXIT_OK


_COMMANDS: dict[str, Callable[[_Context], int]] = {
    "validate": _validate,
    "plan": _plan,
    "status": _status,
    "health": _health,
    "run": _run,
}


def main() -> None:
    sys.exit(run_cli(sys.argv[1:], environ=os.environ, out=sys.stdout, err=sys.stderr))
