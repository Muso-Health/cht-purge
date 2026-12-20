"""Synthetic but realistic purge history, for previewing dashboards and testing reporting views.

Never point this at a database holding real records: it writes a made-up candidate list and runs.

    python -m cht_purge.adapters.postgresql.demo --dsn <connection string> [--schema cht_purge]
"""

from __future__ import annotations

import argparse
import random
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, time, timedelta
from typing import Any

from cht_purge.adapters.memory import FakeClock
from cht_purge.domain.audit import BatchRecord, IndexCatchUp, PurgeOutcome, RunRecord
from cht_purge.domain.batch import BatchSize, Discarded, DiscardKind, PurgeStatus
from cht_purge.domain.candidate_files import CandidateFile, ImportSummary
from cht_purge.domain.candidates import Candidate
from cht_purge.domain.compaction import CompactionSighting
from cht_purge.domain.health import (
    ApplicationHealth,
    ClusterHealth,
    CompactionKind,
    HealthSnapshot,
    NodeHealth,
    ProbeSample,
)
from cht_purge.domain.identifiers import (
    CandidateId,
    DocumentId,
    DocumentIdTemplate,
    Revision,
    SequenceNumber,
)
from cht_purge.domain.indexes import DatabaseInfo, WatchedIndex
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.pace import Pace
from cht_purge.domain.run import RunMode
from cht_purge.domain.schedule import Schedule, TimeRange, Weekday, Window
from cht_purge.domain.space import SpaceReading, StoredSize
from cht_purge.domain.stop import Stop, StopReason
from cht_purge.domain.targets import Target
from cht_purge.domain.timing import Phase, PhaseTimes, RunTiming
from cht_purge.domain.verification import (
    Finding,
    FindingStatus,
    Repair,
    RepairStatus,
    SampleSpec,
    VerificationBatch,
    VerificationPass,
    VerificationRun,
    VerificationScope,
    resolve_sampling,
)

from .audit_log import PostgresAuditLog
from .candidate_source import PostgresCandidateSource
from .database import Database
from .importer import PostgresCandidateLoader
from .migrations import migrate
from .verification_log import PostgresVerificationLog

LIST = "demo-reports"
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target("info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), "document")
SCHEDULE = Schedule(
    UTC,
    (
        Window(
            "weeknights",
            frozenset(Weekday(d) for d in range(5)),
            TimeRange(time(20), time(5)),
            Pace(BatchSize(100), 240.0, 8),
        ),
    ),
)
INDEXES = (
    WatchedIndex.view("medic"),
    WatchedIndex.view("medic-client"),
    WatchedIndex.nouveau("medic", "contacts"),
)
NODES = ("couchdb@node1", "couchdb@node2", "couchdb@node3")
DEFAULT_PARTITIONS = {
    "2016": 40_000,
    "2017": 60_000,
    "2018": 70_000,
    "2019": 60_000,
    "2020": 50_000,
    "2021": 50_000,
}


class _Rows:
    def __init__(self, queue: list[tuple[str, str]]) -> None:
        self._queue = queue

    def __iter__(self) -> Iterator[Candidate]:
        return (Candidate(CandidateId(cid), p, "demo_form") for p, cid in self._queue)

    @property
    def sha256(self) -> str:
        return "0" * 64


@contextmanager
def _rows(queue: list[tuple[str, str]]) -> Iterator[_Rows]:
    yield _Rows(queue)


@dataclass(frozen=True)
class DemoSummary:
    runs: int
    batches: int
    purged: int


@dataclass
class _History:
    audit: PostgresAuditLog
    source: PostgresCandidateSource
    target: Target
    rng: random.Random
    days: int
    queue: list[tuple[str, str]]
    doc_count: int = 12_000_000
    update_seq: int = 48_000_000
    purge_seq: int = 0
    batch_number: int = 0
    runs: int = 0
    batches: int = 0
    purged: int = 0
    settled: list[tuple[str, str]] = field(default_factory=list)
    phases: PhaseTimes = field(default_factory=PhaseTimes)
    run_purged: int = 0
    free_bytes: int = 15_000_000_000
    """Space in the database file no live document uses; database compaction gives it back."""
    index_bytes: dict[str, int] = field(
        default_factory=lambda: {
            "view:medic": 30_000_000_000,
            "view:medic-client": 52_000_000_000,
            "nouveau:medic/contacts": 9_000_000_000,
        }
    )

    def space(self, at: datetime) -> SpaceReading:
        active = self.doc_count * 4_000
        return SpaceReading(
            at,
            (
                StoredSize(f"database:{self.target.database}", active + self.free_bytes, active),
                *(
                    StoredSize(
                        subject,
                        size,
                        None if subject.startswith("nouveau") else size * 7 // 10,
                    )
                    for subject, size in self.index_bytes.items()
                ),
            ),
        )

    def begin_run(self) -> None:
        self.phases, self.run_purged = PhaseTimes(), 0

    def pause(self, seconds: float) -> timedelta:
        self.phases = self.phases.plus([(Phase.PAUSE, seconds)])
        return timedelta(seconds=seconds)

    def ended(self, run: RunRecord, finished: datetime) -> dict[str, Any]:
        wall = (finished - run.started_at).total_seconds()
        return {"purged": self.run_purged, "timing": RunTiming.of(wall, self.phases)}


SHARD_RANGES = ("00000000-1fffffff", "20000000-3fffffff", "e0000000-ffffffff")


def load_demo(
    database: Database,
    now: datetime,
    *,
    days: int = 28,
    partitions: dict[str, int] | None = None,
    seed: int = 7,
) -> DemoSummary:
    """Write ``days`` of history ending at ``now``: weeknight windows, one index slowly becoming
    the bottleneck, an alarm and an abandoned run in the last week, a dry run, a related target,
    an open run if ``now`` is inside a window, a complete sample verification pass with a few
    reappeared documents, and an open verification pass of the first partition."""
    database.run(lambda connection: migrate(connection, database.schema))
    sizes = partitions or DEFAULT_PARTITIONS
    start = (now - timedelta(days=days)).replace(hour=12, minute=0, second=0, microsecond=0)
    queue = [(p, f"{p}-{n:07d}") for p in sorted(sizes) for n in range(sizes[p])]
    loader = PostgresCandidateLoader(database, FakeClock(start))
    import_run = loader.begin(LIST, "demo", None)
    file = CandidateFile("demo/candidates.jsonl", 1, "demo")
    imported = loader.load(import_run, LIST, file, lambda: _rows(queue))
    loader.end(import_run, ImportSummary("demo", (imported,), listed=1, empty=0))
    source = PostgresCandidateSource(database, LIST)
    source.register(DOCUMENT)
    rng = random.Random(seed)
    document = _History(
        PostgresAuditLog(database, LIST, DOCUMENT.name), source, DOCUMENT, rng, days, queue
    )
    _dry_run(document, start + timedelta(hours=3))
    nights = []
    day = start.date()
    while (opens := datetime.combine(day, time(20), tzinfo=UTC)) < now:
        if day.weekday() < 5:
            nights.append(opens)
        day += timedelta(days=1)
    alarm, abandoned = len(nights) - 4, len(nights) - 3
    for night, opens in enumerate(nights):
        _night(document, night, opens, now, alarm=night == alarm, abandoned=night == abandoned)
    source.register(INFO)
    info = _History(
        PostgresAuditLog(database, LIST, INFO.name), source, INFO, rng, days, document.settled
    )
    _related(info, now - timedelta(days=1))
    log = PostgresVerificationLog(database, LIST, DOCUMENT.name)
    first = sorted(sizes)[0]
    _verification(
        log,
        source,
        rng,
        VerificationScope(sample=SampleSpec(percent=5)),
        now - timedelta(days=3),
        complete=True,
    )
    _verification(
        log,
        source,
        rng,
        VerificationScope(partitions=(first,)),
        now - timedelta(hours=20),
        complete=False,
    )
    return DemoSummary(
        document.runs + info.runs, document.batches + info.batches, document.purged + info.purged
    )


def _verification(
    log: PostgresVerificationLog,
    source: PostgresCandidateSource,
    rng: random.Random,
    scope: VerificationScope,
    started: datetime,
    *,
    complete: bool,
) -> None:
    pass_id = _run_id(started)
    population = source.purged_population(DOCUMENT, scope.partitions)
    sampling = resolve_sampling(scope, population, VerificationPass.seed_for(pass_id))
    verification = VerificationPass(pass_id, DOCUMENT.name, scope, sampling, started)
    log.start_pass(verification)
    run = VerificationRun(_run_id(started) + "-v", pass_id, DOCUMENT.name, None, started)
    log.start_run(run)
    moment, checks = started, 0
    while complete or checks < 20:
        found = source.next_purged(DOCUMENT, scope, sampling, verification.cursor, 500)
        if found is None:
            break
        findings = tuple(
            Finding(
                c.id,
                c.partition,
                DocumentId(c.id),
                FindingStatus.REAPPEARED,
                _revision(rng),
                False,
                moment,
            )
            if rng.random() < 0.004
            else Finding(
                c.id, c.partition, DocumentId(c.id), FindingStatus.ABSENT, None, False, moment
            )
            for c in found.candidates
        )
        finished = moment + timedelta(seconds=rng.uniform(0.4, 1.2))
        batch = VerificationBatch(
            pass_id,
            run.run_id,
            found.partition,
            verification.cursor,
            found.cursor,
            findings,
            moment,
            finished,
            (finished - moment).total_seconds(),
            "bulk",
            None,
            None,
        )
        verification = verification.advance(findings, found.cursor, "bulk")
        log.record_batch(verification, batch)
        moment, checks = finished + timedelta(seconds=2), checks + 1
    if complete:
        verification = verification.finish(moment)
        log.finish_pass(verification)
        reappeared = log.open_findings(pass_id, None, 1000)
        repairs = tuple(
            Repair(f.candidate_id, RepairStatus.REPAIRED, "", moment + timedelta(hours=1))
            if n % 3
            else Repair(
                f.candidate_id,
                RepairStatus.LEFT_ALONE,
                "ineligible: field 'type' is 'person'",
                moment + timedelta(hours=1),
            )
            for n, f in enumerate(reappeared)
        )
        verification = verification.apply_repairs(repairs)
        log.record_repairs(verification, repairs)
    stop = (
        Stop(StopReason.CANDIDATES_EXHAUSTED, "every purged candidate of the scope checked")
        if complete
        else Stop(StopReason.WINDOW_CLOSED, "window weeknights closed")
    )
    log.finish_run(
        replace(
            run,
            finished_at=moment,
            stop=stop,
            checked=verification.checked,
            reappeared=verification.reappeared,
        )
    )


def _revision(rng: random.Random) -> Revision:
    return Revision(f"{rng.randint(2, 6)}-{rng.getrandbits(64):016x}")


def _run_id(moment: datetime) -> str:
    return moment.strftime("%Y%m%dT%H%M%S%fZ") + "-demo"


def _dry_run(history: _History, at: datetime) -> None:
    run = RunRecord(_run_id(at), history.target.name, RunMode.DRY_RUN, 3, at, f"postgresql:{LIST}")
    history.audit.start_run(run)
    history.begin_run()
    moment = at
    for number in range(1, 4):
        moment = _batch(history, run.run_id, number, moment, RunMode.DRY_RUN, 0, False)
    history.audit.finish_run(
        replace(
            run,
            finished_at=moment,
            stop=Stop(StopReason.MAX_BATCHES_REACHED, "3 batch(es) done"),
            batches=3,
            window_outlook=SCHEDULE.outlook(moment),
            **history.ended(run, moment),
        )
    )
    history.runs += 1


def _night(
    history: _History, night: int, opens: datetime, now: datetime, *, alarm: bool, abandoned: bool
) -> None:
    rng = history.rng
    begin = opens + timedelta(seconds=rng.randint(5, 90))
    closes = opens + timedelta(hours=9)
    alarm_at = 40 if alarm else None
    history.audit.abandon_unfinished(begin)
    run = RunRecord(
        _run_id(begin),
        history.target.name,
        RunMode.EXECUTE,
        None,
        begin,
        f"postgresql:{LIST}",
        window_outlook=SCHEDULE.outlook(begin),
        space_start=history.space(begin),
    )
    history.audit.start_run(run)
    history.begin_run()
    history.runs += 1
    moment, done, stop = begin, 0, None
    while history.queue:
        if moment >= closes:
            stop = Stop(StopReason.WINDOW_CLOSED, "no operating window is open")
            break
        if moment >= now:
            return
        slow = alarm_at is not None and done >= alarm_at - 3
        history.batch_number += 1
        moment = _batch(
            history, run.run_id, history.batch_number, moment, RunMode.EXECUTE, night, slow
        )
        done += 1
        if alarm_at is not None and done == alarm_at:
            stop = Stop(StopReason.APPLICATION_SLOW, "median response time 2140 ms > 1500 ms")
            break
        if abandoned and done == 60:
            return
        moment += history.pause(240 + rng.uniform(-5, 5))
    if stop is None:
        stop = Stop(StopReason.CANDIDATES_EXHAUSTED, "no pending candidate left")
    compactions = _compactions(night, begin, moment)
    history.free_bytes += 4_000 * history.run_purged
    history.index_bytes["nouveau:medic/contacts"] -= 900 * history.run_purged
    for sighting in compactions:
        if sighting.kind is CompactionKind.DATABASE:
            history.free_bytes //= 4
        else:
            history.index_bytes["view:medic-client"] -= 2_500_000_000
    history.audit.finish_run(
        replace(
            run,
            finished_at=moment,
            stop=stop,
            batches=done,
            window_outlook=SCHEDULE.outlook(moment),
            compactions=compactions,
            space_end=history.space(moment),
            **history.ended(run, moment),
        )
    )


def _compactions(night: int, begin: datetime, end: datetime) -> tuple[CompactionSighting, ...]:
    """An index compaction every third night, a database compaction every fifth."""
    first = min(begin + timedelta(minutes=12), end)
    sightings = []
    if night % 3 == 0:
        sightings.append(
            CompactionSighting(
                CompactionKind.INDEX,
                f"shards/{SHARD_RANGES[night % len(SHARD_RANGES)]}/medic.1700000000",
                "_design/medic-client",
                first,
                min(first + timedelta(hours=2), end),
                "ids",
                35,
                19_600_000,
                56_000_000,
            )
        )
    if night % 5 == 1:
        sightings.append(
            CompactionSighting(
                CompactionKind.DATABASE,
                f"shards/{SHARD_RANGES[0]}/medic.1700000000",
                None,
                first,
                min(first + timedelta(minutes=40), end),
                "document_copy",
                80,
                4_000_000,
                5_000_000,
            )
        )
    return tuple(sightings)


def _related(history: _History, at: datetime) -> None:
    begin = at.replace(hour=21, minute=0, second=0, microsecond=0)
    run = RunRecord(
        _run_id(begin),
        history.target.name,
        RunMode.EXECUTE,
        20,
        begin,
        f"postgresql:{LIST}",
        window_outlook=SCHEDULE.outlook(begin),
    )
    history.audit.start_run(run)
    history.begin_run()
    history.runs += 1
    moment = begin
    done = 0
    while done < 20 and history.queue:
        history.batch_number += 1
        moment = _batch(
            history, run.run_id, history.batch_number, moment, RunMode.EXECUTE, 0, False
        )
        done += 1
        moment += history.pause(60)
    history.audit.finish_run(
        replace(
            run,
            finished_at=moment,
            stop=Stop(StopReason.MAX_BATCHES_REACHED, f"{done} batch(es) done"),
            batches=done,
            window_outlook=SCHEDULE.outlook(moment),
            **history.ended(run, moment),
        )
    )


def _batch(
    history: _History,
    run_id: str,
    number: int,
    start: datetime,
    mode: RunMode,
    night: int,
    slow: bool,
) -> datetime:
    rng = history.rng
    take = history.queue[:100]
    partition = take[0][0]
    take = [item for item in take if item[0] == partition]
    ids = [CandidateId(cid) for _, cid in take]
    template = history.target.document_id_template
    statuses = [_status(rng) for _ in ids]
    purged = tuple(
        DocumentId(template.template.format(candidate_id=cid))
        for cid, status in zip(ids, statuses, strict=True)
        if status is OutcomeStatus.PURGED
    )
    discarded = tuple(
        Discarded(
            cid,
            DocumentId(template.template.format(candidate_id=cid)),
            DiscardKind.MISSING if status is OutcomeStatus.ABSENT else DiscardKind.INELIGIBLE,
            "" if status is OutcomeStatus.ABSENT else "form: not in the purge list",
        )
        for cid, status in zip(ids, statuses, strict=True)
        if status is not OutcomeStatus.PURGED
    )
    executed = mode is RunMode.EXECUTE
    progress = night / max(history.days * 5 / 7, 1)
    fetch = rng.uniform(1.6, 2.6)
    purge_ms = rng.uniform(250, 450) * (1 + progress)
    catch_up = (
        rng.uniform(3, 6),
        rng.uniform(4, 7) + 18 * progress + (30 if slow else 0),
        rng.uniform(1.5, 3),
    )
    health = rng.uniform(0.6, 1.2)
    state = rng.uniform(0.3, 0.7) if executed else 0.0
    measured = {
        Phase.FETCH: fetch,
        Phase.PURGE: purge_ms / 1000 if executed else 0.0,
        Phase.CATCH_UP: max(catch_up) if executed else 0.0,
        Phase.HEALTH: health,
        Phase.STATE: state,
    }
    seconds = sum(measured.values()) + rng.uniform(0.05, 0.2)
    phases = PhaseTimes(measured).completed(seconds)
    history.phases += phases
    finish = start + timedelta(seconds=seconds)
    before = _database(history)
    if executed:
        history.doc_count -= len(purged)
        history.update_seq += rng.randint(20, 120)
        history.purge_seq += len(purged)
    after = _database(history)
    latency = rng.uniform(140, 260) * (1 + 0.4 * progress) + (2000 if slow else 0)
    record = BatchRecord(
        run_id=run_id,
        mode=mode,
        partition=partition,
        batch_number=number,
        offset=None,
        consumed=len(ids),
        started_at=start,
        finished_at=finish,
        source_fingerprint=f"postgresql:{LIST}",
        requested=tuple(ids),
        purged=purged if executed else (),
        discarded=discarded,
        purge=(
            PurgeOutcome(PurgeStatus.COMPLETED, 201, purge_ms, "")
            if executed
            else PurgeOutcome(PurgeStatus.SKIPPED_DRY_RUN, None, None, f"{len(purged)} eligible")
        ),
        database_before=before,
        database_after=after,
        catch_up=tuple(
            IndexCatchUp(index, True, round(value, 2) if executed else 0.0, 0, 0)
            for index, value in zip(INDEXES, catch_up, strict=True)
        ),
        health=HealthSnapshot(
            taken_at=finish,
            cluster=ClusterHealth(
                NODES, NODES, tuple(NodeHealth(n, True, 1, 900, 2000) for n in NODES), ()
            ),
            application=ApplicationHealth(
                samples=tuple(
                    ProbeSample("/api/info", latency * rng.uniform(0.9, 1.1), True, "HTTP 200")
                    for _ in range(3)
                ),
                sentinel_backlog=rng.randint(0, 40) + (300 if slow else 0),
                version="5.3.3",
            ),
        ),
        stop=None,
        window="weeknights" if executed else None,
        fetch_seconds=round(fetch, 3),
        duration_seconds=seconds,
        phases=phases,
    )
    if executed:
        history.source.record_outcomes(
            history.target,
            [
                Outcome(cid, history.target.name, status, _reason(status), run_id, number, finish)
                for cid, status in zip(ids, statuses, strict=True)
            ],
        )
        history.settled.extend(
            item
            for item, status in zip(take, statuses, strict=True)
            if status is not OutcomeStatus.SKIPPED
        )
        del history.queue[: len(take)]
        history.batches += 1
        history.purged += len(purged)
        history.run_purged += len(purged)
    history.audit.append(record)
    return finish


def _status(rng: random.Random) -> OutcomeStatus:
    draw = rng.random()
    if draw < 0.86:
        return OutcomeStatus.PURGED
    if draw < 0.96:
        return OutcomeStatus.ABSENT
    return OutcomeStatus.SKIPPED


def _reason(status: OutcomeStatus) -> str:
    return "form: not in the purge list" if status is OutcomeStatus.SKIPPED else ""


def _database(history: _History) -> DatabaseInfo:
    return DatabaseInfo(
        history.doc_count,
        310_000,
        SequenceNumber.parse(f"{history.update_seq}-g1AAAA"),
        SequenceNumber.parse(f"{history.purge_seq}-g1AAAA"),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--dsn", required=True, help="connection string of a disposable database")
    parser.add_argument("--schema", default="cht_purge")
    parser.add_argument("--days", type=int, default=28)
    args = parser.parse_args(argv)
    with Database(args.dsn, args.schema) as database:
        summary = load_demo(database, datetime.now(UTC), days=args.days)
    print(f"demo history: {summary.runs} runs, {summary.batches} batches, {summary.purged} purged")


if __name__ == "__main__":
    main()
