"""The use cases running on the PostgreSQL system of record, against an in-memory CouchDB."""

from pathlib import Path

import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    Database,
    PostgresAuditLog,
    PostgresCandidateSource,
)
from cht_purge.application.ports import (
    AuditLogBusyError,
    UnavailableError,
    UnexpectedResponseError,
)
from cht_purge.application.settings import PurgeSettings
from cht_purge.application.use_cases import (
    ExecuteNextBatch,
    PlanRun,
    ReportStatus,
    RunReport,
    RunUntilStopped,
)
from cht_purge.domain.compaction import CompactionAction, CompactionPolicy, CompactionRule
from cht_purge.domain.health import ActiveTask
from cht_purge.domain.run import RunMode
from cht_purge.domain.stop import StopReason
from tests.application.world import INFO, World, eligible, ineligible, settings
from tests.postgresql import load_csv

LIST = "old-reports"


class Records:
    def __init__(self, database: Database, world: World, config: PurgeSettings):
        self.world = world
        self.config = config
        self.source = PostgresCandidateSource(database, LIST)
        self.source.register(config.target)
        self.audit = PostgresAuditLog(database, LIST, config.target.name)

    def run(self, mode: RunMode, max_batches: int | None) -> RunReport:
        world = self.world
        execute = ExecuteNextBatch(
            self.source,
            world.store,
            world.monitor,
            world.cluster,
            world.application,
            self.audit,
            world.clock,
            self.config,
        )
        return RunUntilStopped(
            PlanRun(self.source, self.audit, world.clock, self.config),
            execute,
            world.check_health(),
            self.source,
            self.audit,
            world.clock,
            self.config,
            cluster=world.cluster,
            store=world.store,
            monitor=world.monitor,
        ).execute(mode, max_batches)

    def status(self) -> ReportStatus:
        return ReportStatus(self.source, self.audit, self.world.clock, self.config)


@pytest.fixture
def world(database: Database, tmp_path: Path) -> World:
    path = tmp_path / "candidates.csv"
    path.write_text("id,form,partition\na,f,2019\nb,f,2019\nc,f,2019\nd,f,2020\ne,f,2020\n")
    world = World(documents=[eligible("a"), ineligible("b"), eligible("d")])
    load_csv(database, LIST, path, FakeClock(world.clock.now()))
    return world


def test_runs_until_exhausted_and_reports_progress(database: Database, world: World) -> None:
    records = Records(database, world, world.config)
    report = records.run(RunMode.EXECUTE, None)
    assert report.stop is not None
    assert report.stop.reason is StopReason.CANDIDATES_EXHAUSTED
    p2019, p2020 = records.status().execute().summary.partitions
    assert (p2019.purged, p2019.skipped, p2019.absent, p2019.pending) == (1, 1, 1, 0)
    assert (p2020.purged, p2020.absent, p2020.pending) == (1, 1, 0)
    assert records.audit.last_run() is not None
    assert records.run(RunMode.EXECUTE, None).records == ()


def test_the_views_count_the_wait_for_a_compaction_as_waiting(
    database: Database, world: World
) -> None:
    rule = CompactionRule(CompactionAction.WAIT)
    config = settings(compaction=CompactionPolicy(index=rule, database=rule, poll_seconds=30))
    compacting = ActiveTask("database_compaction", "shards/a/medic.1")
    world.cluster.task_script = [(compacting,), UnavailableError("HTTP 500"), ()]
    report = Records(database, world, config).run(RunMode.EXECUTE, 1)
    assert report.batches == 1
    row = database.connection.execute(
        "SELECT waiting_seconds, wall_seconds, fetch_seconds + purge_seconds + catch_up_seconds"
        " + pause_seconds + state_seconds + health_seconds + waiting_seconds + other_seconds"
        " FROM report_runs WHERE run_id = %s",
        (report.run_id,),
    ).fetchone()
    assert row == (120, 120, 120)


def test_dry_run_changes_no_outcome(database: Database, world: World) -> None:
    records = Records(database, world, world.config)
    records.run(RunMode.DRY_RUN, 3)
    assert sum(p.pending for p in records.source.progress(world.config.target)) == 5


def test_crash_between_purge_and_record_never_repurges_or_double_counts(
    database: Database, world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    records = Records(database, world, world.config)

    def lost(*_: object) -> None:
        raise UnexpectedResponseError("postgresql: database lost")

    with monkeypatch.context() as patched:
        patched.setattr(records.source, "record_outcomes", lost)
        records.run(RunMode.EXECUTE, 1)
    assert len(world.store.purge_calls) == 1

    records.run(RunMode.EXECUTE, None)
    assert len(world.store.purge_calls) == 2
    progress = records.source.progress(world.config.target)
    assert sum(p.purged for p in progress) == 1
    assert sum(p.absent for p in progress) == 3


def test_related_documents_follow_their_own_documents(database: Database, world: World) -> None:
    for related in ("a-info", "b-info", "c-info"):
        world.store.write(eligible(related))
    Records(database, world, world.config).run(RunMode.EXECUTE, None)
    info = Records(database, world, settings(target=INFO))
    info.run(RunMode.EXECUTE, None)
    purged = [d for call in world.store.purge_calls for d in call if d.endswith("-info")]
    assert purged == ["a-info", "c-info"]
    p2019 = info.source.progress(INFO)[0]
    assert (p2019.purged, p2019.skipped, p2019.pending) == (2, 1, 0)


def test_a_second_run_of_the_same_target_is_refused(
    database: Database, world: World, database_url: str, schema: str
) -> None:
    records = Records(database, world, world.config)
    with Database(database_url, schema) as other, records.audit.exclusive():
        rival = Records(other, world, world.config)
        with pytest.raises(AuditLogBusyError):
            rival.run(RunMode.EXECUTE, 1)
