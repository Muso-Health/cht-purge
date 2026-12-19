from datetime import UTC, datetime
from pathlib import Path

import pytest

from cht_purge.adapters.local_files import LocalCandidateFiles
from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    CandidateImportError,
    Database,
    PostgresCandidateLoader,
    PostgresCandidateSource,
    RecordKeepingError,
)
from cht_purge.application.ports import CandidateFilesError, UnexpectedResponseError
from cht_purge.application.use_cases import ImportCandidates, ImportRequest
from cht_purge.domain.candidate_files import (
    CandidateFields,
    MalformedCandidateError,
    PartitionCount,
)
from cht_purge.domain.identifiers import CandidateId, DocumentIdTemplate
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.targets import Target
from tests.postgresql import load_csv

LIST = "old-reports"
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target("info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), "document")
AT = datetime(2026, 3, 1, 9, tzinfo=UTC)
ROWS = "id,form,partition\nb,f1,2019\na,f1,2019\nc,f2,2019\nd,f1,2020\ne,,2020\n"


def write(tmp_path: Path, text: str, name: str = "candidates.csv") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def load(database: Database, tmp_path: Path, text: str = ROWS) -> None:
    load_csv(database, LIST, write(tmp_path, text), FakeClock(AT))


def outcome(candidate: str, status: OutcomeStatus, target: str = "document") -> Outcome:
    return Outcome(CandidateId(candidate), target, status, "why", "run-1", 1, AT)


class TestImport:
    def test_loads_and_reports_per_partition(self, database: Database, tmp_path: Path) -> None:
        imported = load_csv(database, LIST, write(tmp_path, ROWS), FakeClock(AT))
        assert (imported.rows, imported.new, imported.known) == (5, 5, 0)
        assert imported.partitions == (
            PartitionCount("2019", 3, 3, 0),
            PartitionCount("2020", 2, 2, 0),
        )
        assert len(imported.sha256) == 64
        row = database.connection.execute(
            "SELECT form, partition FROM candidate WHERE candidate_id = 'e'"
        ).fetchone()
        assert row == (None, "2020")

    def test_is_idempotent_and_records_every_import(
        self, database: Database, tmp_path: Path
    ) -> None:
        path = write(tmp_path, ROWS)
        load(database, tmp_path)
        imported = load_csv(database, LIST, path, FakeClock(AT))
        assert (imported.new, imported.known) == (0, 5)
        imports = database.connection.execute(
            "SELECT rows_inserted, source FROM candidate_import ORDER BY id"
        ).fetchall()
        assert imports == [(5, str(path)), (0, str(path))]

    def test_refuses_contradictions_within_the_file(
        self, database: Database, tmp_path: Path
    ) -> None:
        with pytest.raises(CandidateImportError, match="more than once"):
            load(database, tmp_path, "id,form,partition\na,f1,2019\na,f2,2019\n")

    def test_identical_duplicates_are_merged(self, database: Database, tmp_path: Path) -> None:
        imported = load_csv(
            database,
            LIST,
            write(tmp_path, "id,form,partition\na,f1,2019\na,f1,2019\n"),
            FakeClock(AT),
        )
        assert imported.partitions == (PartitionCount("2019", 2, 1, 0),)

    def test_a_malformed_line_loads_nothing_of_the_file(
        self, database: Database, tmp_path: Path
    ) -> None:
        with pytest.raises(MalformedCandidateError, match="line 3: empty partition"):
            load(database, tmp_path, "id,partition\na,2019\nb,\n")
        assert database.connection.execute("SELECT count(*) FROM candidate").fetchone() == (0,)
        assert database.connection.execute("SELECT count(*) FROM candidate_import").fetchone() == (
            0,
        )

    def test_json_lines_with_numeric_partitions(self, database: Database, tmp_path: Path) -> None:
        path = write(
            tmp_path,
            '{"uuid":"u1","form":"visit","reported_year":2018}\n'
            '{"uuid":"u2","form":"visit","reported_year":"2018","extra":1}\n',
            "part-0.json",
        )
        loader = PostgresCandidateLoader(database, FakeClock(AT))
        request = ImportRequest(LIST, str(path), CandidateFields("uuid", "form", "reported_year"))
        (imported,) = ImportCandidates(LocalCandidateFiles(), loader).execute(request)
        assert imported.partitions == (PartitionCount("2018", 2, 2, 0),)

    def test_known_candidates_count_per_partition(self, database: Database, tmp_path: Path) -> None:
        load(database, tmp_path)
        more = write(tmp_path, "id,form,partition\na,f1,2019\nx,f1,2019\n", "more.csv")
        imported = load_csv(database, LIST, more, FakeClock(AT))
        assert imported.partitions == (PartitionCount("2019", 2, 1, 1),)

    def test_column_order_is_free_and_form_optional(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path, "partition,id\n2019,a\n")
        assert database.connection.execute(
            "SELECT candidate_id, form FROM candidate"
        ).fetchall() == [("a", None)]

    def test_missing_file(self, database: Database, tmp_path: Path) -> None:
        with pytest.raises(CandidateFilesError, match="no such file"):
            load_csv(database, LIST, tmp_path / "none.csv", FakeClock(AT))


class TestRegistration:
    def test_register_once_with_every_candidate_pending(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        assert source.register(DOCUMENT)
        assert not source.register(DOCUMENT)
        assert sum(p.pending for p in source.progress(DOCUMENT)) == 5

    def test_a_changed_target_is_refused(self, database: Database, tmp_path: Path) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        source.register(DOCUMENT)
        moved = Target("document", "other-db", DocumentIdTemplate("{candidate_id}"))
        with pytest.raises(RecordKeepingError, match="registered with"):
            source.register(moved)

    def test_prerequisite_must_be_registered_first(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path)
        with pytest.raises(RecordKeepingError, match="document"):
            PostgresCandidateSource(database, LIST).register(INFO)


class TestHandOut:
    def test_pending_in_partition_order_one_partition_at_a_time(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        source.register(DOCUMENT)
        first = source.next_pending(DOCUMENT, None, 2)
        assert first is not None
        assert (first.partition, first.ids, first.offset) == ("2019", ("a", "b"), None)
        assert first.candidates[0].form == "f1"
        second = source.next_pending(DOCUMENT, first.cursor, 2)
        assert second is not None
        assert (second.partition, second.ids) == ("2019", ("c",))
        third = source.next_pending(DOCUMENT, second.cursor, 5)
        assert third is not None
        assert (third.partition, third.ids) == ("2020", ("d", "e"))
        assert source.next_pending(DOCUMENT, third.cursor, 5) is None

    def test_unregistered_target_previews_from_the_candidates(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        first = source.next_pending(DOCUMENT, None, 10)
        assert first is not None
        assert first.ids == ("a", "b", "c")
        assert sum(p.pending for p in source.progress(DOCUMENT)) == 5

    def test_settled_candidates_are_not_handed_out_again(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        source.register(DOCUMENT)
        source.record_outcomes(
            DOCUMENT, [outcome("a", OutcomeStatus.PURGED), outcome("c", OutcomeStatus.SKIPPED)]
        )
        first = source.next_pending(DOCUMENT, None, 10)
        assert first is not None
        assert first.ids == ("b",)

    def test_recording_twice_never_counts_twice(self, database: Database, tmp_path: Path) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        source.register(DOCUMENT)
        source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.PURGED)])
        source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.ABSENT)])
        progress = source.progress(DOCUMENT)[0]
        assert (progress.purged, progress.absent, progress.pending, progress.total) == (1, 0, 2, 3)
        row = database.connection.execute(
            "SELECT status, reason, run_id, batch_number FROM outcome WHERE candidate_id = 'a'"
        ).fetchone()
        assert row == ("purged", "why", "run-1", 1)

    def test_related_target_waits_for_purged_or_absent(
        self, database: Database, tmp_path: Path
    ) -> None:
        load(database, tmp_path)
        source = PostgresCandidateSource(database, LIST)
        source.register(DOCUMENT)
        source.register(INFO)
        source.record_outcomes(
            DOCUMENT,
            [
                outcome("a", OutcomeStatus.PURGED),
                outcome("b", OutcomeStatus.SKIPPED),
                outcome("c", OutcomeStatus.ABSENT),
            ],
        )
        first = source.next_pending(INFO, None, 10)
        assert first is not None
        assert first.ids == ("a", "b", "c")
        assert [c.prerequisite for c in first.candidates] == [
            OutcomeStatus.PURGED,
            OutcomeStatus.SKIPPED,
            OutcomeStatus.ABSENT,
        ]
        assert source.next_pending(INFO, first.cursor, 10) is None

    def test_fingerprint_is_stable_for_the_list(self, database: Database) -> None:
        assert PostgresCandidateSource(database, LIST).fingerprint() == "postgresql:old-reports"

    def test_database_errors_become_unexpected_responses(self, database: Database) -> None:
        database.connection.execute("DROP TABLE outcome CASCADE")
        source = PostgresCandidateSource(database, LIST)
        with pytest.raises(UnexpectedResponseError, match="postgresql"):
            source.next_pending(DOCUMENT, None, 1)
        with pytest.raises(UnexpectedResponseError, match="postgresql"):
            source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.PURGED)])
