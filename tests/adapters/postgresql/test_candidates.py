from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest

from cht_purge.adapters.memory import FakeClock
from cht_purge.adapters.postgresql import (
    CandidateImportError,
    PostgresCandidateSource,
    RecordKeepingError,
    import_candidates,
)
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.identifiers import CandidateId, DocumentIdTemplate
from cht_purge.domain.outcomes import Outcome, OutcomeStatus
from cht_purge.domain.targets import Target

LIST = "old-reports"
DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
INFO = Target("info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), "document")
AT = datetime(2026, 3, 1, 9, tzinfo=UTC)
ROWS = "id,form,partition\nb,f1,2019\na,f1,2019\nc,f2,2019\nd,f1,2020\ne,,2020\n"


def write(tmp_path: Path, text: str, name: str = "candidates.csv") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def load(connection: psycopg.Connection, tmp_path: Path, text: str = ROWS) -> None:
    import_candidates(connection, LIST, write(tmp_path, text), FakeClock(AT))


def outcome(candidate: str, status: OutcomeStatus, target: str = "document") -> Outcome:
    return Outcome(CandidateId(candidate), target, status, "why", "run-1", 1, AT)


class TestImport:
    def test_loads_and_reports(self, connection: psycopg.Connection, tmp_path: Path) -> None:
        report = import_candidates(connection, LIST, write(tmp_path, ROWS), FakeClock(AT))
        assert (report.rows_read, report.rows_inserted, report.rows_unchanged) == (5, 5, 0)
        assert len(report.file_sha256) == 64
        row = connection.execute(
            "SELECT form, partition FROM candidate WHERE candidate_id = 'e'"
        ).fetchone()
        assert row == (None, "2020")

    def test_is_idempotent_and_records_every_import(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        report = import_candidates(connection, LIST, write(tmp_path, ROWS), FakeClock(AT))
        assert (report.rows_inserted, report.rows_unchanged) == (0, 5)
        imports = connection.execute(
            "SELECT rows_inserted, source FROM candidate_import ORDER BY id"
        ).fetchall()
        assert imports == [(5, "candidates.csv"), (0, "candidates.csv")]

    def test_adds_new_candidates_as_pending_for_registered_targets(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
        source.register(DOCUMENT)
        load(connection, tmp_path, "id,form,partition\nf,f1,2021\n")
        assert [p.key for p in source.progress(DOCUMENT)] == ["2019", "2020", "2021"]
        assert source.progress(DOCUMENT)[-1].pending == 1

    def test_refuses_to_change_an_existing_candidate(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        changed = "id,form,partition\na,f1,2020\nz,f1,2020\n"
        with pytest.raises(CandidateImportError, match=r"1 candidate\(s\) .* differ.*a"):
            load(connection, tmp_path, changed)
        assert connection.execute("SELECT count(*) FROM candidate").fetchone() == (5,)

    def test_refuses_contradictions_within_the_file(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        with pytest.raises(CandidateImportError, match="more than once"):
            load(connection, tmp_path, "id,form,partition\na,f1,2019\na,f2,2019\n")

    def test_identical_duplicates_are_merged(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        report = import_candidates(
            connection,
            LIST,
            write(tmp_path, "id,form,partition\na,f1,2019\na,f1,2019\n"),
            FakeClock(AT),
        )
        assert (report.rows_read, report.rows_inserted) == (2, 1)

    @pytest.mark.parametrize(
        ("text", "message"),
        [
            ("uuid,partition\na,2019\n", "header"),
            ("id,form\na,f\n", "header"),
            ("id,partition,extra\na,2019,x\n", "header"),
            ("id,partition\n,2019\n", "empty"),
            ("id,partition\na,\n", "empty"),
            ("", "header"),
        ],
    )
    def test_rejects_malformed_files(
        self, connection: psycopg.Connection, tmp_path: Path, text: str, message: str
    ) -> None:
        with pytest.raises(CandidateImportError, match=message):
            load(connection, tmp_path, text)

    def test_column_order_is_free_and_form_optional(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path, "partition,id\n2019,a\n")
        assert connection.execute("SELECT candidate_id, form FROM candidate").fetchall() == [
            ("a", None)
        ]

    def test_missing_file(self, connection: psycopg.Connection, tmp_path: Path) -> None:
        with pytest.raises(CandidateImportError, match="cannot read"):
            import_candidates(connection, LIST, tmp_path / "none.csv", FakeClock(AT))


class TestRegistration:
    def test_register_once_with_every_candidate_pending(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
        assert source.register(DOCUMENT)
        assert not source.register(DOCUMENT)
        assert sum(p.pending for p in source.progress(DOCUMENT)) == 5

    def test_a_changed_target_is_refused(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
        source.register(DOCUMENT)
        moved = Target("document", "other-db", DocumentIdTemplate("{candidate_id}"))
        with pytest.raises(RecordKeepingError, match="registered with"):
            source.register(moved)

    def test_prerequisite_must_be_registered_first(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        with pytest.raises(RecordKeepingError, match="document"):
            PostgresCandidateSource(connection, LIST).register(INFO)


class TestHandOut:
    def test_pending_in_partition_order_one_partition_at_a_time(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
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
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
        first = source.next_pending(DOCUMENT, None, 10)
        assert first is not None
        assert first.ids == ("a", "b", "c")
        assert sum(p.pending for p in source.progress(DOCUMENT)) == 5

    def test_settled_candidates_are_not_handed_out_again(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
        source.register(DOCUMENT)
        source.record_outcomes(
            DOCUMENT, [outcome("a", OutcomeStatus.PURGED), outcome("c", OutcomeStatus.SKIPPED)]
        )
        first = source.next_pending(DOCUMENT, None, 10)
        assert first is not None
        assert first.ids == ("b",)

    def test_recording_twice_never_counts_twice(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
        source.register(DOCUMENT)
        source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.PURGED)])
        source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.ABSENT)])
        progress = source.progress(DOCUMENT)[0]
        assert (progress.purged, progress.absent, progress.pending, progress.total) == (1, 0, 2, 3)
        row = connection.execute(
            "SELECT status, reason, run_id, batch_number FROM outcome WHERE candidate_id = 'a'"
        ).fetchone()
        assert row == ("purged", "why", "run-1", 1)

    def test_related_target_waits_for_purged_or_absent(
        self, connection: psycopg.Connection, tmp_path: Path
    ) -> None:
        load(connection, tmp_path)
        source = PostgresCandidateSource(connection, LIST)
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
        assert first.ids == ("a", "c")
        assert [c.prerequisite for c in first.candidates] == [
            OutcomeStatus.PURGED,
            OutcomeStatus.ABSENT,
        ]
        assert source.next_pending(INFO, first.cursor, 10) is None

    def test_fingerprint_is_stable_for_the_list(self, connection: psycopg.Connection) -> None:
        assert PostgresCandidateSource(connection, LIST).fingerprint() == "postgresql:old-reports"

    def test_database_errors_become_unexpected_responses(
        self, connection: psycopg.Connection
    ) -> None:
        connection.execute("DROP TABLE outcome CASCADE")
        source = PostgresCandidateSource(connection, LIST)
        with pytest.raises(UnexpectedResponseError, match="postgresql"):
            source.next_pending(DOCUMENT, None, 1)
        with pytest.raises(UnexpectedResponseError, match="postgresql"):
            source.record_outcomes(DOCUMENT, [outcome("a", OutcomeStatus.PURGED)])
