import os
from pathlib import Path

import pytest

from cht_purge.adapters.csv_source import CandidateFileError, CsvCandidateSource
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.targets import Target
from tests.domain.builders import record


def write(tmp_path: Path, text: str, name: str = "candidates.csv") -> Path:
    path = tmp_path / name
    path.write_bytes(text.encode("utf-8"))
    return path


ROWS = "uuid,period\n" + "".join(f"id{i},2019\n" for i in range(7)) + "id7,2020\nid8,2020\n"


def source(path: Path, **options: object) -> CsvCandidateSource:
    return CsvCandidateSource(path, id_column="uuid", partition_column="period", **options)  # type: ignore[arg-type]


class TestPartitions:
    def test_partitions_with_sizes(self, tmp_path: Path) -> None:
        assert source(write(tmp_path, ROWS)).sizes() == {"2019": 7, "2020": 2}

    def test_partitions_are_handed_out_in_partition_order(self, tmp_path: Path) -> None:
        src = source(write(tmp_path, "uuid,period\nb,2020\na,2019\n"))
        first = src.next_pending(DOCUMENT, None, 5)
        assert first is not None
        assert (first.partition, first.ids) == ("2019", ("a",))
        second = src.next_pending(DOCUMENT, first.cursor, 5)
        assert second is not None
        assert second.partition == "2020"
        assert src.next_pending(DOCUMENT, second.cursor, 5) is None

    def test_without_partition_column_everything_is_one_partition(self, tmp_path: Path) -> None:
        src = CsvCandidateSource(write(tmp_path, ROWS), id_column="uuid", partition_column=None)
        assert src.sizes() == {"all": 9}

    def test_partitions_must_be_contiguous(self, tmp_path: Path) -> None:
        path = write(tmp_path, "uuid,period\na,2019\nb,2020\nc,2019\n")
        with pytest.raises(CandidateFileError, match=r"line 4.*'2019'.*contiguous"):
            source(path)


class TestCandidates:
    @pytest.mark.parametrize(
        ("offset", "limit", "expected"),
        [
            (0, 2, ("id0", "id1")),
            (2, 3, ("id2", "id3", "id4")),
            (5, 10, ("id5", "id6")),
            (6, 1, ("id6",)),
            (7, 5, ()),
        ],
    )
    def test_slices_within_a_partition(
        self, tmp_path: Path, offset: int, limit: int, expected: tuple[str, ...]
    ) -> None:
        src = source(write(tmp_path, ROWS), index_stride=3)
        assert src.candidates("2019", offset, limit) == expected

    def test_second_partition(self, tmp_path: Path) -> None:
        src = source(write(tmp_path, ROWS), index_stride=3)
        assert src.candidates("2020", 1, 5) == ("id8",)

    def test_unknown_partition_is_empty(self, tmp_path: Path) -> None:
        assert source(write(tmp_path, ROWS)).candidates("1999", 0, 5) == ()

    def test_blank_lines_windows_newlines_and_bom(self, tmp_path: Path) -> None:
        path = write(tmp_path, "\ufeffuuid,period\r\na,p\r\n\r\nb,p\r\n\nc,p")
        src = source(path, index_stride=1)
        assert src.sizes() == {"p": 3}
        assert src.candidates("p", 1, 5) == ("b", "c")

    def test_quoted_values_and_other_delimiter(self, tmp_path: Path) -> None:
        path = write(tmp_path, 'period;uuid\n"p";"x;1"\n', name="c.tsv")
        src = CsvCandidateSource(path, id_column="uuid", partition_column="period", delimiter=";")
        assert src.candidates("p", 0, 1) == ("x;1",)

    def test_values_are_stripped(self, tmp_path: Path) -> None:
        src = source(write(tmp_path, "uuid,period\n  a , p \n"))
        assert src.sizes() == {"p": 1}
        assert src.candidates("p", 0, 1) == ("a",)


class TestValidation:
    def test_missing_id_column(self, tmp_path: Path) -> None:
        with pytest.raises(CandidateFileError, match="column 'uuid'"):
            source(write(tmp_path, "id,period\na,p\n"))

    def test_missing_partition_column(self, tmp_path: Path) -> None:
        with pytest.raises(CandidateFileError, match="column 'period'"):
            source(write(tmp_path, "uuid\na\n"))

    def test_empty_id(self, tmp_path: Path) -> None:
        with pytest.raises(CandidateFileError, match="line 3: empty 'uuid'"):
            source(write(tmp_path, "uuid,period\na,p\n,p\n"))

    def test_wrong_field_count(self, tmp_path: Path) -> None:
        with pytest.raises(CandidateFileError, match="line 2: expected 2 fields"):
            source(write(tmp_path, "uuid,period\na,p,extra\n"))

    def test_non_utf8_line(self, tmp_path: Path) -> None:
        path = tmp_path / "c.csv"
        path.write_bytes(b"uuid,period\na,p\n\xff\xfe,p\n")
        with pytest.raises(CandidateFileError, match="line 3: not UTF-8"):
            source(path)

    def test_missing_file(self, tmp_path: Path) -> None:
        with pytest.raises(CandidateFileError, match="cannot read"):
            source(tmp_path / "none.csv")

    def test_empty_file(self, tmp_path: Path) -> None:
        with pytest.raises(CandidateFileError, match="header"):
            source(write(tmp_path, ""))


class TestFingerprint:
    def test_stable_for_same_content_and_settings(self, tmp_path: Path) -> None:
        path = write(tmp_path, ROWS)
        assert source(path).fingerprint() == source(path).fingerprint()
        assert source(path).fingerprint().startswith("sha256:")

    def test_changes_with_content(self, tmp_path: Path) -> None:
        before = source(write(tmp_path, ROWS)).fingerprint()
        after = source(write(tmp_path, ROWS + "id9,2020\n")).fingerprint()
        assert before != after

    def test_changes_with_column_settings(self, tmp_path: Path) -> None:
        path = write(tmp_path, ROWS)
        unpartitioned = CsvCandidateSource(path, id_column="uuid", partition_column=None)
        assert unpartitioned.fingerprint() != source(path).fingerprint()

    def test_file_changed_after_loading_is_refused(self, tmp_path: Path) -> None:
        path = write(tmp_path, ROWS)
        src = source(path)
        path.write_bytes((ROWS + "id9,2020\n").encode())
        os.utime(path, (1, 1))
        with pytest.raises(UnexpectedResponseError, match="changed"):
            src.candidates("2019", 0, 1)


DOCUMENT = Target("document", "medic", DocumentIdTemplate("{candidate_id}"))


class TestCandidateSourcePort:
    def test_hands_out_one_partition_at_a_time(self, tmp_path: Path) -> None:
        src = source(write(tmp_path, ROWS), index_stride=3)
        first = src.next_pending(DOCUMENT, None, 5)
        assert first is not None
        assert (first.partition, first.ids, first.offset) == (
            "2019",
            ("id0", "id1", "id2", "id3", "id4"),
            0,
        )
        second = src.next_pending(DOCUMENT, first.cursor, 5)
        assert second is not None
        assert (second.partition, second.ids) == ("2019", ("id5", "id6"))
        third = src.next_pending(DOCUMENT, second.cursor, 5)
        assert third is not None
        assert (third.partition, third.ids) == ("2020", ("id7", "id8"))
        assert src.next_pending(DOCUMENT, third.cursor, 5) is None

    def test_starts_after_executed_batches(self, tmp_path: Path) -> None:
        records = [
            record(partition="2019", consumed=7),
            record(partition="2020", number=2, consumed=1),
        ]
        src = source(write(tmp_path, ROWS), records=lambda: records)
        first = src.next_pending(DOCUMENT, None, 5)
        assert first is not None
        assert (first.partition, first.ids, first.offset) == ("2020", ("id8",), 1)

    def test_progress_from_records(self, tmp_path: Path) -> None:
        records = [record(partition="2019", consumed=2, purged=2)]
        src = source(write(tmp_path, ROWS), records=lambda: records)
        p2019, p2020 = src.progress(DOCUMENT)
        assert (p2019.purged, p2019.pending, p2020.pending) == (2, 5, 2)

    def test_refuses_targets_with_prerequisite(self, tmp_path: Path) -> None:
        info = Target(
            "info", "medic", DocumentIdTemplate("{candidate_id}-info"), requires="document"
        )
        with pytest.raises(ValueError, match="prerequisite"):
            source(write(tmp_path, ROWS)).next_pending(info, None, 5)
