import os
from pathlib import Path

import pytest

from cht_purge.adapters.csv_source import CandidateFileError, CsvCandidateSource
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.run import Partition


def write(tmp_path: Path, text: str, name: str = "candidates.csv") -> Path:
    path = tmp_path / name
    path.write_bytes(text.encode("utf-8"))
    return path


ROWS = "uuid,period\n" + "".join(f"id{i},2019\n" for i in range(7)) + "id7,2020\nid8,2020\n"


def source(path: Path, **options: object) -> CsvCandidateSource:
    return CsvCandidateSource(path, id_column="uuid", partition_column="period", **options)  # type: ignore[arg-type]


class TestPartitions:
    def test_partitions_in_file_order_with_sizes(self, tmp_path: Path) -> None:
        assert source(write(tmp_path, ROWS)).partitions() == (
            Partition("2019", 7),
            Partition("2020", 2),
        )

    def test_without_partition_column_everything_is_one_partition(self, tmp_path: Path) -> None:
        src = CsvCandidateSource(write(tmp_path, ROWS), id_column="uuid", partition_column=None)
        assert src.partitions() == (Partition("all", 9),)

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
        assert src.partitions() == (Partition("p", 3),)
        assert src.candidates("p", 1, 5) == ("b", "c")

    def test_quoted_values_and_other_delimiter(self, tmp_path: Path) -> None:
        path = write(tmp_path, 'period;uuid\n"p";"x;1"\n', name="c.tsv")
        src = CsvCandidateSource(path, id_column="uuid", partition_column="period", delimiter=";")
        assert src.candidates("p", 0, 1) == ("x;1",)

    def test_values_are_stripped(self, tmp_path: Path) -> None:
        src = source(write(tmp_path, "uuid,period\n  a , p \n"))
        assert src.partitions() == (Partition("p", 1),)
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
