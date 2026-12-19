from collections.abc import Iterable

import pytest

from cht_purge.domain.candidate_files import (
    CandidateFields,
    CandidateFile,
    FileFormat,
    FileImport,
    ImportResult,
    ImportSummary,
    MalformedCandidateError,
    PartitionCount,
    read_candidates,
)
from cht_purge.domain.candidates import Candidate
from cht_purge.domain.identifiers import CandidateId

UUID_FIELDS = CandidateFields(id="uuid", form="form", partition="reported_year")


def lines(text: str) -> list[bytes]:
    return [line.encode() for line in text.splitlines(keepends=True)]


DEFAULT = CandidateFields()


def read(text: str, file_format: FileFormat, fields: CandidateFields = DEFAULT) -> list[Candidate]:
    return list(read_candidates(lines(text), file_format, fields, "gs://b/2018/part-1"))


def candidate(cid: str, partition: str, form: str | None = None) -> Candidate:
    return Candidate(CandidateId(cid), partition, form)


class TestFields:
    def test_default_to_the_csv_header(self) -> None:
        assert CandidateFields() == CandidateFields("id", "form", "partition")

    @pytest.mark.parametrize(
        ("id_field", "form", "partition"), [("", "f", "p"), ("i", "", "p"), ("i", "f", "i")]
    )
    def test_must_be_named_and_distinct(self, id_field: str, form: str, partition: str) -> None:
        with pytest.raises(ValueError, match="field"):
            CandidateFields(id_field, form, partition)


class TestFormat:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("a/b.csv", FileFormat.CSV),
            ("gs://b/2018/x.CSV.gz", FileFormat.CSV),
            ("x.jsonl", FileFormat.JSON_LINES),
            ("x.ndjson", FileFormat.JSON_LINES),
            ("x.json", FileFormat.JSON_LINES),
            ("x.json.gz", FileFormat.JSON_LINES),
            ("gs://b/2018/000000000000", None),
            ("x.txt", None),
        ],
    )
    def test_follows_the_extension(self, name: str, expected: FileFormat | None) -> None:
        assert FileFormat.of(name) is expected

    def test_file_knows_whether_it_is_empty_or_compressed(self) -> None:
        assert CandidateFile("gs://b/a.json", 0, "crc32c:AAAAAA==").empty
        assert not CandidateFile("a.json.gz", 10, "sha256:x").empty
        assert CandidateFile("a.json.gz", 10, "sha256:x").compressed
        with pytest.raises(ValueError, match="size"):
            CandidateFile("a.json", -1, "sha256:x")


class TestJsonLines:
    def test_reads_the_configured_fields_and_ignores_the_rest(self) -> None:
        text = (
            '{"uuid":"746f4a72","form":"home_visit",'
            '"reported":"2018-01-01 02:57:37.52 UTC","reported_year":"2018"}\n'
            '{"uuid":"8a1","form":"pregnancy","reported_year":2018}\n'
        )
        assert read(text, FileFormat.JSON_LINES, UUID_FIELDS) == [
            candidate("746f4a72", "2018", "home_visit"),
            candidate("8a1", "2018", "pregnancy"),
        ]

    def test_skips_blank_lines_and_accepts_a_missing_or_empty_form(self) -> None:
        text = '\n{"id":"a","partition":"2019"}\n  \n{"id":"b","form":null,"partition":"2019"}\n'
        text += '{"id":"c","form":"","partition":"2019"}'
        assert read(text, FileFormat.JSON_LINES) == [
            candidate("a", "2019"),
            candidate("b", "2019"),
            candidate("c", "2019"),
        ]

    @pytest.mark.parametrize(
        ("line", "reason"),
        [
            ('{"id":"a","partition":"2019"', "not valid JSON"),
            ('["a","2019"]', "not a JSON object"),
            ('{"partition":"2019"}', "no id"),
            ('{"id":"","partition":"2019"}', "empty id"),
            ('{"id":7,"partition":"2019"}', "id must be a string"),
            ('{"id":"a"}', "no partition"),
            ('{"id":"a","partition":""}', "empty partition"),
            ('{"id":"a","partition":2019.5}', "partition must be a string or an integer"),
            ('{"id":"a","partition":true}', "partition must be a string or an integer"),
            ('{"id":"a","form":3,"partition":"2019"}', "form must be a string"),
        ],
    )
    def test_a_malformed_line_names_the_file_and_line(self, line: str, reason: str) -> None:
        text = '{"id":"ok","partition":"2019"}\n' + line + "\n"
        with pytest.raises(MalformedCandidateError) as caught:
            list(read_candidates(lines(text), FileFormat.JSON_LINES, CandidateFields(), "f.jsonl"))
        assert caught.value.location == "f.jsonl"
        assert caught.value.line == 2
        assert reason in str(caught.value)
        assert str(caught.value).startswith("f.jsonl line 2: ")

    def test_invalid_utf8(self) -> None:
        raw = [b'{"id":"a","partition":"1"}\n', b'{"id":"\xff","partition":"1"}\n']
        with pytest.raises(MalformedCandidateError, match="line 2: not UTF-8"):
            list(read_candidates(raw, FileFormat.JSON_LINES, CandidateFields(), "f"))

    def test_a_byte_order_mark_is_ignored(self) -> None:
        raw = [b'\xef\xbb\xbf{"id":"a","partition":"2019"}\n']
        assert list(read_candidates(raw, FileFormat.JSON_LINES, CandidateFields(), "f")) == [
            candidate("a", "2019")
        ]


class TestCsv:
    def test_reads_the_header_columns_in_any_order(self) -> None:
        assert read("partition,id\n2019,a\n", FileFormat.CSV) == [candidate("a", "2019")]

    def test_empty_form_is_none_and_extra_columns_are_ignored(self) -> None:
        text = "uuid,reported,form,reported_year\na,x,,2018\nb,y,visit,2018\n"
        assert read(text, FileFormat.CSV, UUID_FIELDS) == [
            candidate("a", "2018"),
            candidate("b", "2018", "visit"),
        ]

    def test_quoted_values_may_span_lines(self) -> None:
        assert read('id,form,partition\na,"two\nlines",2019\nb,f,2019\n', FileFormat.CSV) == [
            candidate("a", "2019", "two\nlines"),
            candidate("b", "2019", "f"),
        ]

    @pytest.mark.parametrize(
        ("text", "line", "reason"),
        [
            ("uuid,partition\na,2019\n", 1, "header must name the columns id and partition"),
            ("id,form\na,f\n", 1, "header must name the columns id and partition"),
            ("id,id,partition\na,a,2019\n", 1, "more than once"),
            ("", 1, "no header"),
            ("id,partition\n,2019\n", 2, "empty id"),
            ("id,partition\na,2019\nb,\n", 3, "empty partition"),
            ("id,partition\na,2019,x\n", 2, "3 values, the header has 2"),
        ],
    )
    def test_malformed(self, text: str, line: int, reason: str) -> None:
        with pytest.raises(MalformedCandidateError) as caught:
            read(text, FileFormat.CSV)
        assert caught.value.line == line
        assert reason in str(caught.value)

    def test_blank_lines_are_skipped(self) -> None:
        assert read("id,partition\n\na,2019\n\n", FileFormat.CSV) == [candidate("a", "2019")]


def test_reading_is_lazy() -> None:
    def endless() -> Iterable[bytes]:
        while True:
            yield b'{"id":"a","partition":"1"}\n'

    reader = iter(read_candidates(endless(), FileFormat.JSON_LINES, CandidateFields(), "f"))
    assert next(reader) == candidate("a", "1")


def imported(location: str, *counts: PartitionCount, earlier: bool = False) -> FileImport:
    return FileImport(CandidateFile(location, 10, "md5:x"), 1, "0" * 64, counts, earlier)


class TestImportSummary:
    FILES = (
        imported("a", PartitionCount("2018", 3, 3, 0), earlier=True),
        imported("b", PartitionCount("2018", 2, 1, 1), PartitionCount("2019", 1, 1, 0)),
        imported("c", PartitionCount("2019", 4, 4, 0)),
    )

    def test_adds_up_files_and_partitions(self) -> None:
        summary = ImportSummary("gs://b/export/", self.FILES, listed=5, empty=2)
        assert [f.file.location for f in summary.loaded] == ["b", "c"]
        assert [f.file.location for f in summary.earlier] == ["a"]
        assert summary.partitions == (
            PartitionCount("2018", 5, 4, 1),
            PartitionCount("2019", 5, 5, 0),
        )
        assert (summary.rows, summary.new, summary.known) == (10, 9, 1)
        assert (summary.loaded_rows, summary.loaded_new, summary.loaded_known) == (7, 6, 1)
        assert summary.result is ImportResult.LOADED

    @pytest.mark.parametrize(
        ("expected", "result"), [(10, ImportResult.MATCHED), (11, ImportResult.MISMATCH)]
    )
    def test_compares_every_row_of_the_source_with_the_expected_total(
        self, expected: int, result: ImportResult
    ) -> None:
        summary = ImportSummary("s", self.FILES, listed=3, empty=0, expected_rows=expected)
        assert summary.result is result

    def test_a_failed_import_is_never_compared(self) -> None:
        summary = ImportSummary("s", self.FILES, 3, 0, expected_rows=10, failure="line 2: x")
        assert summary.result is ImportResult.FAILED

    def test_counts_must_be_consistent(self) -> None:
        with pytest.raises(ValueError, match="listed"):
            ImportSummary("s", self.FILES, listed=3, empty=1)
        with pytest.raises(ValueError, match="expected"):
            ImportSummary("s", (), listed=0, empty=0, expected_rows=-1)
