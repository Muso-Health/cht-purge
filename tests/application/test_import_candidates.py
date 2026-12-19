import json

import pytest

from cht_purge.adapters.memory import InMemoryCandidateFiles, InMemoryCandidateLoader
from cht_purge.application.ports import (
    CandidateFilesError,
    CandidateImportBusyError,
    CandidateImportRefusedError,
)
from cht_purge.application.use_cases.import_candidates import ImportCandidates, ImportRequest
from cht_purge.domain.candidate_files import (
    CandidateFields,
    FileFormat,
    ImportResult,
    ImportSummary,
    MalformedCandidateError,
    PartitionCount,
)

LIST = "old-reports"
FIELDS = CandidateFields(id="uuid", form="form", partition="reported_year")


def jsonl(*rows: tuple[str, str, object]) -> bytes:
    return b"".join(
        (json.dumps({"uuid": cid, "form": form, "reported_year": year}) + "\n").encode()
        for cid, form, year in rows
    )


EXPORT = {
    "gs://bucket/export/2018/part-0.json": jsonl(("a", "visit", "2018"), ("b", "visit", 2018)),
    "gs://bucket/export/2018/part-1.json": b"",
    "gs://bucket/export/2018/part-2.json": jsonl(("c", "pregnancy", "2018")),
    "gs://bucket/export/2019/part-0.json": jsonl(("d", "visit", "2019")),
    "gs://bucket/other/2019/part-0.json": jsonl(("z", "visit", "2019")),
}


class World:
    def __init__(self, contents: dict[str, bytes] | None = None) -> None:
        self.files = InMemoryCandidateFiles(EXPORT if contents is None else contents)
        self.loader = InMemoryCandidateLoader()
        self.use_case = ImportCandidates(self.files, self.loader)
        self.reported: list[str] = []

    def run(
        self,
        source: str = "gs://bucket/export/",
        *,
        fields: CandidateFields = FIELDS,
        file_format: FileFormat | None = None,
        expected_rows: int | None = None,
    ) -> ImportSummary:
        request = ImportRequest(LIST, source, fields, file_format, expected_rows)
        return self.use_case.execute(
            request, on_file=lambda f: self.reported.append(f.file.location)
        )


def test_loads_every_file_under_the_prefix_in_order() -> None:
    world = World()
    loaded = world.run().loaded
    assert [f.file.location.rsplit("export/", 1)[1] for f in loaded] == [
        "2018/part-0.json",
        "2018/part-2.json",
        "2019/part-0.json",
    ]
    assert world.reported == [f.file.location for f in loaded]
    assert sorted(world.loader.candidates[LIST]) == ["a", "b", "c", "d"]
    assert world.loader.candidates[LIST]["b"].partition == "2018"
    assert loaded[0].partitions == (PartitionCount("2018", 2, 2, 0),)
    assert loaded[0].sha256 == world.files.sha256("gs://bucket/export/2018/part-0.json")


def test_a_single_file() -> None:
    summary = World().run("gs://bucket/export/2019/part-0.json")
    assert [f.rows for f in summary.files] == [1]


def test_format_from_the_request_wins_over_the_extension() -> None:
    world = World({"data/000000000000": jsonl(("a", "visit", 2018))})
    with pytest.raises(CandidateFilesError, match="cannot tell the format of data/000000000000"):
        world.run("data")
    assert world.loader.candidates == {}
    assert world.run("data", file_format=FileFormat.JSON_LINES).rows == 1


def test_csv_with_the_default_fields() -> None:
    world = World({"list.csv": b"id,form,partition\na,f,2019\n"})
    assert world.run("list.csv", fields=CandidateFields()).partitions == (
        PartitionCount("2019", 1, 1, 0),
    )


def test_nothing_at_the_location() -> None:
    with pytest.raises(CandidateFilesError, match="no candidate file at gs://bucket/none"):
        World().run("gs://bucket/none")


def test_a_malformed_line_fails_its_file_and_stops_the_import() -> None:
    contents = dict(EXPORT)
    contents["gs://bucket/export/2018/part-2.json"] += b"{oops\n"
    world = World(contents)
    with pytest.raises(MalformedCandidateError, match=r"2018/part-2.json line 2: not valid JSON"):
        world.run()
    assert sorted(world.loader.candidates[LIST]) == ["a", "b"]


def test_a_file_that_would_change_a_known_candidate_is_refused() -> None:
    world = World()
    world.run()
    world.files.contents["gs://bucket/export/2020/part-0.json"] = jsonl(("a", "visit", 2020))
    with pytest.raises(CandidateImportRefusedError, match="refusing to change"):
        world.run()
    assert world.loader.candidates[LIST]["a"].partition == "2018"


def test_a_retried_load_reads_the_file_again_from_the_start() -> None:
    world = World()
    world.loader.fail_first_attempts = 1
    summary = world.run("gs://bucket/export/2018/part-0.json")
    assert summary.rows == 2
    assert world.files.opened == ["gs://bucket/export/2018/part-0.json"] * 2


def test_empty_files_are_skipped_and_counted() -> None:
    world = World()
    summary = world.run()
    assert (summary.listed, summary.empty, len(summary.loaded)) == (4, 1, 3)
    assert "gs://bucket/export/2018/part-1.json" not in world.files.opened
    assert "gs://bucket/export/2018/part-1.json" not in world.reported


def test_a_rerun_skips_the_files_already_loaded() -> None:
    world = World()
    first = world.run()
    world.files.opened.clear()
    world.files.contents["gs://bucket/export/2020/part-0.json"] = jsonl(("e", "visit", 2020))
    second = world.run()
    assert [f.file.location for f in second.earlier] == [f.file.location for f in first.loaded]
    assert [f.file.location for f in second.loaded] == ["gs://bucket/export/2020/part-0.json"]
    assert world.files.opened == ["gs://bucket/export/2020/part-0.json"]
    assert second.rows == 5
    assert second.partitions[-1] == PartitionCount("2020", 1, 1, 0)


def test_a_changed_file_at_the_same_location_is_loaded_again() -> None:
    world = World()
    world.run()
    world.files.contents["gs://bucket/export/2019/part-0.json"] = jsonl(
        ("d", "visit", "2019"), ("f", "visit", "2019")
    )
    summary = world.run()
    assert [f.file.location for f in summary.loaded] == ["gs://bucket/export/2019/part-0.json"]
    assert summary.loaded[0].partitions == (PartitionCount("2019", 2, 1, 1),)


def test_an_interrupted_import_resumes_after_its_last_loaded_file() -> None:
    contents = dict(EXPORT)
    contents["gs://bucket/export/2019/part-0.json"] = b"{oops\n"
    world = World(contents)
    with pytest.raises(MalformedCandidateError):
        world.run()
    failed = world.loader.runs[-1]
    assert failed.result is ImportResult.FAILED
    assert failed.failure is not None
    assert "2019/part-0.json line 1" in failed.failure
    assert len(failed.files) == 2
    world.files.contents["gs://bucket/export/2019/part-0.json"] = jsonl(("d", "visit", 2019))
    world.files.opened.clear()
    resumed = world.run()
    assert world.files.opened == ["gs://bucket/export/2019/part-0.json"]
    assert (len(resumed.earlier), len(resumed.loaded), resumed.rows) == (2, 1, 4)


@pytest.mark.parametrize(
    ("expected", "result"), [(4, ImportResult.MATCHED), (5, ImportResult.MISMATCH)]
)
def test_expected_total_counts_every_row_of_the_source(expected: int, result: ImportResult) -> None:
    world = World()
    world.run("gs://bucket/export/2018/")
    summary = world.run(expected_rows=expected)
    assert summary.result is result
    assert world.loader.runs[-1] == summary


def test_every_import_is_recorded_even_when_nothing_is_new() -> None:
    world = World()
    world.run()
    world.run()
    assert [r.result for r in world.loader.runs] == [ImportResult.LOADED] * 2
    assert [len(r.loaded) for r in world.loader.runs] == [3, 0]


def test_one_import_at_a_time_per_list() -> None:
    world = World()
    world.loader.busy.add(LIST)
    with pytest.raises(CandidateImportBusyError, match=LIST):
        world.run()
    assert world.loader.runs == []
