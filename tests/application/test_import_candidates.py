import json

import pytest

from cht_purge.adapters.memory import InMemoryCandidateFiles, InMemoryCandidateLoader
from cht_purge.application.ports import CandidateFilesError, CandidateImportRefusedError
from cht_purge.application.use_cases.import_candidates import ImportCandidates, ImportRequest
from cht_purge.domain.candidate_files import (
    CandidateFields,
    FileFormat,
    FileImport,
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
        self.reported: list[FileImport] = []

    def run(
        self,
        source: str = "gs://bucket/export/",
        *,
        fields: CandidateFields = FIELDS,
        file_format: FileFormat | None = None,
    ) -> tuple[FileImport, ...]:
        request = ImportRequest(LIST, source, fields, file_format)
        return self.use_case.execute(request, on_file=self.reported.append)


def test_loads_every_file_under_the_prefix_in_order() -> None:
    world = World()
    loaded = world.run()
    assert [f.file.location.rsplit("export/", 1)[1] for f in loaded] == [
        "2018/part-0.json",
        "2018/part-2.json",
        "2019/part-0.json",
    ]
    assert world.reported == list(loaded)
    assert sorted(world.loader.candidates[LIST]) == ["a", "b", "c", "d"]
    assert world.loader.candidates[LIST]["b"].partition == "2018"
    assert loaded[0].partitions == (PartitionCount("2018", 2, 2, 0),)
    assert loaded[0].sha256 == world.files.sha256("gs://bucket/export/2018/part-0.json")


def test_a_single_file() -> None:
    loaded = World().run("gs://bucket/export/2019/part-0.json")
    assert [f.rows for f in loaded] == [1]


def test_format_from_the_request_wins_over_the_extension() -> None:
    world = World({"data/000000000000": jsonl(("a", "visit", 2018))})
    with pytest.raises(CandidateFilesError, match="cannot tell the format of data/000000000000"):
        world.run("data")
    assert world.loader.candidates == {}
    assert world.run("data", file_format=FileFormat.JSON_LINES)[0].rows == 1


def test_csv_with_the_default_fields() -> None:
    world = World({"list.csv": b"id,form,partition\na,f,2019\n"})
    assert world.run("list.csv", fields=CandidateFields())[0].partitions == (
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
    loaded = world.run("gs://bucket/export/2018/part-0.json")
    assert loaded[0].rows == 2
    assert world.files.opened == ["gs://bucket/export/2018/part-0.json"] * 2
