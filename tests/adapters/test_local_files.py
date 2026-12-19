import gzip
import hashlib
from pathlib import Path

import pytest

from cht_purge.adapters.local_files import LocalCandidateFiles
from cht_purge.application.ports import CandidateFilesError
from cht_purge.domain.candidate_files import CandidateFile


@pytest.fixture
def export(tmp_path: Path) -> Path:
    for name, content in {
        "2019/b.json": b'{"id":"b"}\n',
        "2018/a.json": b'{"id":"a"}\n{"id":"a2"}\n',
        "2018/empty.json": b"",
        "2018/.hidden": b"x",
        ".cache/x.json": b"x",
        "2020/c.json.gz": gzip.compress(b'{"id":"c"}\n'),
    }.items():
        path = tmp_path / "export" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return tmp_path / "export"


def test_a_folder_lists_every_file_below_it_in_name_order(export: Path) -> None:
    files = LocalCandidateFiles().files(str(export))
    assert [Path(f.location).relative_to(export).as_posix() for f in files] == [
        "2018/a.json",
        "2018/empty.json",
        "2019/b.json",
        "2020/c.json.gz",
    ]
    first = files[0]
    assert first.size == 23
    assert (
        first.checksum
        == "sha256:" + hashlib.sha256((export / "2018/a.json").read_bytes()).hexdigest()
    )
    assert files[1].empty


def test_a_single_file(export: Path) -> None:
    (file,) = LocalCandidateFiles().files(str(export / "2019/b.json"))
    assert file.location == str(export / "2019/b.json")


def test_lines_are_read_as_they_come_and_decompressed(export: Path) -> None:
    files = LocalCandidateFiles()
    plain, compressed = (
        files.files(str(export / "2018/a.json"))[0],
        files.files(str(export / "2020"))[0],
    )
    with files.lines(plain) as lines:
        assert list(lines) == [b'{"id":"a"}\n', b'{"id":"a2"}\n']
    with files.lines(compressed) as lines:
        assert list(lines) == [b'{"id":"c"}\n']


def test_missing_location(tmp_path: Path) -> None:
    with pytest.raises(CandidateFilesError, match="no such file or folder"):
        LocalCandidateFiles().files(str(tmp_path / "none"))


def test_unreadable_or_corrupt_file(tmp_path: Path) -> None:
    bad = tmp_path / "bad.json.gz"
    bad.write_bytes(b"not gzip\n")
    files = LocalCandidateFiles()
    with (
        pytest.raises(CandidateFilesError, match=r"bad\.json\.gz"),
        files.lines(files.files(str(bad))[0]) as lines,
    ):
        list(lines)
    with (
        pytest.raises(CandidateFilesError, match="cannot read"),
        files.lines(CandidateFile(str(tmp_path / "gone.json"), 3, "sha256:x")) as lines,
    ):
        list(lines)
