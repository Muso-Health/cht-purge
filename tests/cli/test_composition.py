import sys

import pytest

from cht_purge.adapters.local_files import LocalCandidateFiles
from cht_purge.cli import composition
from cht_purge.cli.config import ConfigError


def test_local_paths_are_read_from_disk() -> None:
    assert isinstance(composition.candidate_files("/data/export"), LocalCandidateFiles)
    assert isinstance(composition.candidate_files("export/2018"), LocalCandidateFiles)


def test_gs_locations_are_read_from_cloud_storage() -> None:
    pytest.importorskip("google.cloud.storage")
    from cht_purge.adapters.cloud_storage import CloudStorageCandidateFiles  # noqa: PLC0415

    assert isinstance(composition.candidate_files("gs://b/export/"), CloudStorageCandidateFiles)


def test_without_the_gcs_extra_the_error_says_what_to_install(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "cht_purge.adapters.cloud_storage", None)
    with pytest.raises(ConfigError, match=r"pip install 'cht-purge\[gcs\]'"):
        composition.candidate_files("gs://b/export/")
