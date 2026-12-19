import base64
import gzip
import hashlib
from typing import Any

import pytest

from cht_purge.adapters.cloud_storage import CloudStorageCandidateFiles, parse_location
from cht_purge.application.ports import CandidateFilesError
from cht_purge.domain.candidate_files import CandidateFile


def upload(bucket: Any, files: dict[str, bytes]) -> None:
    for name, content in files.items():
        bucket.blob(name).upload_from_string(content)


@pytest.mark.parametrize(
    ("location", "expected"),
    [
        ("gs://b/export/2018/", ("b", "export/2018/")),
        ("gs://b/export/2018/part-0.json", ("b", "export/2018/part-0.json")),
        ("gs://b", ("b", "")),
        ("gs://b/", ("b", "")),
    ],
)
def test_parse_location(location: str, expected: tuple[str, str]) -> None:
    assert parse_location(location) == expected


@pytest.mark.parametrize("location", ["s3://b/x", "gs://", "gs:///x", "/tmp/x"])
def test_reject_other_locations(location: str) -> None:
    with pytest.raises(CandidateFilesError, match="gs://bucket"):
        parse_location(location)


class TestOnTheEmulator:
    @pytest.fixture
    def export(self, bucket: Any) -> str:
        upload(
            bucket,
            {
                "export/2019/part-0.json": b'{"id":"c"}\n',
                "export/2018/part-1.json": b"",
                "export/2018/part-0.json": b'{"id":"a"}\n{"id":"b"}\n',
                "export/2020/part-0.json.gz": gzip.compress(b'{"id":"d"}\n'),
                "export-old/2017/part-0.json": b'{"id":"z"}\n',
            },
        )
        return f"gs://{bucket.name}"

    def test_a_prefix_lists_every_object_below_it_in_name_order(
        self, gcs_client: Any, export: str
    ) -> None:
        files = CloudStorageCandidateFiles(gcs_client).files(f"{export}/export")
        assert [f.location for f in files] == [
            f"{export}/export/2018/part-0.json",
            f"{export}/export/2018/part-1.json",
            f"{export}/export/2019/part-0.json",
            f"{export}/export/2020/part-0.json.gz",
        ]
        assert files[1].empty
        content = b'{"id":"a"}\n{"id":"b"}\n'
        assert files[0].size == len(content)
        md5 = base64.b64encode(hashlib.md5(content).digest()).decode()
        assert files[0].checksum == f"md5:{md5}"

    def test_a_trailing_slash_or_the_bucket_itself(self, gcs_client: Any, export: str) -> None:
        reader = CloudStorageCandidateFiles(gcs_client)
        assert len(reader.files(f"{export}/export/2018/")) == 2
        assert len(reader.files(export)) == 5

    def test_a_single_object(self, gcs_client: Any, export: str) -> None:
        (file,) = CloudStorageCandidateFiles(gcs_client).files(f"{export}/export/2019/part-0.json")
        assert file.location == f"{export}/export/2019/part-0.json"

    def test_lines_are_streamed_and_decompressed(self, gcs_client: Any, export: str) -> None:
        reader = CloudStorageCandidateFiles(gcs_client, chunk_size=256 * 1024)
        plain, _, _, compressed = reader.files(f"{export}/export/")
        with reader.lines(plain) as lines:
            assert list(lines) == [b'{"id":"a"}\n', b'{"id":"b"}\n']
        with reader.lines(compressed) as lines:
            assert list(lines) == [b'{"id":"d"}\n']

    def test_nothing_under_the_prefix(self, gcs_client: Any, export: str) -> None:
        assert CloudStorageCandidateFiles(gcs_client).files(f"{export}/none/") == []

    def test_missing_bucket(self, gcs_client: Any) -> None:
        with pytest.raises(CandidateFilesError, match="gs://no-such-bucket-x: cannot list"):
            CloudStorageCandidateFiles(gcs_client).files("gs://no-such-bucket-x/export/")

    def test_an_object_replaced_after_listing_is_not_read(
        self, gcs_client: Any, bucket: Any
    ) -> None:
        upload(bucket, {"a.json": b'{"id":"a"}\n'})
        reader = CloudStorageCandidateFiles(gcs_client)
        (file,) = reader.files(f"gs://{bucket.name}/a.json")
        upload(bucket, {"a.json": b'{"id":"changed"}\n'})
        with pytest.raises(CandidateFilesError, match=r"a\.json"), reader.lines(file) as lines:
            list(lines)

    def test_a_file_never_listed(self, gcs_client: Any, bucket: Any) -> None:
        reader = CloudStorageCandidateFiles(gcs_client)
        with (
            pytest.raises(CandidateFilesError, match="not listed"),
            reader.lines(CandidateFile(f"gs://{bucket.name}/x.json", 1, "md5:x")) as lines,
        ):
            list(lines)
