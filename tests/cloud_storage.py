"""Fixtures for tests that need a Cloud Storage emulator (fake-gcs-server).

Set CHT_PURGE_TEST_GCS_URL (for example http://127.0.0.1:54443) to run them; each test works in a
bucket of its own. With CHT_PURGE_REQUIRE_GCS set, as in CI, a missing emulator fails instead of
skipping.
"""

import os
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

GCS_URL_ENV = "CHT_PURGE_TEST_GCS_URL"
REQUIRED_ENV = "CHT_PURGE_REQUIRE_GCS"

try:
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import storage

    HAVE_CLIENT = True
except ImportError:  # pragma: no cover - the gcs extra is not installed
    HAVE_CLIENT = False


def _unavailable(reason: str) -> None:
    if os.environ.get(REQUIRED_ENV):
        pytest.fail(f"{REQUIRED_ENV} is set but {reason}")
    pytest.skip(f"Cloud Storage tests skipped: {reason}")


@pytest.fixture
def gcs_client() -> Any:
    if not HAVE_CLIENT:
        _unavailable("google-cloud-storage is not installed (pip install -e '.[gcs]')")
    url = os.environ.get(GCS_URL_ENV)
    if not url:
        _unavailable(f"set {GCS_URL_ENV} to a Cloud Storage emulator (make gcs-up)")
    return storage.Client(
        project="test",
        credentials=AnonymousCredentials(),  # type: ignore[no-untyped-call]
        client_options={"api_endpoint": url},
    )


@pytest.fixture
def bucket(gcs_client: Any) -> Iterator[Any]:
    try:
        created = gcs_client.create_bucket(f"test-{uuid.uuid4().hex[:12]}")
    except Exception as error:
        _unavailable(f"the emulator at {os.environ.get(GCS_URL_ENV)} is unreachable: {error}")
    yield created
    for blob in gcs_client.list_blobs(created.name):
        blob.delete()
    created.delete()
