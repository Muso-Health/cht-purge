"""The configuration of the test environment. The file is git-ignored, so these tests are skipped
where it does not exist."""

from pathlib import Path

import pytest

from cht_purge.cli.config import ConfigFile, load_config_file
from cht_purge.domain.compaction import CompactionAction, CompactionRule

TEST_CONFIG = Path(__file__).resolve().parents[2] / "config" / "test.yaml"


@pytest.fixture
def loaded() -> ConfigFile:
    if not TEST_CONFIG.exists():
        pytest.skip("config/test.yaml is not in this checkout")
    return load_config_file(TEST_CONFIG)


def test_every_target_waits_for_any_compaction_of_its_database(loaded: ConfigFile) -> None:
    for config in loaded.configs:
        policy = config.settings.compaction
        assert policy.index == CompactionRule(CompactionAction.WAIT, 3600)
        assert policy.database == CompactionRule(CompactionAction.WAIT, 3600)


def test_read_requests_are_retried_for_up_to_two_minutes(loaded: ConfigFile) -> None:
    for config in loaded.configs:
        assert config.instance.retries.max_attempts == 10
        assert config.instance.retries.max_wait_seconds == 120


def test_a_compaction_without_progress_for_ten_minutes_is_not_waited_for(
    loaded: ConfigFile,
) -> None:
    for config in loaded.configs:
        assert config.settings.compaction.stalled_after_seconds == 600
