import pytest

from cht_purge.domain.retry import NO_RETRY, Retry, RetryPolicy, RetryTally


class TestRetryPolicy:
    def test_waits_double_from_the_first_delay(self) -> None:
        policy = RetryPolicy(max_attempts=4, max_wait_seconds=60, first_delay_seconds=0.5)
        assert policy.delay_before(2, waited=0) == 0.5
        assert policy.delay_before(3, waited=0.5) == 1.0
        assert policy.delay_before(4, waited=1.5) == 2.0

    def test_no_attempt_beyond_the_maximum(self) -> None:
        policy = RetryPolicy(max_attempts=3, max_wait_seconds=60, first_delay_seconds=0.5)
        assert policy.delay_before(4, waited=1.5) is None

    def test_the_total_wait_is_bounded(self) -> None:
        policy = RetryPolicy(max_attempts=10, max_wait_seconds=2.0, first_delay_seconds=1.0)
        assert policy.delay_before(2, waited=0) == 1.0
        assert policy.delay_before(3, waited=1.0) == 1.0
        assert policy.delay_before(4, waited=2.0) is None

    def test_one_attempt_means_no_retry(self) -> None:
        assert NO_RETRY.delay_before(2, waited=0) is None

    @pytest.mark.parametrize(
        "values",
        [
            {"max_attempts": 0},
            {"max_wait_seconds": -1},
            {"first_delay_seconds": -0.1},
        ],
    )
    def test_rejects_invalid_values(self, values: dict[str, float]) -> None:
        with pytest.raises(ValueError, match="must"):
            RetryPolicy(**values)  # type: ignore[arg-type]


class TestRetryTally:
    def test_counts_retries_per_operation(self) -> None:
        tally = RetryTally.of(
            (
                Retry("GET /medic/a", 1, "HTTP 503", 0.5),
                Retry("GET /medic/a", 2, "HTTP 503", 1.0),
                Retry("GET /_membership", 1, "timeout", 0.5),
            )
        )
        assert tally.count == 3
        assert tally.wait_seconds == 2.0
        assert tally + RetryTally.of((Retry("x", 1, "y", 0.25),)) == RetryTally(4, 2.25)

    def test_empty(self) -> None:
        assert RetryTally.of(()) == RetryTally(0, 0.0)
