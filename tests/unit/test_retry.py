"""Backoff policy, circuit breaker, and Retry-After parsing."""

from __future__ import annotations

from datetime import timedelta
from email.utils import format_datetime

import pytest

from app.database.models import utcnow
from app.reddit.errors import RedditCircuitOpen
from app.reddit.retry import CircuitBreaker, RetryPolicy, parse_retry_after


class TestRetryPolicy:
    def test_delay_grows_exponentially(self):
        policy = RetryPolicy(base=1.0, max_delay=100.0)
        # Full jitter is uniform in [0, exp], so compare the ceilings.
        samples = [max(policy.delay_for(attempt) for _ in range(50)) for attempt in range(4)]
        assert samples[0] < samples[3]

    def test_delay_is_capped(self):
        policy = RetryPolicy(base=1.0, max_delay=5.0)
        assert all(policy.delay_for(20) <= 5.0 for _ in range(100))

    def test_jitter_produces_varied_delays(self):
        # Identical delays would make several workers retry in lockstep.
        policy = RetryPolicy(base=10.0, max_delay=100.0)
        values = {policy.delay_for(3) for _ in range(50)}
        assert len(values) > 10

    def test_retry_after_overrides_backoff(self):
        policy = RetryPolicy(base=1.0, max_delay=60.0)
        assert policy.delay_for(0, retry_after=42.0) == 42.0

    def test_retry_after_is_still_bounded(self):
        policy = RetryPolicy(base=1.0, max_delay=10.0)
        assert policy.delay_for(0, retry_after=100_000) <= 50.0

    @pytest.mark.parametrize(
        "attempt,retryable,expected",
        [(0, True, True), (4, True, True), (5, True, False), (0, False, False)],
    )
    def test_should_retry_bounds_attempts(self, attempt, retryable, expected):
        assert RetryPolicy(max_retries=5).should_retry(attempt, retryable) is expected

    def test_zero_retries_means_no_retries(self):
        assert RetryPolicy(max_retries=0).should_retry(0, True) is False


class TestCircuitBreaker:
    def test_starts_closed(self):
        breaker = CircuitBreaker()
        assert breaker.state == "closed"
        breaker.check()  # does not raise

    def test_opens_at_the_threshold(self):
        breaker = CircuitBreaker(fail_threshold=3, reset_seconds=60)
        for _ in range(2):
            breaker.record_failure()
        breaker.check()  # still closed at 2 of 3
        breaker.record_failure()
        assert breaker.state == "open"
        with pytest.raises(RedditCircuitOpen):
            breaker.check()

    def test_success_resets_the_counter(self):
        breaker = CircuitBreaker(fail_threshold=3)
        breaker.record_failure()
        breaker.record_failure()
        breaker.record_success()
        breaker.record_failure()
        breaker.record_failure()
        breaker.check()  # would be open if failures accumulated across the success

    def test_half_opens_after_the_cooldown(self):
        breaker = CircuitBreaker(fail_threshold=1, reset_seconds=0.05)
        breaker.record_failure()
        assert breaker.state == "open"
        import time

        time.sleep(0.06)
        assert breaker.state == "half_open"
        breaker.check()  # allowed through to probe

    def test_error_message_names_the_wait(self):
        breaker = CircuitBreaker(fail_threshold=1, reset_seconds=30)
        breaker.record_failure()
        with pytest.raises(RedditCircuitOpen, match="retry in"):
            breaker.check()


class TestParseRetryAfter:
    def test_parses_delta_seconds(self):
        assert parse_retry_after("120") == 120.0

    def test_parses_http_date(self):
        future = utcnow() + timedelta(seconds=60)
        parsed = parse_retry_after(format_datetime(future))
        assert parsed is not None
        assert 55 <= parsed <= 65

    def test_past_http_date_clamps_to_zero(self):
        past = utcnow() - timedelta(seconds=60)
        assert parse_retry_after(format_datetime(past)) == 0.0

    @pytest.mark.parametrize("value", [None, "", "not a date", "!!!"])
    def test_unparseable_values_return_none(self, value):
        assert parse_retry_after(value) is None

    def test_negative_seconds_clamp_to_zero(self):
        assert parse_retry_after("-5") == 0.0
