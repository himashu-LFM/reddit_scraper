"""Backoff policy and circuit breaker.

Bounded by construction: `max_retries` is finite, sleeps are capped at
`backoff_max`, and the breaker stops the client from hammering a degraded API.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass

from app.reddit.errors import RedditCircuitOpen


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 5
    base: float = 1.0
    max_delay: float = 60.0

    def delay_for(self, attempt: int, retry_after: float | None = None) -> float:
        """Exponential backoff with full jitter.

        Full jitter (uniform in [0, exp]) rather than fixed backoff: several
        workers that hit the same 503 must not retry in lockstep.

        An explicit Retry-After from Reddit always wins — that is the server
        telling us exactly how long to wait, and guessing shorter is a violation.
        """
        if retry_after is not None and retry_after > 0:
            return min(retry_after, self.max_delay * 5)
        exponential = min(self.base * (2 ** max(0, attempt)), self.max_delay)
        return random.uniform(0, exponential)  # noqa: S311 - jitter, not crypto

    def should_retry(self, attempt: int, retryable: bool) -> bool:
        return retryable and attempt < self.max_retries


class CircuitBreaker:
    """Trips after N consecutive failures; half-opens after a cooldown.

    Purpose is compliance as much as resilience: if Reddit is refusing us, the
    correct behavior is to stop sending traffic, not to keep trying.
    """

    def __init__(self, fail_threshold: int = 5, reset_seconds: float = 60.0) -> None:
        self.fail_threshold = fail_threshold
        self.reset_seconds = reset_seconds
        self._consecutive_failures = 0
        self._opened_at: float | None = None

    @property
    def state(self) -> str:
        if self._opened_at is None:
            return "closed"
        if time.monotonic() - self._opened_at >= self.reset_seconds:
            return "half_open"
        return "open"

    def check(self) -> None:
        state = self.state
        if state == "open":
            remaining = self.reset_seconds - (time.monotonic() - (self._opened_at or 0))
            raise RedditCircuitOpen(
                f"Reddit circuit breaker open after {self._consecutive_failures} "
                f"consecutive failures; retry in {remaining:.0f}s"
            )

    def record_success(self) -> None:
        self._consecutive_failures = 0
        self._opened_at = None

    def record_failure(self) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self.fail_threshold:
            self._opened_at = time.monotonic()

    def reset(self) -> None:
        self._consecutive_failures = 0
        self._opened_at = None


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After is either delta-seconds or an HTTP date."""
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        from email.utils import parsedate_to_datetime

        from app.database.models import utcnow

        when = parsedate_to_datetime(value)
        if when is None:
            return None
        return max(0.0, (when - utcnow()).total_seconds())
    except Exception:
        return None
