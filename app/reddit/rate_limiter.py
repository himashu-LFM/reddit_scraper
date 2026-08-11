"""Centralized rate limiting. Every Reddit request passes through this.

Two mechanisms, deliberately both:
  * a token bucket that paces the *rate* (requests/minute), and
  * a semaphore that caps *concurrency*.

Concurrency alone cannot enforce a rate; a rate alone allows a burst of parallel
sockets. The bucket is the final authority — raising REDDIT_MAX_CONCURRENCY can
never make the client exceed the configured request rate.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field


class AsyncTokenBucket:
    def __init__(self, rate_per_minute: float, capacity: float | None = None) -> None:
        if rate_per_minute <= 0:
            raise ValueError("rate_per_minute must be > 0")
        self.rate = rate_per_minute / 60.0            # tokens per second
        self.capacity = capacity if capacity is not None else max(1.0, rate_per_minute / 6.0)
        self._tokens = self.capacity
        self._updated = time.monotonic()
        self._lock = asyncio.Lock()
        # Set when Reddit's headers say to slow down; overrides the configured rate.
        self._penalty_until: float = 0.0

    def _refill(self, now: float) -> None:
        elapsed = now - self._updated
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
            self._updated = now

    async def acquire(self, tokens: float = 1.0) -> float:
        """Block until `tokens` are available. Returns seconds spent waiting."""
        waited = 0.0
        while True:
            async with self._lock:
                now = time.monotonic()
                if now < self._penalty_until:
                    sleep_for = self._penalty_until - now
                else:
                    self._refill(now)
                    if self._tokens >= tokens:
                        self._tokens -= tokens
                        return waited
                    deficit = tokens - self._tokens
                    sleep_for = deficit / self.rate
            sleep_for = max(sleep_for, 0.01)
            await asyncio.sleep(sleep_for)
            waited += sleep_for

    async def penalize(self, seconds: float) -> None:
        """Stall every caller for `seconds` (used for Retry-After)."""
        async with self._lock:
            self._penalty_until = max(self._penalty_until, time.monotonic() + max(0.0, seconds))
            self._tokens = 0.0

    async def observe_headers(self, remaining: float | None, reset_seconds: float | None) -> None:
        """Adapt to Reddit's advertised budget.

        Reddit returns X-Ratelimit-Remaining / -Reset on OAuth responses. When the
        remaining budget will not cover the reset window at our current pace, we
        slow down *before* getting a 429 rather than after.
        """
        if remaining is None or reset_seconds is None or reset_seconds <= 0:
            return
        async with self._lock:
            if remaining <= 0:
                self._penalty_until = max(
                    self._penalty_until, time.monotonic() + reset_seconds
                )
                self._tokens = 0.0
            elif remaining < 10:
                # Stretch the few remaining calls across the rest of the window.
                safe_rate = remaining / reset_seconds
                if safe_rate < self.rate:
                    self._tokens = min(self._tokens, remaining)

    @property
    def available(self) -> float:
        self._refill(time.monotonic())
        return self._tokens


@dataclass
class RateLimitStats:
    requests: int = 0
    rate_limit_hits: int = 0
    total_wait_seconds: float = 0.0
    penalties: int = 0


@dataclass
class RateLimiter:
    """Bucket + semaphore, shared process-wide by the Reddit client."""

    requests_per_minute: float
    max_concurrency: int
    bucket: AsyncTokenBucket = field(init=False)
    semaphore: asyncio.Semaphore = field(init=False)
    stats: RateLimitStats = field(default_factory=RateLimitStats)

    def __post_init__(self) -> None:
        self.bucket = AsyncTokenBucket(self.requests_per_minute)
        self.semaphore = asyncio.Semaphore(self.max_concurrency)

    async def acquire(self) -> float:
        waited = await self.bucket.acquire()
        self.stats.requests += 1
        self.stats.total_wait_seconds += waited
        return waited

    async def note_rate_limited(self, retry_after: float | None) -> None:
        self.stats.rate_limit_hits += 1
        if retry_after and retry_after > 0:
            self.stats.penalties += 1
            await self.bucket.penalize(retry_after)

    async def note_headers(self, headers: dict) -> None:
        def _num(name: str) -> float | None:
            raw = headers.get(name) or headers.get(name.lower())
            if raw is None:
                return None
            try:
                return float(raw)
            except (TypeError, ValueError):
                return None

        await self.bucket.observe_headers(
            _num("x-ratelimit-remaining"), _num("x-ratelimit-reset")
        )
