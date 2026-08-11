"""Rate limiter: pacing, concurrency, and adaptive header handling."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.reddit.rate_limiter import AsyncTokenBucket, RateLimiter


class TestTokenBucket:
    async def test_allows_a_burst_up_to_capacity(self):
        bucket = AsyncTokenBucket(rate_per_minute=600, capacity=5)
        start = time.monotonic()
        for _ in range(5):
            await bucket.acquire()
        assert time.monotonic() - start < 0.1  # no throttling within capacity

    async def test_throttles_beyond_capacity(self):
        # 600/min = 10/s, so the 3rd token after a capacity of 2 must wait ~0.1s.
        bucket = AsyncTokenBucket(rate_per_minute=600, capacity=2)
        await bucket.acquire()
        await bucket.acquire()
        start = time.monotonic()
        await bucket.acquire()
        assert time.monotonic() - start >= 0.05

    async def test_refills_over_time(self):
        bucket = AsyncTokenBucket(rate_per_minute=6000, capacity=2)
        await bucket.acquire()
        await bucket.acquire()
        await asyncio.sleep(0.05)
        assert bucket.available > 0

    async def test_rejects_a_nonpositive_rate(self):
        with pytest.raises(ValueError):
            AsyncTokenBucket(rate_per_minute=0)

    async def test_penalty_stalls_every_caller(self):
        bucket = AsyncTokenBucket(rate_per_minute=60_000, capacity=100)
        await bucket.penalize(0.15)
        start = time.monotonic()
        await bucket.acquire()
        assert time.monotonic() - start >= 0.1

    async def test_penalties_take_the_longest_not_the_latest(self):
        bucket = AsyncTokenBucket(rate_per_minute=60_000, capacity=100)
        await bucket.penalize(0.2)
        await bucket.penalize(0.01)  # a shorter penalty must not shorten the wait
        start = time.monotonic()
        await bucket.acquire()
        assert time.monotonic() - start >= 0.15

    async def test_exhausted_budget_header_triggers_a_stall(self):
        bucket = AsyncTokenBucket(rate_per_minute=60_000, capacity=100)
        await bucket.observe_headers(remaining=0, reset_seconds=0.15)
        start = time.monotonic()
        await bucket.acquire()
        assert time.monotonic() - start >= 0.1

    async def test_low_remaining_budget_narrows_the_bucket(self):
        bucket = AsyncTokenBucket(rate_per_minute=60_000, capacity=1000)
        await bucket.acquire()
        await bucket.observe_headers(remaining=3, reset_seconds=60)
        # We must not be sitting on hundreds of tokens when Reddit says 3 remain.
        assert bucket.available <= 4

    async def test_missing_headers_are_ignored_safely(self):
        bucket = AsyncTokenBucket(rate_per_minute=6000)
        await bucket.observe_headers(None, None)
        await bucket.observe_headers(5, None)
        await bucket.acquire()  # still functional


class TestRateLimiter:
    async def test_semaphore_caps_concurrency(self):
        limiter = RateLimiter(requests_per_minute=60_000, max_concurrency=2)
        active = 0
        peak = 0

        async def worker():
            nonlocal active, peak
            async with limiter.semaphore:
                active += 1
                peak = max(peak, active)
                await asyncio.sleep(0.02)
                active -= 1

        await asyncio.gather(*(worker() for _ in range(8)))
        assert peak <= 2

    async def test_counts_requests_and_rate_limit_hits(self):
        limiter = RateLimiter(requests_per_minute=60_000, max_concurrency=4)
        await limiter.acquire()
        await limiter.acquire()
        await limiter.note_rate_limited(0.001)
        assert limiter.stats.requests == 2
        assert limiter.stats.rate_limit_hits == 1

    async def test_parses_header_values_defensively(self):
        limiter = RateLimiter(requests_per_minute=6000, max_concurrency=2)
        await limiter.note_headers({"x-ratelimit-remaining": "not-a-number",
                                    "x-ratelimit-reset": "60"})
        await limiter.note_headers({})  # absent headers are fine
        await limiter.acquire()

    async def test_rate_is_enforced_regardless_of_concurrency(self):
        """Concurrency can never exceed the configured request rate."""
        # 120/min = 2/s. Ten concurrent callers still cannot beat the bucket.
        limiter = RateLimiter(requests_per_minute=120, max_concurrency=10)
        limiter.bucket._tokens = 2  # start from a known, nearly empty bucket
        start = time.monotonic()
        await asyncio.gather(*(limiter.acquire() for _ in range(6)))
        elapsed = time.monotonic() - start
        # 4 tokens beyond the initial 2, at 2/s, is ~2s. Allow generous slack.
        assert elapsed >= 1.0
