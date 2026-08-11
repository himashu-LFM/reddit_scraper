"""Performance benchmark (§41).

Verifies the two claims that matter operationally:
  1. throughput — records/sec and DB inserts/sec at realistic batch sizes, and
  2. **bounded memory** — the pipeline must not grow with dataset size.

Run explicitly:

    pytest tests/integration/test_benchmark.py -m benchmark -s
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select

from app.database.models import Post
from app.database.repositories import content as content_repo
from app.ingestion.normalize import normalize_post
from tests.conftest import requires_db
from tests.fixtures import reddit_responses as fx

pytestmark = [requires_db, pytest.mark.benchmark]

# Override with BENCHMARK_POSTS=100000 for the full §41 run.
TOTAL_POSTS = int(os.environ.get("BENCHMARK_POSTS", "20000"))
BATCH = 500
BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def memory_mb() -> float | None:
    try:
        import psutil

        return psutil.Process().memory_info().rss / 1_048_576
    except ImportError:
        return None


def generate_batch(start: int, size: int) -> list[dict]:
    """Build normalized rows the same way ingestion does."""
    rows = []
    for i in range(start, start + size):
        payload = fx.make_post(
            f"bench{i:07d}",
            created_utc=fx.BASE_TS - i * 60,
            title=f"Benchmark post {i}",
            selftext="Lorem ipsum dolor sit amet. " * 20,
        )["data"]
        row = normalize_post(payload)
        if row:
            rows.append(row)
    return rows


async def test_ingest_throughput_and_bounded_memory(patched_sessions, capsys):
    """Stream N posts through normalize -> validate -> bulk upsert."""
    baseline = memory_mb()
    peak = baseline or 0.0
    inserted = 0
    normalize_seconds = 0.0
    db_seconds = 0.0

    wall_start = time.perf_counter()

    for start in range(0, TOTAL_POSTS, BATCH):
        size = min(BATCH, TOTAL_POSTS - start)

        t0 = time.perf_counter()
        rows = generate_batch(start, size)
        normalize_seconds += time.perf_counter() - t0

        t1 = time.perf_counter()
        async with patched_sessions() as session:
            result = await content_repo.upsert_posts(session, rows)
            await session.commit()
        db_seconds += time.perf_counter() - t1

        inserted += result.inserted
        current = memory_mb()
        if current:
            peak = max(peak, current)
        # Rows go out of scope each iteration: nothing accumulates across batches.
        del rows

    wall = time.perf_counter() - wall_start

    async with patched_sessions() as session:
        stored = (await session.execute(select(func.count(Post.id)))).scalar_one()

    growth = (peak - baseline) if baseline else None
    with capsys.disabled():
        print(f"""
Benchmark — {TOTAL_POSTS:,} posts, batch size {BATCH}
  wall clock          {wall:8.2f} s
  records/sec         {TOTAL_POSTS / wall:8.0f}
  db inserts/sec      {inserted / db_seconds:8.0f}
  normalize/sec       {TOTAL_POSTS / normalize_seconds:8.0f}
  time in database    {db_seconds:8.2f} s ({db_seconds / wall * 100:.0f}%)
  baseline memory     {baseline:8.1f} MB
  peak memory         {peak:8.1f} MB
  memory growth       {growth:8.1f} MB
  api requests        {TOTAL_POSTS // 100:8d}  (100 posts/listing request)
""")

    assert stored == TOTAL_POSTS
    assert inserted == TOTAL_POSTS

    # The real assertion: memory must not scale with dataset size. Batches are
    # bounded, so growth should stay well under a linear-accumulation figure.
    if growth is not None:
        assert growth < 300, f"memory grew {growth:.0f} MB — the pipeline is accumulating"


async def test_export_memory_is_bounded_by_chunk_size(patched_sessions, capsys):
    """A large export must stream, never materialize the result set."""
    rows = 20_000
    now = datetime.now(timezone.utc)
    for start in range(0, rows, BATCH):
        batch = [
            {
                "reddit_id": f"exp{i:07d}",
                "subreddit": "technology",
                "title": f"Post {i}",
                "selftext": "x" * 500,
                "created_utc": BASE - timedelta(minutes=i),
                "score": i,
                "first_seen_at": now,
                "last_seen_at": now,
            }
            for i in range(start, min(start + BATCH, rows))
        ]
        async with patched_sessions() as session:
            await content_repo.upsert_posts(session, batch)
            await session.commit()

    from app.services.export_service import stream_export

    baseline = memory_mb()
    peak = baseline or 0.0
    total_bytes = 0
    start_time = time.perf_counter()

    async with patched_sessions() as session:
        stmt = select(Post).order_by(Post.created_utc.desc())
        async for chunk in stream_export(session, stmt, "posts", "jsonl"):
            total_bytes += len(chunk)
            current = memory_mb()
            if current:
                peak = max(peak, current)

    elapsed = time.perf_counter() - start_time
    growth = (peak - baseline) if baseline else None

    with capsys.disabled():
        print(f"""
Export benchmark — {rows:,} rows -> JSONL
  bytes written       {total_bytes:,}
  elapsed             {elapsed:.2f} s
  rows/sec            {rows / elapsed:.0f}
  memory growth       {growth:.1f} MB
""")

    assert total_bytes > rows * 500  # every row really was written
    if growth is not None:
        # Materializing 20k rows with 500-byte bodies would cost far more.
        assert growth < 200, f"export grew {growth:.0f} MB — it is not streaming"
