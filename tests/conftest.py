"""Shared fixtures.

Integration tests need a real PostgreSQL (the schema uses JSONB, ARRAY, partial
indexes and ON CONFLICT ... RETURNING xmax — none of which SQLite emulates). They
skip cleanly when TEST_DATABASE_URL is not set; unit tests always run.
"""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

os.environ.setdefault("APP_ENV", "test")
os.environ.setdefault("REDDIT_CLIENT_ID", "test-client-id")
os.environ.setdefault("REDDIT_CLIENT_SECRET", "test-client-secret")
os.environ.setdefault("REDDIT_USER_AGENT", "test:reddit-scraper:v1.0.0 (by /u/tester)")
os.environ.setdefault("STORE_RAW_RESPONSES", "false")

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")

requires_db = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="set TEST_DATABASE_URL to a PostgreSQL instance to run integration tests",
)


def pytest_collection_modifyitems(config, items):
    """Benchmarks are opt-in.

    They ingest tens of thousands of rows and take minutes — fine when you ask
    for them, wrong on every push. A plain `pytest` (and therefore CI) must not
    silently run them; opt in with `-m benchmark` or RUN_BENCHMARKS=1.
    """
    requested = "benchmark" in (config.getoption("-m") or "")
    if requested or os.environ.get("RUN_BENCHMARKS"):
        return

    skip_benchmark = pytest.mark.skip(
        reason="benchmark: opt in with `-m benchmark` or RUN_BENCHMARKS=1"
    )
    for item in items:
        if "benchmark" in item.keywords:
            item.add_marker(skip_benchmark)


@pytest.fixture
def settings():
    from app.core.config import Settings

    return Settings(
        reddit_client_id="test-client-id",
        reddit_client_secret="test-client-secret",
        reddit_user_agent="test:reddit-scraper:v1.0.0 (by /u/tester)",
        reddit_max_retries=3,
        reddit_backoff_base=0.001,
        reddit_backoff_max=0.01,
        reddit_requests_per_minute=6000,
        batch_size=10,
        page_size=100,
        max_pages_per_listing=5,
        database_url=TEST_DATABASE_URL or "postgresql+asyncpg://x/x",
    )


@pytest.fixture
def token_provider(settings):
    """A provider that hands out a token without any network call."""
    import time

    from app.reddit.oauth import Token, TokenProvider

    provider = TokenProvider(settings)
    provider._token = Token(access_token="test-token", expires_at=time.monotonic() + 3600)
    return provider


@pytest.fixture
async def reddit_client(settings, token_provider):
    from app.reddit.client import RedditClient

    client = RedditClient(settings, token_provider=token_provider)
    yield client
    await client.aclose()


# ---------------------------------------------------------------------------
# Database fixtures (integration only)
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def db_url() -> str:
    if not TEST_DATABASE_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    return TEST_DATABASE_URL


@pytest.fixture
async def engine(db_url):
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.database.models import Base

    engine = create_async_engine(db_url, echo=False)
    async with engine.begin() as conn:
        # Full rebuild per test: correctness of dedup/checkpoint assertions
        # depends on starting from an empty, known schema.
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest.fixture
async def session(engine):
    from sqlalchemy.ext.asyncio import async_sessionmaker

    maker = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with maker() as session:
        yield session


@pytest.fixture
async def patched_sessions(engine, monkeypatch):
    """Point app.database.session at the test engine so pipeline code under test
    uses the test database rather than the configured one."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    import app.database.session as session_module

    maker = async_sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    monkeypatch.setattr(session_module, "_engine", engine)
    monkeypatch.setattr(session_module, "_sessionmaker", maker)
    yield maker
    monkeypatch.setattr(session_module, "_engine", None)
    monkeypatch.setattr(session_module, "_sessionmaker", None)


@pytest.fixture
async def sample_job(session):
    from app.database.models import IngestionJob, JobStatus, JobType

    job = IngestionJob(
        id=uuid.uuid4(),
        job_type=JobType.SUBREDDIT_INCREMENTAL,
        status=JobStatus.PENDING,
        subreddits=["technology"],
        idempotency_key=uuid.uuid4().hex,
    )
    session.add(job)
    await session.commit()
    return job
