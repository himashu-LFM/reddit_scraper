"""End-to-end ingestion against a mocked Reddit API and a real PostgreSQL.

This is where the cost claims are actually verified: incremental early-stop,
crash-resume without duplicates, and per-record error isolation.
"""

from __future__ import annotations

from datetime import datetime, timezone

import httpx
import pytest
import respx
from sqlalchemy import func, select

from app.database.models import Comment, IngestionError, Post
from app.database.repositories import checkpoints as ckpt_repo
from app.ingestion.pipeline import IngestionContext
from app.ingestion.posts import ingest_historical, ingest_incremental, ingest_search
from app.reddit.client import API_BASE, RedditClient
from tests.conftest import requires_db
from tests.fixtures import reddit_responses as fx

pytestmark = requires_db


@pytest.fixture
async def ctx(patched_sessions, sample_job, settings, token_provider):
    client = RedditClient(settings, token_provider=token_provider, job_id=sample_job.id)
    context = IngestionContext(
        job_id=sample_job.id, job=sample_job, client=client, settings=settings
    )
    yield context
    await client.aclose()


async def count(maker, model) -> int:
    async with maker() as session:
        return (await session.execute(select(func.count(model.id)))).scalar_one()


class TestIncrementalIngestion:
    @respx.mock
    async def test_collects_posts_and_writes_a_checkpoint(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(5, after=None))
        )
        await ingest_incremental(ctx, "technology")

        assert await count(patched_sessions, Post) == 5
        async with patched_sessions() as session:
            checkpoint = await ckpt_repo.get_checkpoint(session, ctx.job_id, "technology", "new")
        assert checkpoint is not None
        assert checkpoint.last_created_utc is not None
        assert checkpoint.items_done == 5

    @respx.mock
    async def test_second_run_fetches_nothing_new(self, ctx, patched_sessions):
        """The core cost guarantee: no re-downloading of known posts."""
        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(5, after=None))
        )
        await ingest_incremental(ctx, "technology")
        first_run_calls = route.call_count

        ctx.stats.reset()
        await ingest_incremental(ctx, "technology")

        assert await count(patched_sessions, Post) == 5      # nothing added
        # One request to check, then it stops — it does not walk the listing again.
        assert route.call_count == first_run_calls + 1

    @respx.mock
    async def test_early_stop_avoids_paginating_known_history(self, ctx, patched_sessions):
        """A page with nothing newer than the watermark ends pagination."""
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(
                200, json=fx.page_of_posts(3, 0, after="t3_more")
            )
        )
        await ingest_incremental(ctx, "technology")

        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3, 0, after="t3_more"))
        )
        route.reset()
        ctx.stats.reset()
        await ingest_incremental(ctx, "technology")
        # Without early-stop this would page until max_pages_per_listing.
        assert route.call_count == 1

    @respx.mock
    async def test_only_genuinely_new_posts_are_collected(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3, 0, after=None))
        )
        await ingest_incremental(ctx, "technology")
        assert await count(patched_sessions, Post) == 3

        # A newer post appears at the top of the listing.
        newer = fx.make_listing(
            [fx.make_post("brandnew", created_utc=fx.BASE_TS + 7200)]
            + fx.page_of_posts(3, 0)["data"]["children"],
            after=None,
        )
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=newer)
        )
        ctx.stats.reset()
        await ingest_incremental(ctx, "technology")

        assert await count(patched_sessions, Post) == 4
        async with patched_sessions() as session:
            stored = (
                await session.execute(select(Post).where(Post.reddit_id == "brandnew"))
            ).scalar_one()
        assert stored.title is not None

    @respx.mock
    async def test_max_items_is_respected(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(10, after="t3_more"))
        )
        await ingest_incremental(ctx, "technology", max_items=10)
        assert await count(patched_sessions, Post) == 10


class TestErrorIsolation:
    """§40 scenario 6 / §26: one bad record must not end the job."""

    @respx.mock
    async def test_malformed_records_are_logged_and_the_rest_are_stored(
        self, ctx, patched_sessions
    ):
        payload = fx.make_listing(
            [
                fx.make_post("good1"),
                fx.make_post("good2"),
                fx.MALFORMED_POST_NO_ID,
                fx.MALFORMED_POST_NO_TIME,
                fx.make_post("good3"),
                fx.make_post("good4"),
                fx.make_post("good5"),
            ],
            after=None,
        )
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=payload)
        )
        await ingest_incremental(ctx, "technology")

        assert await count(patched_sessions, Post) == 5   # the good ones landed
        async with patched_sessions() as session:
            errors = (
                await session.execute(
                    select(IngestionError).where(IngestionError.job_id == ctx.job_id)
                )
            ).scalars().all()
        assert len(errors) == 2
        assert all(e.error_type == "InvalidRecord" for e in errors)

    @respx.mock
    async def test_deleted_and_removed_posts_are_stored_with_flags(
        self, ctx, patched_sessions
    ):
        payload = fx.make_listing(
            [fx.DELETED_POST, fx.REMOVED_POST, fx.make_post("normal")], after=None
        )
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=payload)
        )
        await ingest_incremental(ctx, "technology")

        async with patched_sessions() as session:
            deleted = (
                await session.execute(select(Post).where(Post.reddit_id == "del001"))
            ).scalar_one()
            removed = (
                await session.execute(select(Post).where(Post.reddit_id == "rem001"))
            ).scalar_one()
        assert deleted.deleted is True
        assert removed.removed is True

    @respx.mock
    async def test_forbidden_subreddit_fails_without_crashing_the_process(self, ctx):
        respx.get(f"{API_BASE}/r/private/new").mock(return_value=httpx.Response(403))
        from app.reddit.errors import RedditForbidden

        with pytest.raises(RedditForbidden):
            await ingest_incremental(ctx, "private")

    @respx.mock
    async def test_api_requests_are_recorded(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(2, after=None))
        )
        await ingest_incremental(ctx, "technology")

        from app.database.models import ApiRequest

        async with patched_sessions() as session:
            rows = (await session.execute(select(ApiRequest))).scalars().all()
        assert len(rows) >= 1
        assert rows[0].endpoint.startswith("/r/technology")
        assert rows[0].status_code == 200


class TestCrashResume:
    """§40 scenario 3: worker crashes halfway -> resume, no duplicates."""

    @respx.mock
    async def test_resume_after_a_mid_job_failure_produces_no_duplicates(
        self, ctx, patched_sessions
    ):
        pages = [
            httpx.Response(200, json=fx.page_of_posts(3, 0, after="t3_page2")),
            httpx.Response(500),          # the "crash"
        ]
        respx.get(f"{API_BASE}/r/technology/new").mock(side_effect=pages)
        ctx.settings.reddit_max_retries = 0

        from app.reddit.errors import RedditServerError

        with pytest.raises(RedditServerError):
            await ingest_incremental(ctx, "technology")

        after_crash = await count(patched_sessions, Post)
        assert after_crash == 3          # page 1 was committed before the failure

        # Restart: the same posts are served again plus new ones.
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(6, 0, after=None))
        )
        ctx.stats.reset()
        ctx.client.breaker.reset()
        await ingest_incremental(ctx, "technology")

        # 6 distinct posts total — the 3 already stored were not duplicated.
        assert await count(patched_sessions, Post) == 6

    @respx.mock
    async def test_checkpoint_is_not_advanced_by_a_failed_page(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(return_value=httpx.Response(503))
        ctx.settings.reddit_max_retries = 0

        from app.reddit.errors import RedditServerError

        with pytest.raises(RedditServerError):
            await ingest_incremental(ctx, "technology")

        async with patched_sessions() as session:
            checkpoint = await ckpt_repo.get_checkpoint(session, ctx.job_id, "technology", "new")
        # Nothing succeeded, so there is no position to record.
        assert checkpoint is None or checkpoint.last_created_utc is None


class TestHistorical:
    """§32: be honest about what the Data API can and cannot reach."""

    @respx.mock
    async def test_reports_unavailable_history_when_the_listing_runs_out(
        self, ctx, patched_sessions
    ):
        # Listing exhausts after one page; posts only go back to BASE_TS.
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3, 0, after=None))
        )
        very_old = datetime(2015, 1, 1, tzinfo=timezone.utc)
        await ingest_historical(ctx, "technology", start_date=very_old, end_date=None)

        coverage = ctx.coverage["technology"]
        assert coverage["complete"] is False
        assert coverage["status"] == "historical_data_unavailable"
        assert "1000 items" in coverage["explanation"]
        assert any("historical_data_unavailable" in w for w in ctx.warnings)

    @respx.mock
    async def test_data_within_reach_is_still_collected(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3, 0, after=None))
        )
        await ingest_historical(
            ctx, "technology",
            start_date=datetime(2015, 1, 1, tzinfo=timezone.utc), end_date=None,
        )
        # Coverage is incomplete, but nothing reachable was discarded.
        assert await count(patched_sessions, Post) == 3

    @respx.mock
    async def test_complete_coverage_is_reported_when_the_range_is_reached(
        self, ctx, patched_sessions
    ):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3, 0, after=None))
        )
        recent = datetime(2025, 12, 31, tzinfo=timezone.utc)
        await ingest_historical(ctx, "technology", start_date=recent, end_date=None)
        assert ctx.coverage["technology"]["complete"] is True

    @respx.mock
    async def test_posts_outside_the_window_are_filtered_out(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(10, 0, after=None))
        )
        # page_of_posts walks backwards one hour per item.
        start = datetime.fromtimestamp(fx.BASE_TS - 3 * 3600, tz=timezone.utc)
        await ingest_historical(ctx, "technology", start_date=start, end_date=None)
        assert await count(patched_sessions, Post) == 4  # indices 0..3


class TestSearch:
    @respx.mock
    async def test_search_stores_posts_and_keyword_matches(self, ctx, patched_sessions):
        respx.get(f"{API_BASE}/r/programming/search").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3, subreddit="programming",
                                                                   after=None))
        )
        await ingest_search(ctx, "AI agents", subreddit="programming")

        from app.database.models import SearchMatch

        async with patched_sessions() as session:
            matches = (await session.execute(select(SearchMatch))).scalars().all()
        assert len(matches) == 3
        assert all(m.keyword == "AI agents" for m in matches)
        assert await count(patched_sessions, Post) == 3

    @respx.mock
    async def test_repeated_search_is_served_from_cache(self, ctx, patched_sessions):
        route = respx.get(f"{API_BASE}/r/programming/search").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(2, subreddit="programming",
                                                                   after=None))
        )
        await ingest_search(ctx, "MCP", subreddit="programming")
        calls_after_first = route.call_count

        await ingest_search(ctx, "MCP", subreddit="programming")
        # The TTL cache prevented a second identical search entirely.
        assert route.call_count == calls_after_first

    @respx.mock
    async def test_one_post_matching_two_keywords_is_stored_once(self, ctx, patched_sessions):
        payload = fx.make_listing([fx.make_post("shared", subreddit="programming")], after=None)
        respx.get(f"{API_BASE}/r/programming/search").mock(
            return_value=httpx.Response(200, json=payload)
        )
        await ingest_search(ctx, "keyword one", subreddit="programming")
        await ingest_search(ctx, "keyword two", subreddit="programming")

        from app.database.models import SearchMatch

        assert await count(patched_sessions, Post) == 1          # one post row
        async with patched_sessions() as session:
            matches = (await session.execute(select(SearchMatch))).scalars().all()
        assert len(matches) == 2                                  # two keyword links


class TestCommentIngestion:
    @respx.mock
    async def test_collects_comments_for_a_stored_post(self, ctx, patched_sessions):
        from app.database.repositories import content as content_repo
        from app.ingestion.comments import ingest_comments_for_posts

        async with patched_sessions() as session:
            await content_repo.upsert_posts(session, [{
                "reddit_id": "abc123", "subreddit": "technology", "num_comments": 3,
                "created_utc": datetime.fromtimestamp(fx.BASE_TS, tz=timezone.utc),
                "first_seen_at": datetime.now(timezone.utc),
                "last_seen_at": datetime.now(timezone.utc),
            }])
            await session.commit()

        tree = fx.make_comment_tree(
            fx.make_post("abc123"),
            [fx.make_comment("c1"), fx.make_comment("c2"), fx.make_comment("c3")],
        )
        respx.get(f"{API_BASE}/comments/abc123").mock(
            return_value=httpx.Response(200, json=tree)
        )
        await ingest_comments_for_posts(ctx, ["abc123"])

        assert await count(patched_sessions, Comment) == 3
        async with patched_sessions() as session:
            post = (
                await session.execute(select(Post).where(Post.reddit_id == "abc123"))
            ).scalar_one()
        assert post.comments_synced_at is not None
        assert post.comments_synced_count == 3

    @respx.mock
    async def test_a_404_on_one_post_does_not_stop_the_pass(self, ctx, patched_sessions):
        from app.database.repositories import content as content_repo
        from app.ingestion.comments import ingest_comments_for_posts

        now = datetime.now(timezone.utc)
        async with patched_sessions() as session:
            await content_repo.upsert_posts(session, [
                {"reddit_id": "gone01", "subreddit": "technology", "num_comments": 2,
                 "created_utc": now, "first_seen_at": now, "last_seen_at": now},
                {"reddit_id": "fine01", "subreddit": "technology", "num_comments": 2,
                 "created_utc": now, "first_seen_at": now, "last_seen_at": now},
            ])
            await session.commit()

        respx.get(f"{API_BASE}/comments/gone01").mock(return_value=httpx.Response(404))
        respx.get(f"{API_BASE}/comments/fine01").mock(
            return_value=httpx.Response(
                200, json=fx.make_comment_tree(fx.make_post("fine01"),
                                               [fx.make_comment("ok1", post_id="fine01")])
            )
        )
        await ingest_comments_for_posts(ctx, ["gone01", "fine01"])

        # The healthy post's comment landed despite the other one 404ing.
        assert await count(patched_sessions, Comment) == 1
