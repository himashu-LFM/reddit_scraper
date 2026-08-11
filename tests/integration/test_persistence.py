"""Deduplication, checkpointing and retention against a real PostgreSQL.

These cover §40 scenarios 3, 4 and 5. They need Postgres because the guarantees
under test are Postgres guarantees: ON CONFLICT ... RETURNING xmax, JSONB, ARRAY,
partial indexes and FOR UPDATE SKIP LOCKED.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select

from app.database.models import (
    Comment,
    IngestionCheckpoint,
    IngestionJob,
    JobStatus,
    JobType,
    Post,
)
from app.database.repositories import checkpoints as ckpt_repo
from app.database.repositories import content as content_repo
from app.database.repositories import jobs as job_repo
from app.database.repositories import observability as obs_repo
from tests.conftest import requires_db

pytestmark = requires_db

BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def post_row(reddit_id: str, **overrides) -> dict:
    row = {
        "reddit_id": reddit_id,
        "name": f"t3_{reddit_id}",
        "subreddit": "technology",
        "author": "someone",
        "title": f"Title {reddit_id}",
        "selftext": "Body",
        "created_utc": BASE,
        "score": 10,
        "num_comments": 3,
        "deleted": False,
        "removed": False,
        "first_seen_at": BASE,
        "last_seen_at": BASE,
    }
    row.update(overrides)
    return row


def comment_row(reddit_id: str, post_id: str = "p1", **overrides) -> dict:
    row = {
        "reddit_id": reddit_id,
        "name": f"t1_{reddit_id}",
        "post_id": post_id,
        "parent_id": f"t3_{post_id}",
        "subreddit": "technology",
        "author": "commenter",
        "body": "A comment",
        "created_utc": BASE,
        "score": 1,
        "deleted": False,
        "removed": False,
        "first_seen_at": BASE,
        "last_seen_at": BASE,
    }
    row.update(overrides)
    return row


class TestDeduplication:
    """§40 scenario 5: a duplicate post must not create a duplicate row."""

    async def test_upsert_reports_inserts_then_updates(self, session):
        first = await content_repo.upsert_posts(session, [post_row("p1"), post_row("p2")])
        assert (first.inserted, first.updated) == (2, 0)

        second = await content_repo.upsert_posts(session, [post_row("p1"), post_row("p3")])
        assert (second.inserted, second.updated) == (1, 1)
        await session.commit()

        total = (await session.execute(select(func.count(Post.id)))).scalar_one()
        assert total == 3

    async def test_running_the_same_batch_twice_is_idempotent(self, session):
        batch = [post_row(f"p{i}") for i in range(50)]
        await content_repo.upsert_posts(session, batch)
        await content_repo.upsert_posts(session, batch)
        await content_repo.upsert_posts(session, batch)
        await session.commit()
        assert (await session.execute(select(func.count(Post.id)))).scalar_one() == 50

    async def test_duplicates_within_one_batch_are_collapsed(self, session):
        # Postgres refuses to update the same row twice in one ON CONFLICT statement.
        result = await content_repo.upsert_posts(
            session, [post_row("dup", score=1), post_row("dup", score=2)]
        )
        await session.commit()
        assert result.inserted == 1
        stored = (await session.execute(select(Post).where(Post.reddit_id == "dup"))).scalar_one()
        assert stored.score == 2  # last write wins

    async def test_upsert_updates_mutable_fields(self, session):
        await content_repo.upsert_posts(session, [post_row("p1", score=10)])
        await content_repo.upsert_posts(session, [post_row("p1", score=999, num_comments=42)])
        await session.commit()
        stored = (await session.execute(select(Post).where(Post.reddit_id == "p1"))).scalar_one()
        assert stored.score == 999
        assert stored.num_comments == 42

    async def test_first_seen_at_is_never_overwritten(self, session):
        await content_repo.upsert_posts(session, [post_row("p1", first_seen_at=BASE)])
        later = BASE + timedelta(days=5)
        await content_repo.upsert_posts(
            session, [post_row("p1", first_seen_at=later, last_seen_at=later)]
        )
        await session.commit()
        stored = (await session.execute(select(Post).where(Post.reddit_id == "p1"))).scalar_one()
        assert stored.first_seen_at == BASE      # original observation preserved
        assert stored.last_seen_at == later

    async def test_tombstone_does_not_erase_stored_content(self, session):
        """Reddit blanks selftext on removal; we must not lose what we collected."""
        await content_repo.upsert_posts(session, [post_row("p1", selftext="Real content")])
        await content_repo.upsert_posts(
            session, [post_row("p1", selftext="[removed]", removed=True)]
        )
        await session.commit()
        stored = (await session.execute(select(Post).where(Post.reddit_id == "p1"))).scalar_one()
        assert stored.selftext == "Real content"
        assert stored.removed is True            # state change is still recorded

    async def test_comments_are_deduplicated_independently(self, session):
        first = await content_repo.upsert_comments(
            session, [comment_row("c1"), comment_row("c2")]
        )
        assert first.inserted == 2
        second = await content_repo.upsert_comments(
            session, [comment_row("c1"), comment_row("c3")]
        )
        assert (second.inserted, second.updated) == (1, 1)
        await session.commit()
        assert (await session.execute(select(func.count(Comment.id)))).scalar_one() == 3

    async def test_reprocessing_a_post_does_not_duplicate_its_comments(self, session):
        comments = [comment_row(f"c{i}") for i in range(20)]
        for _ in range(3):
            await content_repo.upsert_comments(session, comments)
        await session.commit()
        assert (await session.execute(select(func.count(Comment.id)))).scalar_one() == 20

    async def test_comment_tombstone_does_not_erase_the_body(self, session):
        await content_repo.upsert_comments(session, [comment_row("c1", body="Real words")])
        await content_repo.upsert_comments(
            session, [comment_row("c1", body="[deleted]", deleted=True)]
        )
        await session.commit()
        stored = (
            await session.execute(select(Comment).where(Comment.reddit_id == "c1"))
        ).scalar_one()
        assert stored.body == "Real words"
        assert stored.deleted is True

    async def test_empty_batch_is_a_no_op(self, session):
        assert (await content_repo.upsert_posts(session, [])).total == 0
        assert (await content_repo.upsert_comments(session, [])).total == 0

    async def test_authors_are_tracked_without_duplicates(self, session):
        await content_repo.touch_authors(session, ["alice", "bob", "alice"])
        await content_repo.touch_authors(session, ["alice", "carol"])
        await session.commit()
        from app.database.models import Author

        names = (await session.execute(select(Author.username))).scalars().all()
        assert sorted(names) == ["alice", "bob", "carol"]

    async def test_deleted_placeholder_is_not_stored_as_an_author(self, session):
        await content_repo.touch_authors(session, ["[deleted]", "[removed]", "real"])
        await session.commit()
        from app.database.models import Author

        names = (await session.execute(select(Author.username))).scalars().all()
        assert names == ["real"]

    async def test_null_byte_in_jsonb_is_sanitized(self, session):
        # Postgres rejects  inside jsonb; the sanitizer must strip it.
        await obs_repo.cache_set(session, "k", {"text": "a\x00b"}, 60)
        await session.commit()
        assert await obs_repo.cache_get(session, "k") == {"text": "ab"}


class TestCheckpoints:
    """§40 scenario 3: resume from checkpoint, no duplicates."""

    async def test_checkpoint_round_trips(self, session, sample_job):
        await ckpt_repo.save_checkpoint(
            session, sample_job.id, "technology",
            last_post_id="p1", last_created_utc=BASE, cursor="t3_p1", items_done=10,
        )
        await session.commit()
        checkpoint = await ckpt_repo.get_checkpoint(session, sample_job.id, "technology")
        assert checkpoint.last_post_id == "p1"
        assert checkpoint.cursor == "t3_p1"
        assert checkpoint.items_done == 10

    async def test_watermark_only_moves_forward(self, session, sample_job):
        """A non-chronological listing (top/hot) must not rewind the watermark."""
        newer = BASE + timedelta(days=10)
        await ckpt_repo.save_checkpoint(
            session, sample_job.id, "technology", last_post_id="new", last_created_utc=newer
        )
        await ckpt_repo.save_checkpoint(
            session, sample_job.id, "technology", last_post_id="old", last_created_utc=BASE
        )
        await session.commit()
        checkpoint = await ckpt_repo.get_checkpoint(session, sample_job.id, "technology")
        assert checkpoint.last_created_utc == newer
        assert checkpoint.last_post_id == "new"

    async def test_scopes_are_tracked_separately(self, session, sample_job):
        await ckpt_repo.save_checkpoint(
            session, sample_job.id, "technology", scope="new", last_created_utc=BASE
        )
        await ckpt_repo.save_checkpoint(
            session, sample_job.id, "technology", scope="top:all",
            last_created_utc=BASE + timedelta(days=1),
        )
        await session.commit()
        assert (await ckpt_repo.get_checkpoint(
            session, sample_job.id, "technology", "new"
        )).last_created_utc == BASE
        assert len(await ckpt_repo.list_checkpoints(session, sample_job.id)) == 2

    async def test_cross_job_position_lookup(self, session, sample_job):
        """A new job inherits the position an earlier job already reached."""
        await ckpt_repo.save_checkpoint(
            session, sample_job.id, "technology", last_post_id="p9", last_created_utc=BASE
        )
        await session.commit()
        post_id, created = await ckpt_repo.latest_position_for_subreddit(session, "technology")
        assert post_id == "p9"
        assert created == BASE

    async def test_unique_constraint_prevents_duplicate_checkpoints(self, session, sample_job):
        for _ in range(5):
            await ckpt_repo.save_checkpoint(
                session, sample_job.id, "technology", last_created_utc=BASE
            )
        await session.commit()
        count = (
            await session.execute(
                select(func.count(IngestionCheckpoint.id)).where(
                    IngestionCheckpoint.job_id == sample_job.id
                )
            )
        ).scalar_one()
        assert count == 1

    async def test_seeding_from_existing_posts(self, session):
        await content_repo.upsert_posts(
            session,
            [
                post_row("old", created_utc=BASE),
                post_row("new", created_utc=BASE + timedelta(days=3)),
            ],
        )
        await session.commit()
        result = await content_repo.newest_post_for_subreddit(session, "TECHNOLOGY")
        assert result[0] == "new"  # case-insensitive match


class TestTransactionalSafety:
    """§40 scenario 4: a database failure must not advance the checkpoint."""

    async def test_failed_transaction_rolls_back_rows_and_checkpoint_together(
        self, engine, sample_job
    ):
        from sqlalchemy.ext.asyncio import async_sessionmaker

        maker = async_sessionmaker(bind=engine, expire_on_commit=False)

        with pytest.raises(RuntimeError):
            async with maker() as session:
                try:
                    await content_repo.upsert_posts(session, [post_row("p1")])
                    await ckpt_repo.save_checkpoint(
                        session, sample_job.id, "technology", last_created_utc=BASE
                    )
                    raise RuntimeError("simulated database failure mid-batch")
                except Exception:
                    await session.rollback()
                    raise

        async with maker() as session:
            assert (await session.execute(select(func.count(Post.id)))).scalar_one() == 0
            assert await ckpt_repo.get_checkpoint(session, sample_job.id, "technology") is None

    async def test_constraint_violation_does_not_partially_commit(self, engine):
        from sqlalchemy.ext.asyncio import async_sessionmaker

        maker = async_sessionmaker(bind=engine, expire_on_commit=False)
        from sqlalchemy.exc import DBAPIError, IntegrityError

        async with maker() as session:
            with pytest.raises((IntegrityError, DBAPIError)):
                # created_utc is NOT NULL; the whole statement must fail.
                await content_repo.upsert_posts(
                    session, [post_row("good"), {**post_row("bad"), "created_utc": None}]
                )
                await session.commit()
            await session.rollback()

        async with maker() as session:
            assert (await session.execute(select(func.count(Post.id)))).scalar_one() == 0


class TestJobQueue:
    async def test_claim_marks_the_job_running(self, session, sample_job):
        job = await job_repo.claim_next_job(session, "worker-1")
        await session.commit()
        assert job.id == sample_job.id
        assert job.status == JobStatus.RUNNING
        assert job.worker_id == "worker-1"
        assert job.attempt == 1

    async def test_empty_queue_returns_none(self, session):
        assert await job_repo.claim_next_job(session, "worker-1") is None

    async def test_concurrent_workers_never_claim_the_same_job(self, engine):
        """This is the property that replaces a job broker."""
        from sqlalchemy.ext.asyncio import async_sessionmaker

        maker = async_sessionmaker(bind=engine, expire_on_commit=False)
        async with maker() as setup:
            for i in range(5):
                setup.add(IngestionJob(
                    id=uuid.uuid4(), job_type=JobType.SUBREDDIT_INCREMENTAL,
                    status=JobStatus.PENDING, subreddits=[f"sub{i}"],
                    idempotency_key=uuid.uuid4().hex,
                ))
            await setup.commit()

        async def claim(worker_id: str):
            async with maker() as session:
                job = await job_repo.claim_next_job(session, worker_id)
                await session.commit()
                return job.id if job else None

        claimed = await asyncio.gather(*(claim(f"w{i}") for i in range(5)))
        ids = [c for c in claimed if c]
        assert len(ids) == len(set(ids)) == 5  # all distinct, none double-claimed

    async def test_stale_running_job_is_requeued(self, session, sample_job):
        sample_job.status = JobStatus.RUNNING
        sample_job.heartbeat_at = datetime.now(timezone.utc) - timedelta(hours=2)
        await session.commit()

        assert await job_repo.reap_stale_jobs(session, stale_seconds=60) == 1
        await session.commit()
        await session.refresh(sample_job)
        assert sample_job.status == JobStatus.PENDING

    async def test_fresh_heartbeat_is_not_reaped(self, session, sample_job):
        sample_job.status = JobStatus.RUNNING
        sample_job.heartbeat_at = datetime.now(timezone.utc)
        await session.commit()
        assert await job_repo.reap_stale_jobs(session, stale_seconds=900) == 0

    async def test_counters_accumulate_atomically(self, session, sample_job):
        for _ in range(3):
            await job_repo.update_counters(
                session, sample_job.id, total_fetched=10, total_inserted=8, total_duplicates=2
            )
        await session.commit()
        await session.refresh(sample_job)
        assert sample_job.total_fetched == 30
        assert sample_job.total_inserted == 24
        assert sample_job.total_duplicates == 6

    async def test_heartbeat_surfaces_a_cancel_request(self, session, sample_job):
        assert await job_repo.heartbeat(session, sample_job.id) is False
        await job_repo.request_cancel(session, sample_job.id)
        await session.commit()
        assert await job_repo.heartbeat(session, sample_job.id) is True

    async def test_idempotency_key_is_enforced_by_the_database(self, session):
        """Even a race past the pre-check cannot create two identical jobs."""
        from sqlalchemy.exc import IntegrityError

        shared = "duplicate-key"
        session.add(IngestionJob(id=uuid.uuid4(), job_type=JobType.SEARCH,
                                 status=JobStatus.PENDING, idempotency_key=shared))
        await session.commit()
        session.add(IngestionJob(id=uuid.uuid4(), job_type=JobType.SEARCH,
                                 status=JobStatus.PENDING, idempotency_key=shared))
        with pytest.raises(IntegrityError):
            await session.commit()
        await session.rollback()


class TestCacheAndRetention:
    async def test_cache_round_trip(self, session):
        await obs_repo.cache_set(session, "key1", {"data": "value"}, 60)
        await session.commit()
        assert await obs_repo.cache_get(session, "key1") == {"data": "value"}

    async def test_expired_entries_are_not_returned(self, session):
        await obs_repo.cache_set(session, "key1", {"v": 1}, 60)
        from sqlalchemy import update

        from app.database.models import ResponseCache

        await session.execute(
            update(ResponseCache)
            .where(ResponseCache.cache_key == "key1")
            .values(expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
        await session.commit()
        assert await obs_repo.cache_get(session, "key1") is None

    async def test_zero_ttl_never_caches(self, session):
        await obs_repo.cache_set(session, "key1", {"v": 1}, 0)
        await session.commit()
        assert await obs_repo.cache_get(session, "key1") is None

    async def test_purge_removes_only_expired_entries(self, session):
        from sqlalchemy import update

        from app.database.models import ResponseCache

        await obs_repo.cache_set(session, "fresh", {"v": 1}, 3600)
        await obs_repo.cache_set(session, "stale", {"v": 2}, 3600)
        await session.execute(
            update(ResponseCache)
            .where(ResponseCache.cache_key == "stale")
            .values(expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
        await session.commit()
        assert await obs_repo.cache_purge_expired(session) == 1
        await session.commit()
        assert await obs_repo.cache_get(session, "fresh") is not None

    async def test_posts_are_soft_purged_never_deleted(self, session):
        await content_repo.upsert_posts(session, [post_row("old", created_utc=BASE)])
        await session.commit()

        purged = await content_repo.soft_purge_posts(session, BASE + timedelta(days=1))
        await session.commit()
        assert purged == 1

        stored = (await session.execute(select(Post).where(Post.reddit_id == "old"))).scalar_one()
        assert stored is not None          # the row survives
        assert stored.purged_at is not None
        assert stored.selftext is None     # only the bulky text is released

    async def test_soft_purge_is_not_repeated(self, session):
        await content_repo.upsert_posts(session, [post_row("old", created_utc=BASE)])
        await session.commit()
        cutoff = BASE + timedelta(days=1)
        assert await content_repo.soft_purge_posts(session, cutoff) == 1
        await session.commit()
        assert await content_repo.soft_purge_posts(session, cutoff) == 0

    async def test_metrics_query_runs_on_an_empty_database(self, session):
        metrics = await obs_repo.collect_metrics(session)
        assert metrics["posts_stored"] == 0
        assert metrics["reddit_requests_total"] == 0
        assert metrics["last_successful_sync"] is None


class TestCommentSyncSelection:
    """The comment-cost control: only fetch threads that actually changed."""

    async def test_never_synced_post_is_a_candidate(self, session):
        await content_repo.upsert_posts(session, [post_row("p1", num_comments=5)])
        await session.commit()
        candidates = await content_repo.posts_needing_comment_sync(session, None, 10, 3600)
        assert [c[0] for c in candidates] == ["p1"]

    async def test_post_with_no_comments_is_skipped(self, session):
        await content_repo.upsert_posts(session, [post_row("p1", num_comments=0)])
        await session.commit()
        assert await content_repo.posts_needing_comment_sync(session, None, 10, 3600) == []

    async def test_unchanged_thread_is_not_refetched(self, session):
        await content_repo.upsert_posts(session, [post_row("p1", num_comments=5)])
        await content_repo.mark_comments_synced(session, "p1", 5)
        await session.commit()
        # Same count as last sync -> nothing to collect, so no request is worth making.
        assert await content_repo.posts_needing_comment_sync(session, None, 10, 0) == []

    async def test_changed_thread_becomes_a_candidate_again(self, session):
        await content_repo.upsert_posts(session, [post_row("p1", num_comments=5)])
        await content_repo.mark_comments_synced(session, "p1", 5)
        await content_repo.upsert_posts(session, [post_row("p1", num_comments=12)])
        await session.commit()
        candidates = await content_repo.posts_needing_comment_sync(session, None, 10, 0)
        assert [c[0] for c in candidates] == ["p1"]

    async def test_subreddit_filter_is_applied(self, session):
        await content_repo.upsert_posts(session, [
            post_row("p1", subreddit="technology", num_comments=1),
            post_row("p2", subreddit="programming", num_comments=1),
        ])
        await session.commit()
        candidates = await content_repo.posts_needing_comment_sync(
            session, ["programming"], 10, 3600
        )
        assert [c[0] for c in candidates] == ["p2"]
