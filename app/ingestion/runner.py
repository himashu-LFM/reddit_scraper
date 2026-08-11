"""Executes one claimed job end to end and drives it to a terminal status."""

from __future__ import annotations

import uuid
from typing import Any

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import bind_job, get_logger
from app.database.models import IngestionJob, JobStatus, JobType, utcnow
from app.database.repositories import jobs as job_repo
from app.database.repositories import observability as obs_repo
from app.database.session import session_scope
from app.ingestion import comments as comment_ingest
from app.ingestion import posts as post_ingest
from app.ingestion.pipeline import (
    IngestionContext,
    JobCancelled,
    coverage_notes,
    finalize_job,
    summarize_reddit_error,
)
from app.reddit.client import RedditClient
from app.reddit.errors import RedditAuthError, RedditCircuitOpen
from app.reddit.oauth import TokenProvider
from app.reddit.rate_limiter import RateLimiter

log = get_logger("ingestion.runner")


class JobRunner:
    """Owns one Reddit client + rate limiter for the process.

    Sharing them across jobs is deliberate: the rate limit is an account-wide
    budget, so a per-job limiter would let two concurrent jobs double the traffic.
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or default_settings
        self.token_provider = TokenProvider(self.settings)
        self.rate_limiter = RateLimiter(
            requests_per_minute=self.settings.reddit_requests_per_minute,
            max_concurrency=self.settings.reddit_max_concurrency,
        )

    async def aclose(self) -> None:
        await self.token_provider.aclose()

    def _make_client(self, job_id: uuid.UUID) -> RedditClient:
        on_raw = None
        if self.settings.store_raw_responses:
            async def on_raw(endpoint: str, params: dict, payload: Any, status: int) -> None:
                async with session_scope() as session:
                    await obs_repo.store_raw_response(
                        session, job_id, endpoint, params, payload, status
                    )

        return RedditClient(
            self.settings,
            token_provider=self.token_provider,
            rate_limiter=self.rate_limiter,
            job_id=job_id,
            on_raw_response=on_raw,
        )

    async def run(self, job: IngestionJob) -> JobStatus:
        bind_job(str(job.id))
        client = self._make_client(job.id)
        ctx = IngestionContext(job_id=job.id, job=job, client=client, settings=self.settings)
        log.info(
            "job_started",
            job_type=job.job_type.value,
            subreddits=job.subreddits,
            keywords=job.keywords,
            include_comments=job.include_comments,
            attempt=job.attempt,
        )

        try:
            await self._dispatch(ctx, job)
        except JobCancelled:
            await self._flush_final(ctx)
            await finalize_job(job.id, JobStatus.CANCELLED, error="cancelled by request",
                               notes=coverage_notes(ctx))
            log.info("job_cancelled")
            return JobStatus.CANCELLED
        except (RedditAuthError, RedditCircuitOpen) as exc:
            # Fail safely: stop, do not retry in a loop, surface the reason.
            await self._flush_final(ctx)
            await finalize_job(job.id, JobStatus.FAILED, error=summarize_reddit_error(exc),
                               notes=coverage_notes(ctx))
            log.error("job_failed_access", error=exc.error_type, message=exc.message)
            return JobStatus.FAILED
        except Exception as exc:  # noqa: BLE001 - terminal handler
            await self._flush_final(ctx)
            await finalize_job(job.id, JobStatus.FAILED, error=summarize_reddit_error(exc),
                               notes=coverage_notes(ctx))
            log.exception("job_failed", error=type(exc).__name__)
            return JobStatus.FAILED
        finally:
            await client.aclose()

        notes = coverage_notes(ctx)
        error = None
        if any(w.startswith(post_ingest.HISTORICAL_UNAVAILABLE) for w in ctx.warnings):
            # Not a failure: data was collected. It is a coverage caveat, stated plainly.
            error = post_ingest.HISTORICAL_UNAVAILABLE
        await finalize_job(job.id, JobStatus.COMPLETED, error=error, notes=notes)
        log.info("job_completed", warnings=len(ctx.warnings))
        return JobStatus.COMPLETED

    async def _flush_final(self, ctx: IngestionContext) -> None:
        """Persist counters/errors/API records accumulated before the failure."""
        try:
            async with session_scope() as session:
                records = ctx.client.drain_request_log()
                if records:
                    await obs_repo.record_api_requests(
                        session, [r.as_row() | {"job_id": ctx.job_id} for r in records]
                    )
                for stage, error_type, message, context in ctx.take_errors():
                    await job_repo.record_error(
                        session, ctx.job_id, stage, error_type, message, context
                    )
                await job_repo.update_counters(
                    session, ctx.job_id, **ctx.stats.as_counter_deltas()
                )
        except Exception:
            log.exception("final_flush_failed")

    async def _dispatch(self, ctx: IngestionContext, job: IngestionJob) -> None:
        subreddits = list(job.subreddits or [])
        keywords = list(job.keywords or [])
        sort = job.sort_type or "new"

        if job.job_type == JobType.SUBREDDIT_INCREMENTAL:
            for subreddit in subreddits:
                await post_ingest.sync_subreddit_metadata(ctx, subreddit)
                await post_ingest.ingest_incremental(
                    ctx, subreddit, sort=sort, time_filter=job.time_filter,
                    max_items=job.max_items_per_target,
                )

        elif job.job_type == JobType.SUBREDDIT_HISTORICAL:
            for subreddit in subreddits:
                await post_ingest.sync_subreddit_metadata(ctx, subreddit)
                await post_ingest.ingest_historical(
                    ctx, subreddit,
                    start_date=job.start_date, end_date=job.end_date,
                    sort=sort, time_filter=job.time_filter,
                    max_items=job.max_items_per_target,
                )

        elif job.job_type == JobType.SEARCH:
            # An empty subreddit list means "search all of Reddit" (subreddit=None).
            targets: list[str | None] = list(subreddits) if subreddits else [None]
            for keyword in keywords:
                for target in targets:
                    await post_ingest.ingest_search(
                        ctx, keyword, subreddit=target,
                        sort=sort if sort in ("new", "top", "relevance") else "new",
                        time_filter=job.time_filter or "all",
                        start_date=job.start_date, end_date=job.end_date,
                        max_items=job.max_items_per_target,
                    )

        elif job.job_type == JobType.REFRESH:
            await post_ingest.refresh_known_posts(
                ctx, subreddits=subreddits or None,
                limit=job.max_items_per_target or 1000,
            )

        elif job.job_type == JobType.COMMENT_SYNC:
            await comment_ingest.ingest_comments_for_posts(
                ctx, subreddits=subreddits or None, limit=job.max_items_per_target,
            )
            return  # comment-only job: nothing further to do

        else:
            raise ValueError(f"unsupported job_type {job.job_type!r}")

        if job.include_comments and job.job_type != JobType.REFRESH:
            await comment_ingest.ingest_comments_for_posts(
                ctx, subreddits=subreddits or None, limit=job.max_items_per_target,
            )


async def run_job_by_id(job_id: uuid.UUID, settings: Settings | None = None) -> JobStatus:
    """Convenience path for the CLI and tests."""
    runner = JobRunner(settings)
    try:
        async with session_scope() as session:
            job = await job_repo.get_job(session, job_id)
            if job is None:
                raise LookupError(f"job {job_id} not found")
            job.status = JobStatus.RUNNING
            job.started_at = job.started_at or utcnow()
            job.heartbeat_at = utcnow()
            job.attempt += 1
        return await runner.run(job)
    finally:
        await runner.aclose()
