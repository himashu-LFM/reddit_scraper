"""Job orchestration. Routes call this; it never touches Reddit directly."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.database.models import IngestionJob, JobStatus, JobType, utcnow
from app.database.repositories import checkpoints as ckpt_repo
from app.database.repositories import jobs as job_repo
from app.reddit.models import validate_subreddit_name

log = get_logger("service.jobs")


class JobConflict(Exception):
    """The requested transition is not legal from the job's current status."""


class JobNotFound(Exception):
    pass


@dataclass
class JobCreationResult:
    job: IngestionJob
    deduplicated: bool


# Legal status transitions. Anything not listed here is rejected rather than
# silently applied, so a job can't be resumed out of a terminal state.
_TRANSITIONS: dict[str, set[JobStatus]] = {
    "pause": {JobStatus.PENDING, JobStatus.RUNNING},
    "resume": {JobStatus.PAUSED, JobStatus.FAILED},
    "cancel": {JobStatus.PENDING, JobStatus.RUNNING, JobStatus.PAUSED},
    "retry": {JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.COMPLETED},
}


def _coerce_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def infer_job_type(
    subreddits: list[str],
    keywords: list[str],
    start_date: datetime | None,
) -> JobType:
    """Pick the collection mode from the request shape.

    A start_date means the caller wants history, which is a materially different
    (and API-limited) operation from incremental monitoring — see ARCHITECTURE §4.
    """
    if keywords:
        return JobType.SEARCH
    if start_date is not None:
        return JobType.SUBREDDIT_HISTORICAL
    return JobType.SUBREDDIT_INCREMENTAL


async def create_job(
    session: AsyncSession,
    *,
    subreddits: list[str] | None = None,
    keywords: list[str] | None = None,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
    include_comments: bool = False,
    sort_type: str = "new",
    time_filter: str | None = None,
    job_type: JobType | None = None,
    max_items_per_target: int | None = None,
    schedule: str | None = None,
) -> JobCreationResult:
    """Create (or return the existing) job for this spec.

    Idempotency is checked before insertion *and* enforced by a unique index, so
    two concurrent identical submissions still produce one job.
    """
    subs = [validate_subreddit_name(s) for s in (subreddits or [])]
    kws = [k.strip() for k in (keywords or []) if k and k.strip()]
    start_date = _coerce_utc(start_date)
    end_date = _coerce_utc(end_date)

    if not subs and not kws:
        raise ValueError("at least one subreddit or keyword is required")
    if start_date and end_date and start_date >= end_date:
        raise ValueError("start_date must be earlier than end_date")

    resolved_type = job_type or infer_job_type(subs, kws, start_date)
    key = job_repo.compute_idempotency_key(
        resolved_type, subs, kws, start_date, end_date, sort_type, include_comments
    )

    existing = await job_repo.find_by_idempotency_key(session, key)
    if existing is not None:
        log.info("job_deduplicated", job_id=str(existing.id), status=existing.status.value)
        return JobCreationResult(job=existing, deduplicated=True)

    job = await job_repo.create_job(
        session,
        job_type=resolved_type,
        status=JobStatus.PENDING,
        subreddits=subs or None,
        keywords=kws or None,
        start_date=start_date,
        end_date=end_date,
        include_comments=include_comments,
        sort_type=sort_type,
        time_filter=time_filter,
        max_items_per_target=max_items_per_target,
        idempotency_key=key,
        schedule_cron=schedule,
        run_after=utcnow(),
    )
    log.info("job_created", job_id=str(job.id), job_type=resolved_type.value,
             subreddits=subs, keywords=kws, schedule=schedule)
    return JobCreationResult(job=job, deduplicated=False)


async def get_job_or_raise(session: AsyncSession, job_id: uuid.UUID) -> IngestionJob:
    job = await job_repo.get_job(session, job_id)
    if job is None:
        raise JobNotFound(str(job_id))
    return job


async def pause_job(session: AsyncSession, job_id: uuid.UUID) -> IngestionJob:
    job = await get_job_or_raise(session, job_id)
    if job.status not in _TRANSITIONS["pause"]:
        raise JobConflict(f"cannot pause a job in status {job.status.value}")
    if job.status == JobStatus.RUNNING:
        # A running job stops at its next page boundary; the checkpoint means
        # nothing collected so far is lost.
        job.cancel_requested = True
    job.status = JobStatus.PAUSED
    job.updated_at = utcnow()
    return job


async def resume_job(session: AsyncSession, job_id: uuid.UUID) -> IngestionJob:
    job = await get_job_or_raise(session, job_id)
    if job.status not in _TRANSITIONS["resume"]:
        raise JobConflict(f"cannot resume a job in status {job.status.value}")
    job.status = JobStatus.PENDING
    job.cancel_requested = False
    job.run_after = utcnow()
    job.last_error = None
    job.completed_at = None
    return job


async def cancel_job(session: AsyncSession, job_id: uuid.UUID) -> IngestionJob:
    job = await get_job_or_raise(session, job_id)
    if job.status not in _TRANSITIONS["cancel"]:
        raise JobConflict(f"cannot cancel a job in status {job.status.value}")
    if job.status == JobStatus.RUNNING:
        # Cooperative: the worker notices at the next heartbeat and stops cleanly
        # rather than being killed mid-transaction.
        await job_repo.request_cancel(session, job_id)
        job.cancel_requested = True
    else:
        job.status = JobStatus.CANCELLED
        job.completed_at = utcnow()
    return job


async def retry_job(session: AsyncSession, job_id: uuid.UUID) -> IngestionJob:
    """Re-queue a finished job. Checkpoints are kept, so it resumes, not restarts."""
    job = await get_job_or_raise(session, job_id)
    if job.status not in _TRANSITIONS["retry"]:
        raise JobConflict(f"cannot retry a job in status {job.status.value}")
    job.status = JobStatus.PENDING
    job.cancel_requested = False
    job.last_error = None
    job.completed_at = None
    job.run_after = utcnow()
    return job


async def job_detail(session: AsyncSession, job_id: uuid.UUID) -> dict:
    job = await get_job_or_raise(session, job_id)
    checks = await ckpt_repo.list_checkpoints(session, job_id)
    errors = await job_repo.recent_errors(session, job_id, limit=20)
    return {
        "job": job,
        "checkpoints": checks,
        "errors": errors,
    }
