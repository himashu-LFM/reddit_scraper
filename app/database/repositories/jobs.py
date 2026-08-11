"""Job queue on top of Postgres. No Redis, no Celery.

`FOR UPDATE SKIP LOCKED` gives safe concurrent claiming across any number of
worker processes, which is the only thing an external broker would have bought us.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import (
    TERMINAL_STATUSES,
    IngestionError,
    IngestionJob,
    JobStatus,
    JobType,
    utcnow,
)


def compute_idempotency_key(
    job_type: JobType | str,
    subreddits: list[str] | None,
    keywords: list[str] | None,
    start_date: datetime | None,
    end_date: datetime | None,
    sort_type: str | None,
    include_comments: bool,
) -> str:
    """Stable fingerprint of a job spec.

    Order-insensitive and case-insensitive for subreddits/keywords so
    ["Python","rust"] and ["rust","python"] are recognized as the same job.
    """
    payload = {
        "job_type": job_type.value if isinstance(job_type, JobType) else str(job_type),
        "subreddits": sorted({s.lower() for s in (subreddits or [])}),
        "keywords": sorted({k.lower() for k in (keywords or [])}),
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": end_date.isoformat() if end_date else None,
        "sort_type": sort_type,
        "include_comments": include_comments,
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode()).hexdigest()


async def find_by_idempotency_key(session: AsyncSession, key: str) -> IngestionJob | None:
    result = await session.execute(
        select(IngestionJob).where(IngestionJob.idempotency_key == key)
    )
    return result.scalar_one_or_none()


async def create_job(session: AsyncSession, **fields: Any) -> IngestionJob:
    job = IngestionJob(**fields)
    session.add(job)
    await session.flush()
    return job


async def get_job(session: AsyncSession, job_id: uuid.UUID) -> IngestionJob | None:
    return await session.get(IngestionJob, job_id)


async def claim_next_job(session: AsyncSession, worker_id: str) -> IngestionJob | None:
    """Atomically take one PENDING job. Concurrent workers never collide."""
    now = utcnow()
    stmt = (
        select(IngestionJob)
        .where(
            IngestionJob.status == JobStatus.PENDING,
            (IngestionJob.run_after.is_(None)) | (IngestionJob.run_after <= now),
        )
        .order_by(IngestionJob.created_at.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    job = (await session.execute(stmt)).scalar_one_or_none()
    if job is None:
        return None

    job.status = JobStatus.RUNNING
    job.worker_id = worker_id
    job.heartbeat_at = now
    job.attempt += 1
    job.cancel_requested = False
    if job.started_at is None:
        job.started_at = now
    await session.flush()
    return job


async def heartbeat(session: AsyncSession, job_id: uuid.UUID) -> bool:
    """Refresh liveness and report whether a cancel was requested meanwhile."""
    result = await session.execute(
        update(IngestionJob)
        .where(IngestionJob.id == job_id)
        .values(heartbeat_at=utcnow())
        .returning(IngestionJob.cancel_requested)
    )
    row = result.first()
    return bool(row[0]) if row else False


async def reap_stale_jobs(session: AsyncSession, stale_seconds: int) -> int:
    """Return jobs whose worker vanished to PENDING.

    Safe because the checkpoint records exactly how far the dead worker got.
    """
    cutoff = utcnow() - timedelta(seconds=stale_seconds)
    result = await session.execute(
        update(IngestionJob)
        .where(
            IngestionJob.status == JobStatus.RUNNING,
            IngestionJob.heartbeat_at.is_not(None),
            IngestionJob.heartbeat_at < cutoff,
        )
        .values(
            status=JobStatus.PENDING,
            worker_id=None,
            last_error="worker heartbeat expired; requeued from checkpoint",
        )
    )
    return result.rowcount or 0


async def update_counters(session: AsyncSession, job_id: uuid.UUID, **deltas: int) -> None:
    """Increment counters atomically so concurrent updates cannot lose writes."""
    values = {}
    for field, delta in deltas.items():
        if delta and hasattr(IngestionJob, field):
            values[field] = getattr(IngestionJob, field) + delta
    if not values:
        return
    await session.execute(
        update(IngestionJob).where(IngestionJob.id == job_id).values(**values)
    )


async def set_status(
    session: AsyncSession,
    job_id: uuid.UUID,
    status: JobStatus,
    *,
    error: str | None = None,
    notes: dict | None = None,
) -> None:
    values: dict[str, Any] = {"status": status, "updated_at": utcnow()}
    if status in TERMINAL_STATUSES:
        values["completed_at"] = utcnow()
        values["worker_id"] = None
    if error is not None:
        values["last_error"] = error[:4000]
    if notes is not None:
        values["notes"] = notes
    await session.execute(
        update(IngestionJob).where(IngestionJob.id == job_id).values(**values)
    )


async def request_cancel(session: AsyncSession, job_id: uuid.UUID) -> None:
    """Cooperative cancel: the running job notices at its next heartbeat."""
    await session.execute(
        update(IngestionJob)
        .where(IngestionJob.id == job_id)
        .values(cancel_requested=True, updated_at=utcnow())
    )


async def record_error(
    session: AsyncSession,
    job_id: uuid.UUID | None,
    stage: str,
    error_type: str,
    message: str | None,
    context: dict | None = None,
) -> None:
    session.add(
        IngestionError(
            job_id=job_id,
            stage=stage,
            error_type=error_type[:128],
            message=(message or "")[:4000] or None,
            context=context,
        )
    )


async def list_jobs(
    session: AsyncSession,
    status: JobStatus | None,
    job_type: JobType | None,
    limit: int,
    offset: int,
) -> tuple[list[IngestionJob], int]:
    stmt = select(IngestionJob)
    count_stmt = select(func.count()).select_from(IngestionJob)
    if status:
        stmt = stmt.where(IngestionJob.status == status)
        count_stmt = count_stmt.where(IngestionJob.status == status)
    if job_type:
        stmt = stmt.where(IngestionJob.job_type == job_type)
        count_stmt = count_stmt.where(IngestionJob.job_type == job_type)

    total = (await session.execute(count_stmt)).scalar_one()
    stmt = stmt.order_by(IngestionJob.created_at.desc()).limit(limit).offset(offset)
    jobs = list((await session.execute(stmt)).scalars().all())
    return jobs, total


async def recent_errors(
    session: AsyncSession, job_id: uuid.UUID, limit: int = 50
) -> list[IngestionError]:
    result = await session.execute(
        select(IngestionError)
        .where(IngestionError.job_id == job_id)
        .order_by(IngestionError.created_at.desc())
        .limit(limit)
    )
    return list(result.scalars().all())
