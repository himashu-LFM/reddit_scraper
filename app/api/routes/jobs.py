"""Job management endpoints."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, HTTPException, Query, Response, status

from app.api.dependencies import AuthDep, SessionDep
from app.api.schemas import (
    CheckpointOut,
    ErrorOut,
    JobCreateRequest,
    JobCreateResponse,
    JobDetailOut,
    JobListOut,
    JobOut,
)
from app.core.logging import get_logger
from app.database.models import JobStatus, JobType
from app.database.repositories import jobs as job_repo
from app.ingestion.scheduler import build_trigger, get_scheduler
from app.services import job_service

log = get_logger("api.jobs")
router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post(
    "",
    response_model=JobCreateResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create an ingestion job",
    responses={
        200: {"description": "An identical job already existed and was returned"},
        400: {"description": "Invalid job specification"},
    },
)
async def create_job(
    payload: JobCreateRequest,
    session: SessionDep,
    _principal: AuthDep,
    response: Response,
) -> JobCreateResponse:
    """Queue a collection job.

    The job is fingerprinted (type + targets + date range + sort + comments). An
    identical submission returns the existing job with HTTP 200 and
    `deduplicated: true` rather than queueing duplicate work.

    Supplying `start_date` requests a historical backfill; read
    `notes.coverage` on the completed job for what the Data API could actually
    reach.
    """
    if payload.schedule:
        try:
            build_trigger(payload.schedule)
        except ValueError as exc:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    try:
        result = await job_service.create_job(
            session,
            subreddits=payload.subreddits,
            keywords=payload.keywords,
            start_date=payload.start_date,
            end_date=payload.end_date,
            include_comments=payload.include_comments,
            sort_type=payload.sort_type,
            time_filter=payload.time_filter,
            job_type=payload.job_type,
            max_items_per_target=payload.max_items_per_target,
            schedule=payload.schedule,
        )
    except ValueError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    await session.commit()

    if payload.schedule and not result.deduplicated:
        get_scheduler().schedule_job(result.job.id, payload.schedule)

    message = None
    if result.deduplicated:
        response.status_code = status.HTTP_200_OK
        message = "An identical job already exists; returning it instead of creating a duplicate."
    elif result.job.job_type == JobType.SUBREDDIT_HISTORICAL:
        message = (
            "Historical backfill queued. Reddit's listing endpoints cap at roughly "
            "1000 items per subreddit, so coverage of older ranges is not guaranteed; "
            "check notes.coverage when the job completes."
        )

    return JobCreateResponse(
        job_id=result.job.id,
        status=result.job.status,
        job_type=result.job.job_type,
        deduplicated=result.deduplicated,
        message=message,
    )


@router.get("", response_model=JobListOut, summary="List jobs")
async def list_jobs(
    session: SessionDep,
    _principal: AuthDep,
    status_filter: JobStatus | None = Query(default=None, alias="status"),
    job_type: JobType | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> JobListOut:
    """Newest first. Bounded page size; jobs are a small, admin-scale table so
    offset paging is appropriate here (content endpoints use cursors)."""
    jobs, total = await job_repo.list_jobs(session, status_filter, job_type, limit, offset)
    return JobListOut(
        items=[JobOut.from_model(j) for j in jobs], total=total, limit=limit, offset=offset
    )


@router.get(
    "/{job_id}",
    response_model=JobDetailOut,
    summary="Job status, counters, checkpoints and recent errors",
    responses={404: {"description": "No such job"}},
)
async def get_job(job_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> JobDetailOut:
    try:
        detail = await job_service.job_detail(session, job_id)
    except job_service.JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"job {job_id} not found") from exc

    base = JobOut.from_model(detail["job"]).model_dump()
    return JobDetailOut(
        **base,
        checkpoints=[CheckpointOut.model_validate(c) for c in detail["checkpoints"]],
        recent_errors=[ErrorOut.model_validate(e) for e in detail["errors"]],
    )


async def _transition(session, job_id: uuid.UUID, action: str):
    handler = {
        "pause": job_service.pause_job,
        "resume": job_service.resume_job,
        "cancel": job_service.cancel_job,
        "retry": job_service.retry_job,
    }[action]
    try:
        job = await handler(session, job_id)
    except job_service.JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"job {job_id} not found") from exc
    except job_service.JobConflict as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    await session.commit()
    await session.refresh(job)
    log.info("job_transition", job_id=str(job_id), action=action, status=job.status.value)
    return JobOut.from_model(job)


@router.post(
    "/{job_id}/pause",
    response_model=JobOut,
    summary="Pause a job",
    responses={409: {"description": "Job is not in a pausable status"}},
)
async def pause_job(job_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> JobOut:
    """A running job stops at its next page boundary. Its checkpoint is kept, so
    resuming continues rather than restarts."""
    return await _transition(session, job_id, "pause")


@router.post("/{job_id}/resume", response_model=JobOut, summary="Resume a paused or failed job")
async def resume_job(job_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> JobOut:
    """Re-queues the job. Collection resumes from the stored checkpoint, so no
    already-collected data is fetched again."""
    return await _transition(session, job_id, "resume")


@router.post("/{job_id}/cancel", response_model=JobOut, summary="Cancel a job")
async def cancel_job(job_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> JobOut:
    """Cooperative cancel: a running worker stops at the next safe boundary
    instead of being interrupted mid-transaction."""
    return await _transition(session, job_id, "cancel")


@router.post("/{job_id}/retry", response_model=JobOut, summary="Re-run a finished job")
async def retry_job(job_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> JobOut:
    """Safe to call repeatedly: upserts make re-running idempotent."""
    return await _transition(session, job_id, "retry")


@router.delete(
    "/{job_id}/schedule",
    response_model=JobOut,
    summary="Remove a job's recurring schedule",
)
async def unschedule(job_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> JobOut:
    try:
        job = await job_service.get_job_or_raise(session, job_id)
    except job_service.JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"job {job_id} not found") from exc
    job.schedule_cron = None
    await session.commit()
    get_scheduler().unschedule_job(job_id)
    return JobOut.from_model(job)
