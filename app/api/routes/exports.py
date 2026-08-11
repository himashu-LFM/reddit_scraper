"""Export endpoints.

Small exports stream straight to the client. Large ones become background export
jobs that write to disk, because holding a multi-gigabyte response open is a
reliability problem regardless of how well it streams.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, status
from fastapi.responses import FileResponse, StreamingResponse
from sqlalchemy import func, select

from app.api.dependencies import AuthDep, SessionDep, normalize_datetime
from app.api.schemas import ExportAcceptedOut
from app.core.config import settings
from app.core.logging import get_logger
from app.database.models import Comment, ExportJob, Post
from app.services import export_service, job_service, query_service

log = get_logger("api.exports")
router = APIRouter(tags=["exports"])


def _build_stmt(entity: str, filters: dict):
    """Build the export SELECT. Kept as a closure-friendly function so the async
    export job can rebuild the statement in its own session."""
    if entity == "posts":
        post_filters = query_service.PostFilters(
            subreddits=filters.get("subreddits") or [],
            start_date=filters.get("start_date"),
            end_date=filters.get("end_date"),
            include_deleted=filters.get("include_deleted", True),
        )
        return post_filters.apply(select(Post)).order_by(Post.created_utc.desc())

    comment_filters = query_service.CommentFilters(
        subreddit=(filters.get("subreddits") or [None])[0],
        start_date=filters.get("start_date"),
        end_date=filters.get("end_date"),
        include_deleted=filters.get("include_deleted", True),
    )
    return comment_filters.apply(select(Comment)).order_by(Comment.created_utc.desc())


async def _count_rows(session, entity: str, filters: dict) -> int:
    model = Post if entity == "posts" else Comment
    stmt = _build_stmt(entity, filters).order_by(None).with_only_columns(func.count(model.id))
    return (await session.execute(stmt)).scalar_one()


@router.get(
    "/jobs/{job_id}/export",
    summary="Export a job's collected data",
    responses={
        200: {"description": "Streamed export"},
        202: {"description": "Large export accepted; poll the export endpoint"},
        404: {"description": "No such job"},
    },
)
async def export_job_data(
    job_id: uuid.UUID,
    session: SessionDep,
    _principal: AuthDep,
    background: BackgroundTasks,
    format: export_service.ExportFormat = Query(default="csv"),
    entity: export_service.Entity = Query(default="posts"),
    include_deleted: bool = Query(default=True),
):
    """Stream this job's data as CSV, JSON, JSONL or Parquet.

    Rows are streamed from a server-side cursor, so memory stays flat regardless
    of result size. Above `EXPORT_SYNC_MAX_ROWS` the request returns 202 and the
    export is written in the background instead of held open for minutes.
    """
    try:
        job = await job_service.get_job_or_raise(session, job_id)
    except job_service.JobNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"job {job_id} not found") from exc

    filters = {
        "subreddits": list(job.subreddits or []),
        "start_date": job.start_date,
        "end_date": job.end_date,
        "include_deleted": include_deleted,
    }
    return await _export(
        session, background, entity, format, filters, job_id=job_id
    )


@router.get("/export", summary="Export arbitrary collected data")
async def export_data(
    session: SessionDep,
    _principal: AuthDep,
    background: BackgroundTasks,
    format: export_service.ExportFormat = Query(default="csv"),
    entity: export_service.Entity = Query(default="posts"),
    subreddit: str | None = Query(default=None),
    start_date: datetime | None = Query(default=None),
    end_date: datetime | None = Query(default=None),
    include_deleted: bool = Query(default=True),
):
    """Same streaming behavior as the job export, with explicit filters."""
    filters = {
        "subreddits": [subreddit] if subreddit else [],
        "start_date": normalize_datetime(start_date),
        "end_date": normalize_datetime(end_date),
        "include_deleted": include_deleted,
    }
    return await _export(session, background, entity, format, filters, job_id=None)


async def _export(
    session,
    background: BackgroundTasks,
    entity: export_service.Entity,
    fmt: export_service.ExportFormat,
    filters: dict,
    *,
    job_id: uuid.UUID | None,
):
    total = await _count_rows(session, entity, filters)

    if total > settings.export_sync_max_rows:
        export = await export_service.create_export_job(
            session,
            job_id=job_id,
            entity=entity,
            fmt=fmt,
            filters={
                k: (v.isoformat() if isinstance(v, datetime) else v)
                for k, v in filters.items()
            },
        )
        await session.commit()
        export_id = export.id
        background.add_task(
            export_service.run_export_job, export_id, lambda: _build_stmt(entity, filters)
        )
        log.info("export_queued", export_id=str(export_id), rows=total, entity=entity)
        return StreamingResponse(
            iter([
                ExportAcceptedOut(
                    export_id=export_id,
                    status="PENDING",
                    message=(
                        f"{total} rows exceeds the {settings.export_sync_max_rows}-row "
                        f"synchronous limit. Poll GET /exports/{export_id} and download "
                        f"from GET /exports/{export_id}/download when it reports COMPLETED."
                    ),
                ).model_dump_json().encode()
            ]),
            status_code=status.HTTP_202_ACCEPTED,
            media_type="application/json",
        )

    stmt = _build_stmt(entity, filters)
    filename = export_service.export_filename(entity, fmt, job_id)
    return StreamingResponse(
        export_service.stream_export(session, stmt, entity, fmt),
        media_type=export_service.MEDIA_TYPES[fmt],
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Row-Count": str(total),
        },
    )


@router.get("/exports/{export_id}", summary="Check an async export's status")
async def get_export(export_id: uuid.UUID, session: SessionDep, _principal: AuthDep) -> dict:
    export = await session.get(ExportJob, export_id)
    if export is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "export not found")
    return {
        "export_id": str(export.id),
        "status": export.status,
        "entity": export.entity,
        "format": export.format,
        "row_count": export.row_count,
        "byte_size": export.byte_size,
        "error": export.error,
        "created_at": export.created_at.isoformat(),
        "completed_at": export.completed_at.isoformat() if export.completed_at else None,
    }


@router.get("/exports/{export_id}/download", summary="Download a finished async export")
async def download_export(export_id: uuid.UUID, session: SessionDep, _principal: AuthDep):
    export = await session.get(ExportJob, export_id)
    if export is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "export not found")
    if export.status != "COMPLETED" or not export.file_path:
        raise HTTPException(
            status.HTTP_409_CONFLICT, f"export is {export.status}, not ready for download"
        )

    path = Path(export.file_path).resolve()
    export_root = Path(settings.export_dir).resolve()
    # Defense in depth: the path came from our own writer, but serving files by
    # database value should still never escape the export directory.
    if not str(path).startswith(str(export_root)) or not path.is_file():
        raise HTTPException(status.HTTP_404_NOT_FOUND, "export file is no longer available")

    return FileResponse(
        path,
        media_type=export_service.MEDIA_TYPES.get(export.format, "application/octet-stream"),
        filename=path.name,
    )
