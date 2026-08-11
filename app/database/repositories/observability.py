"""api_requests, raw responses, and the Postgres-backed TTL cache."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import (
    ApiRequest,
    Comment,
    IngestionJob,
    JobStatus,
    Post,
    RawRedditResponse,
    ResponseCache,
    utcnow,
)

# Postgres rejects NUL (U+0000) inside jsonb; Reddit bodies occasionally carry it.
_NUL = "\\u0000"


def sanitize_json(value: Any) -> Any:
    if value is None:
        return None
    blob = json.dumps(value, ensure_ascii=True, default=str).replace(_NUL, "")
    return json.loads(blob)


async def record_api_requests(session: AsyncSession, rows: list[dict]) -> None:
    if rows:
        await session.execute(pg_insert(ApiRequest), rows)


async def store_raw_response(
    session: AsyncSession,
    job_id: uuid.UUID | None,
    endpoint: str,
    params: dict | None,
    payload: Any,
    status_code: int | None,
) -> None:
    session.add(
        RawRedditResponse(
            job_id=job_id,
            endpoint=endpoint,
            request_params=sanitize_json(params),
            response_json=sanitize_json(payload),
            status_code=status_code,
        )
    )


# ---------------------------------------------------------------------------
# TTL cache
# ---------------------------------------------------------------------------
async def cache_get(session: AsyncSession, key: str) -> Any | None:
    result = await session.execute(
        select(ResponseCache.value).where(
            ResponseCache.cache_key == key, ResponseCache.expires_at > utcnow()
        )
    )
    row = result.first()
    if not row:
        return None
    payload = row[0]
    return payload.get("v") if isinstance(payload, dict) else payload


async def cache_set(session: AsyncSession, key: str, value: Any, ttl_seconds: int) -> None:
    """Always TTL'd — there is no path that caches indefinitely."""
    if ttl_seconds <= 0:
        return
    expires = utcnow() + timedelta(seconds=ttl_seconds)
    stmt = pg_insert(ResponseCache).values(
        cache_key=key[:200], value={"v": sanitize_json(value)}, expires_at=expires
    )
    await session.execute(
        stmt.on_conflict_do_update(
            index_elements=[ResponseCache.cache_key],
            set_={"value": stmt.excluded.value, "expires_at": stmt.excluded.expires_at},
        )
    )


async def cache_purge_expired(session: AsyncSession) -> int:
    result = await session.execute(
        delete(ResponseCache).where(ResponseCache.expires_at <= utcnow())
    )
    return result.rowcount or 0


# ---------------------------------------------------------------------------
# Retention
# ---------------------------------------------------------------------------
async def delete_raw_older_than(session: AsyncSession, cutoff: datetime) -> int:
    result = await session.execute(
        delete(RawRedditResponse).where(RawRedditResponse.received_at < cutoff)
    )
    return result.rowcount or 0


async def delete_api_requests_older_than(session: AsyncSession, cutoff: datetime) -> int:
    result = await session.execute(
        delete(ApiRequest).where(ApiRequest.started_at < cutoff)
    )
    return result.rowcount or 0


# ---------------------------------------------------------------------------
# Metrics (§28) — derived from tables, no separate metrics store
# ---------------------------------------------------------------------------
async def collect_metrics(session: AsyncSession, window_hours: int = 24) -> dict:
    since = utcnow() - timedelta(hours=window_hours)

    req = (
        await session.execute(
            select(
                func.count(ApiRequest.id),
                func.count(ApiRequest.id).filter(ApiRequest.status_code >= 400),
                func.count(ApiRequest.id).filter(ApiRequest.rate_limited.is_(True)),
                func.count(ApiRequest.id).filter(ApiRequest.cached.is_(True)),
                func.avg(ApiRequest.latency_ms),
                func.percentile_disc(0.95).within_group(ApiRequest.latency_ms.asc()),
                func.coalesce(func.sum(ApiRequest.response_size), 0),
            ).where(ApiRequest.started_at >= since)
        )
    ).one()

    jobs = (
        await session.execute(
            select(IngestionJob.status, func.count(IngestionJob.id)).group_by(
                IngestionJob.status
            )
        )
    ).all()
    by_status = {status.value: count for status, count in jobs}

    totals = (
        await session.execute(
            select(
                func.coalesce(func.sum(IngestionJob.total_fetched), 0),
                func.coalesce(func.sum(IngestionJob.total_inserted), 0),
                func.coalesce(func.sum(IngestionJob.total_updated), 0),
                func.coalesce(func.sum(IngestionJob.total_duplicates), 0),
                func.coalesce(func.sum(IngestionJob.comments_fetched), 0),
                func.coalesce(func.sum(IngestionJob.comments_inserted), 0),
                func.coalesce(func.sum(IngestionJob.total_errors), 0),
            )
        )
    ).one()

    post_count = (await session.execute(select(func.count(Post.id)))).scalar_one()
    comment_count = (await session.execute(select(func.count(Comment.id)))).scalar_one()
    last_sync = (
        await session.execute(
            select(func.max(IngestionJob.completed_at)).where(
                IngestionJob.status == JobStatus.COMPLETED
            )
        )
    ).scalar_one()

    return {
        "window_hours": window_hours,
        "reddit_requests_total": req[0] or 0,
        "reddit_requests_failed": req[1] or 0,
        "reddit_rate_limit_hits": req[2] or 0,
        "reddit_requests_cached": req[3] or 0,
        "reddit_api_latency_avg_ms": round(float(req[4]), 1) if req[4] is not None else None,
        "reddit_api_latency_p95_ms": req[5],
        "reddit_bytes_received": int(req[6] or 0),
        "reddit_posts_fetched": totals[0],
        "reddit_posts_inserted": totals[1],
        "reddit_posts_updated": totals[2],
        "reddit_posts_duplicate": totals[3],
        "reddit_comments_fetched": totals[4],
        "reddit_comments_inserted": totals[5],
        "ingestion_errors_total": totals[6],
        "ingestion_jobs_pending": by_status.get("PENDING", 0),
        "ingestion_jobs_running": by_status.get("RUNNING", 0),
        "ingestion_jobs_completed": by_status.get("COMPLETED", 0),
        "ingestion_jobs_failed": by_status.get("FAILED", 0),
        "ingestion_jobs_cancelled": by_status.get("CANCELLED", 0),
        "posts_stored": post_count,
        "comments_stored": comment_count,
        "last_successful_sync": last_sync.isoformat() if last_sync else None,
    }
