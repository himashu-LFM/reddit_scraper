"""Checkpoint persistence.

The contract: a checkpoint is only ever written in the *same transaction* as the
records it describes. Callers must not commit rows and then update the checkpoint
separately — a crash between the two would silently skip data.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import IngestionCheckpoint, utcnow


async def get_checkpoint(
    session: AsyncSession, job_id: uuid.UUID, subreddit: str, scope: str = "default"
) -> IngestionCheckpoint | None:
    result = await session.execute(
        select(IngestionCheckpoint).where(
            IngestionCheckpoint.job_id == job_id,
            IngestionCheckpoint.subreddit == subreddit,
            IngestionCheckpoint.scope == scope,
        )
    )
    return result.scalar_one_or_none()


async def latest_position_for_subreddit(
    session: AsyncSession, subreddit: str, scope: str = "default"
) -> tuple[str | None, datetime | None]:
    """Newest position any *other* job reached for this subreddit.

    Lets a brand-new incremental job start where collection already got to,
    instead of re-walking a thousand posts we already own.
    """
    result = await session.execute(
        select(IngestionCheckpoint.last_post_id, IngestionCheckpoint.last_created_utc)
        .where(
            IngestionCheckpoint.subreddit == subreddit,
            IngestionCheckpoint.scope == scope,
            IngestionCheckpoint.last_created_utc.is_not(None),
        )
        .order_by(IngestionCheckpoint.last_created_utc.desc())
        .limit(1)
    )
    row = result.first()
    return (row[0], row[1]) if row else (None, None)


async def save_checkpoint(
    session: AsyncSession,
    job_id: uuid.UUID,
    subreddit: str,
    *,
    scope: str = "default",
    last_post_id: str | None = None,
    last_created_utc: datetime | None = None,
    cursor: str | None = None,
    pages_done: int | None = None,
    items_done: int | None = None,
    exhausted: bool | None = None,
) -> None:
    """Upsert a checkpoint, advancing `last_created_utc` monotonically.

    GREATEST() guards against a listing that returns an older post last (top/hot
    sorts are not chronological): the high-water mark must never move backwards.
    """
    now = utcnow()
    values: dict = {
        "job_id": job_id,
        "subreddit": subreddit,
        "scope": scope,
        "cursor": cursor,
        "last_successful_request": now,
        "updated_at": now,
        "pages_done": pages_done or 0,
        "items_done": items_done or 0,
        "exhausted": bool(exhausted),
        "last_post_id": last_post_id,
        "last_created_utc": last_created_utc,
    }
    stmt = pg_insert(IngestionCheckpoint).values(**values)
    excluded = stmt.excluded

    from sqlalchemy import case, func

    # Advance the watermark only when the new value is actually newer.
    newer = case(
        (
            IngestionCheckpoint.last_created_utc.is_(None),
            True,
        ),
        (
            excluded.last_created_utc.is_(None),
            False,
        ),
        else_=excluded.last_created_utc > IngestionCheckpoint.last_created_utc,
    )
    set_ = {
        "cursor": excluded.cursor,
        "last_successful_request": excluded.last_successful_request,
        "updated_at": excluded.updated_at,
        "exhausted": excluded.exhausted,
        "pages_done": func.greatest(IngestionCheckpoint.pages_done, excluded.pages_done),
        "items_done": func.greatest(IngestionCheckpoint.items_done, excluded.items_done),
        "last_created_utc": case(
            (newer, excluded.last_created_utc), else_=IngestionCheckpoint.last_created_utc
        ),
        "last_post_id": case(
            (newer, excluded.last_post_id), else_=IngestionCheckpoint.last_post_id
        ),
    }
    await session.execute(
        stmt.on_conflict_do_update(
            index_elements=[
                IngestionCheckpoint.job_id,
                IngestionCheckpoint.subreddit,
                IngestionCheckpoint.scope,
            ],
            set_=set_,
        )
    )


async def clear_cursor(
    session: AsyncSession, job_id: uuid.UUID, subreddit: str, scope: str = "default"
) -> None:
    """Reset pagination for the next run while keeping the watermark."""
    await save_checkpoint(
        session, job_id, subreddit, scope=scope, cursor=None, exhausted=False
    )


async def list_checkpoints(
    session: AsyncSession, job_id: uuid.UUID
) -> list[IngestionCheckpoint]:
    result = await session.execute(
        select(IngestionCheckpoint)
        .where(IngestionCheckpoint.job_id == job_id)
        .order_by(IngestionCheckpoint.subreddit, IngestionCheckpoint.scope)
    )
    return list(result.scalars().all())
