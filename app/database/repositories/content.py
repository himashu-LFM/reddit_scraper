"""Bulk, idempotent writes for posts / comments / search matches.

Every write is `INSERT ... ON CONFLICT (reddit_id) DO UPDATE`, so running the same
job twice produces the same rows. Insert-vs-update is distinguished with the
Postgres `xmax = 0` trick in RETURNING, which gives exact counters without a
second round trip.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import Select, delete, func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import Author, Comment, Post, SearchMatch, Subreddit, utcnow


@dataclass(slots=True)
class UpsertResult:
    inserted: int = 0
    updated: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated

    def merge(self, other: UpsertResult) -> UpsertResult:
        return UpsertResult(self.inserted + other.inserted, self.updated + other.updated)


# Columns that must never be clobbered on conflict.
_POST_IMMUTABLE = {"id", "reddit_id", "first_seen_at"}
_COMMENT_IMMUTABLE = {"id", "reddit_id", "first_seen_at", "post_id"}


def _post_update_map(stmt) -> dict:
    """Build the DO UPDATE SET clause for posts.

    Rules that matter:
      * `first_seen_at` is preserved (it records first observation, not last).
      * A tombstone must not erase real content: if the new selftext is
        '[deleted]'/'[removed]' but we already stored a real body, keep the body
        and only flip the state flags. Reddit blanks these fields on removal.
      * `comments_synced_at` is owned by the comment pipeline, never by a post
        listing refresh.
    """
    excluded = stmt.excluded
    updates = {
        col.name: getattr(excluded, col.name)
        for col in Post.__table__.columns
        if col.name not in _POST_IMMUTABLE
        and col.name not in {"selftext", "comments_synced_at", "comments_synced_count", "purged_at"}
    }
    updates["selftext"] = func.coalesce(
        func.nullif(func.nullif(excluded.selftext, "[deleted]"), "[removed]"),
        Post.__table__.c.selftext,
        excluded.selftext,
    )
    updates["last_seen_at"] = excluded.last_seen_at
    return updates


def _comment_update_map(stmt) -> dict:
    excluded = stmt.excluded
    updates = {
        col.name: getattr(excluded, col.name)
        for col in Comment.__table__.columns
        if col.name not in _COMMENT_IMMUTABLE and col.name not in {"body", "purged_at"}
    }
    updates["body"] = func.coalesce(
        func.nullif(func.nullif(excluded.body, "[deleted]"), "[removed]"),
        Comment.__table__.c.body,
        excluded.body,
    )
    return updates


async def upsert_posts(session: AsyncSession, rows: Sequence[dict]) -> UpsertResult:
    """Bulk upsert one batch. `rows` should be BATCH_SIZE-sized, not unbounded."""
    if not rows:
        return UpsertResult()

    # Guard against a single batch containing the same reddit_id twice: Postgres
    # rejects "ON CONFLICT DO UPDATE command cannot affect row a second time".
    deduped: dict[str, dict] = {}
    for row in rows:
        deduped[row["reddit_id"]] = row

    stmt = pg_insert(Post).values(list(deduped.values()))
    # `xmax = 0` is true only for a freshly inserted row, so this distinguishes
    # inserts from conflict-updates without a second round trip.
    returning_stmt = stmt.on_conflict_do_update(
        index_elements=[Post.reddit_id], set_=_post_update_map(stmt)
    ).returning(text("(xmax = 0) AS was_inserted"))

    result = await session.execute(returning_stmt)
    flags = [bool(r[0]) for r in result.fetchall()]
    return UpsertResult(inserted=sum(flags), updated=len(flags) - sum(flags))


async def upsert_comments(session: AsyncSession, rows: Sequence[dict]) -> UpsertResult:
    if not rows:
        return UpsertResult()

    deduped: dict[str, dict] = {row["reddit_id"]: row for row in rows}
    stmt = pg_insert(Comment).values(list(deduped.values()))
    returning_stmt = stmt.on_conflict_do_update(
        index_elements=[Comment.reddit_id], set_=_comment_update_map(stmt)
    ).returning(text("(xmax = 0) AS was_inserted"))

    result = await session.execute(returning_stmt)
    flags = [bool(r[0]) for r in result.fetchall()]
    return UpsertResult(inserted=sum(flags), updated=len(flags) - sum(flags))


async def upsert_search_matches(
    session: AsyncSession,
    job_id: uuid.UUID | None,
    matches: Sequence[dict],
) -> int:
    if not matches:
        return 0
    deduped = {(m["keyword"], m["post_id"]): {**m, "job_id": job_id} for m in matches}
    stmt = pg_insert(SearchMatch).values(list(deduped.values()))
    stmt = stmt.on_conflict_do_update(
        index_elements=[SearchMatch.keyword, SearchMatch.post_id],
        set_={"last_seen_at": stmt.excluded.last_seen_at, "query": stmt.excluded.query},
    )
    await session.execute(stmt)
    return len(deduped)


async def upsert_subreddit(session: AsyncSession, row: dict) -> None:
    stmt = pg_insert(Subreddit).values(**row)
    updates = {
        c.name: getattr(stmt.excluded, c.name)
        for c in Subreddit.__table__.columns
        if c.name not in {"id", "name", "first_seen_at"}
    }
    await session.execute(
        stmt.on_conflict_do_update(index_elements=[Subreddit.name], set_=updates)
    )


async def touch_authors(session: AsyncSession, usernames: Iterable[str]) -> None:
    """Track authors seen. '[deleted]' is skipped — it is not a real account."""
    names = {u for u in usernames if u and u not in ("[deleted]", "[removed]")}
    if not names:
        return
    now = utcnow()
    stmt = pg_insert(Author).values([{"username": n, "last_seen_at": now} for n in names])
    await session.execute(
        stmt.on_conflict_do_update(
            index_elements=[Author.username], set_={"last_seen_at": stmt.excluded.last_seen_at}
        )
    )


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------
async def existing_post_ids(session: AsyncSession, reddit_ids: Sequence[str]) -> set[str]:
    """Which of these ids do we already have? Used to skip needless work."""
    if not reddit_ids:
        return set()
    result = await session.execute(
        select(Post.reddit_id).where(Post.reddit_id.in_(list(reddit_ids)))
    )
    return set(result.scalars().all())


async def posts_needing_comment_sync(
    session: AsyncSession,
    subreddits: Sequence[str] | None,
    limit: int,
    min_age_seconds: int,
    post_ids: Sequence[str] | None = None,
) -> list[tuple[str, int | None]]:
    """Candidates for a comment pass.

    Cost rule: only fetch comments for posts never synced, or whose comment count
    changed since the last sync. Re-pulling an unchanged thread is the most
    expensive mistake this system can make.
    """
    stmt = select(Post.reddit_id, Post.num_comments).where(Post.purged_at.is_(None))
    if post_ids:
        stmt = stmt.where(Post.reddit_id.in_(list(post_ids)))
    if subreddits:
        stmt = stmt.where(Post.subreddit.in_(list(subreddits)))
    cutoff = utcnow() - timedelta(seconds=min_age_seconds)
    stmt = stmt.where(
        (Post.comments_synced_at.is_(None))
        | (
            (Post.comments_synced_at < cutoff)
            & (func.coalesce(Post.num_comments, 0) != func.coalesce(Post.comments_synced_count, 0))
        )
    )
    stmt = stmt.where(func.coalesce(Post.num_comments, 0) > 0)
    stmt = stmt.order_by(Post.created_utc.desc()).limit(limit)
    result = await session.execute(stmt)
    return [(row[0], row[1]) for row in result.all()]


async def mark_comments_synced(
    session: AsyncSession, post_id: str, count: int
) -> None:
    await session.execute(
        update(Post)
        .where(Post.reddit_id == post_id)
        .values(comments_synced_at=utcnow(), comments_synced_count=count)
    )


async def recently_synced_post_ids(
    session: AsyncSession, reddit_ids: Sequence[str], min_seconds: int
) -> set[str]:
    """Posts refreshed within the window — safe to skip on a REFRESH pass."""
    if not reddit_ids:
        return set()
    cutoff = utcnow() - timedelta(seconds=min_seconds)
    result = await session.execute(
        select(Post.reddit_id).where(
            Post.reddit_id.in_(list(reddit_ids)), Post.last_seen_at >= cutoff
        )
    )
    return set(result.scalars().all())


async def stale_post_ids_for_refresh(
    session: AsyncSession, subreddits: Sequence[str] | None, limit: int, min_seconds: int
) -> list[str]:
    cutoff = utcnow() - timedelta(seconds=min_seconds)
    stmt = select(Post.reddit_id).where(Post.last_seen_at < cutoff, Post.purged_at.is_(None))
    if subreddits:
        stmt = stmt.where(Post.subreddit.in_(list(subreddits)))
    stmt = stmt.order_by(Post.last_seen_at.asc()).limit(limit)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def newest_post_for_subreddit(
    session: AsyncSession, subreddit: str
) -> tuple[str, datetime] | None:
    """Seed a fresh job's checkpoint from data already collected by other jobs."""
    result = await session.execute(
        select(Post.reddit_id, Post.created_utc)
        .where(func.lower(Post.subreddit) == subreddit.lower())
        .order_by(Post.created_utc.desc())
        .limit(1)
    )
    row = result.first()
    return (row[0], row[1]) if row else None


# ---------------------------------------------------------------------------
# Retention
# ---------------------------------------------------------------------------
async def soft_purge_posts(session: AsyncSession, older_than: datetime) -> int:
    """Soft delete only: normalized data is never hard-deleted automatically."""
    result = await session.execute(
        update(Post)
        .where(Post.created_utc < older_than, Post.purged_at.is_(None))
        .values(purged_at=utcnow(), selftext=None, raw_json=None, media=None)
    )
    return result.rowcount or 0


async def soft_purge_comments(session: AsyncSession, older_than: datetime) -> int:
    result = await session.execute(
        update(Comment)
        .where(Comment.created_utc < older_than, Comment.purged_at.is_(None))
        .values(purged_at=utcnow(), body=None, raw_json=None)
    )
    return result.rowcount or 0


async def delete_orphan_search_matches(session: AsyncSession) -> int:
    result = await session.execute(
        delete(SearchMatch).where(
            ~SearchMatch.post_id.in_(select(Post.reddit_id))
        )
    )
    return result.rowcount or 0


def apply_cursor(stmt: Select, cursor_col, id_col, cursor: tuple | None, descending: bool):
    """Keyset pagination helper: (sort_value, id) tuple comparison.

    Offsets are never exposed — at a million rows OFFSET is a sequential scan.
    """
    if cursor is None:
        return stmt
    value, row_id = cursor
    if descending:
        return stmt.where(
            (cursor_col < value) | ((cursor_col == value) & (id_col < row_id))
        )
    return stmt.where((cursor_col > value) | ((cursor_col == value) & (id_col > row_id)))
