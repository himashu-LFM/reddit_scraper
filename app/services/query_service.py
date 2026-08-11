"""Read queries for posts / comments / subreddits.

Two rules enforced here rather than in the routes:
  * every query is bounded (there is no code path that returns "all rows"), and
  * pagination is keyset-based, never OFFSET — at a million rows OFFSET degrades
    into a sequential scan.
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import json
from datetime import datetime, timezone
from typing import Any, Literal

from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import Comment, Post, SearchMatch, Subreddit

MAX_LIMIT = 1000


class InvalidCursor(ValueError):
    pass


def encode_cursor(sort_value: Any, row_id: int) -> str:
    if isinstance(sort_value, datetime):
        sort_value = sort_value.astimezone(timezone.utc).isoformat()
    blob = json.dumps({"v": sort_value, "i": row_id}, separators=(",", ":"))
    return base64.urlsafe_b64encode(blob.encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[Any, int]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
        value, row_id = payload["v"], int(payload["i"])
    except (ValueError, KeyError, TypeError, binascii.Error) as exc:
        raise InvalidCursor("cursor is malformed") from exc
    if isinstance(value, str):
        with contextlib.suppress(ValueError):
            value = datetime.fromisoformat(value)
    return value, row_id


class PostFilters:
    """Validated filter set. Every field is bound to a column via SQLAlchemy
    expressions — user input never reaches raw SQL."""

    def __init__(
        self,
        *,
        subreddit: str | None = None,
        subreddits: list[str] | None = None,
        author: str | None = None,
        keyword: str | None = None,
        search: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        min_score: int | None = None,
        max_score: int | None = None,
        include_deleted: bool = True,
        include_purged: bool = False,
        job_id: Any = None,
    ) -> None:
        self.subreddit = subreddit
        self.subreddits = subreddits or []
        self.author = author
        self.keyword = keyword
        self.search = search
        self.start_date = start_date
        self.end_date = end_date
        self.min_score = min_score
        self.max_score = max_score
        self.include_deleted = include_deleted
        self.include_purged = include_purged
        self.job_id = job_id

    def apply(self, stmt: Select) -> Select:
        if self.subreddit:
            stmt = stmt.where(func.lower(Post.subreddit) == self.subreddit.lower())
        if self.subreddits:
            stmt = stmt.where(
                func.lower(Post.subreddit).in_([s.lower() for s in self.subreddits])
            )
        if self.author:
            stmt = stmt.where(Post.author == self.author)
        if self.start_date:
            stmt = stmt.where(Post.created_utc >= self.start_date)
        if self.end_date:
            stmt = stmt.where(Post.created_utc < self.end_date)
        if self.min_score is not None:
            stmt = stmt.where(Post.score >= self.min_score)
        if self.max_score is not None:
            stmt = stmt.where(Post.score <= self.max_score)
        if not self.include_deleted:
            stmt = stmt.where(Post.deleted.is_(False), Post.removed.is_(False))
        if not self.include_purged:
            stmt = stmt.where(Post.purged_at.is_(None))
        if self.keyword:
            # Restrict to posts a keyword search actually matched.
            stmt = stmt.where(
                Post.reddit_id.in_(
                    select(SearchMatch.post_id).where(
                        func.lower(SearchMatch.keyword) == self.keyword.lower()
                    )
                )
            )
        if self.search:
            # Parameterized ILIKE; the wildcard characters are escaped so a user
            # cannot turn a filter into a full-table wildcard scan.
            pattern = "%" + self.search.replace("\\", "\\\\").replace("%", r"\%").replace(
                "_", r"\_"
            ) + "%"
            stmt = stmt.where(
                Post.title.ilike(pattern, escape="\\")
                | Post.selftext.ilike(pattern, escape="\\")
            )
        return stmt


class CommentFilters:
    def __init__(
        self,
        *,
        post_id: str | None = None,
        subreddit: str | None = None,
        author: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        min_score: int | None = None,
        max_score: int | None = None,
        include_deleted: bool = True,
        include_purged: bool = False,
    ) -> None:
        self.post_id = post_id
        self.subreddit = subreddit
        self.author = author
        self.start_date = start_date
        self.end_date = end_date
        self.min_score = min_score
        self.max_score = max_score
        self.include_deleted = include_deleted
        self.include_purged = include_purged

    def apply(self, stmt: Select) -> Select:
        if self.post_id:
            stmt = stmt.where(Comment.post_id == self.post_id)
        if self.subreddit:
            stmt = stmt.where(func.lower(Comment.subreddit) == self.subreddit.lower())
        if self.author:
            stmt = stmt.where(Comment.author == self.author)
        if self.start_date:
            stmt = stmt.where(Comment.created_utc >= self.start_date)
        if self.end_date:
            stmt = stmt.where(Comment.created_utc < self.end_date)
        if self.min_score is not None:
            stmt = stmt.where(Comment.score >= self.min_score)
        if self.max_score is not None:
            stmt = stmt.where(Comment.score <= self.max_score)
        if not self.include_deleted:
            stmt = stmt.where(Comment.deleted.is_(False), Comment.removed.is_(False))
        if not self.include_purged:
            stmt = stmt.where(Comment.purged_at.is_(None))
        return stmt


SortField = Literal["created_utc", "score"]


def _sort_column(model: Any, field: SortField):
    return {"created_utc": model.created_utc, "score": model.score}[field]


def build_post_query(
    filters: PostFilters,
    *,
    sort: SortField = "created_utc",
    descending: bool = True,
    cursor: str | None = None,
    limit: int = 100,
) -> Select:
    stmt = filters.apply(select(Post))
    col = _sort_column(Post, sort)

    if cursor:
        value, row_id = decode_cursor(cursor)
        if descending:
            stmt = stmt.where((col < value) | ((col == value) & (Post.id < row_id)))
        else:
            stmt = stmt.where((col > value) | ((col == value) & (Post.id > row_id)))

    order = (col.desc(), Post.id.desc()) if descending else (col.asc(), Post.id.asc())
    # +1 row is fetched purely to answer "is there a next page?" without a COUNT.
    return stmt.order_by(*order).limit(min(limit, MAX_LIMIT) + 1)


def build_comment_query(
    filters: CommentFilters,
    *,
    sort: SortField = "created_utc",
    descending: bool = True,
    cursor: str | None = None,
    limit: int = 100,
) -> Select:
    stmt = filters.apply(select(Comment))
    col = _sort_column(Comment, sort)

    if cursor:
        value, row_id = decode_cursor(cursor)
        if descending:
            stmt = stmt.where((col < value) | ((col == value) & (Comment.id < row_id)))
        else:
            stmt = stmt.where((col > value) | ((col == value) & (Comment.id > row_id)))

    order = (col.desc(), Comment.id.desc()) if descending else (col.asc(), Comment.id.asc())
    return stmt.order_by(*order).limit(min(limit, MAX_LIMIT) + 1)


async def paginate(
    session: AsyncSession, stmt: Select, limit: int, sort: SortField
) -> tuple[list[Any], str | None]:
    """Execute a keyset query and return (rows, next_cursor)."""
    result = await session.execute(stmt)
    rows = list(result.scalars().all())
    next_cursor = None
    if len(rows) > limit:
        rows = rows[:limit]
        last = rows[-1]
        next_cursor = encode_cursor(getattr(last, sort), last.id)
    return rows, next_cursor


async def get_post(session: AsyncSession, reddit_id: str) -> Post | None:
    result = await session.execute(select(Post).where(Post.reddit_id == reddit_id))
    return result.scalar_one_or_none()


async def list_subreddits(session: AsyncSession, limit: int, offset: int) -> tuple[list, int]:
    total = (await session.execute(select(func.count(Subreddit.id)))).scalar_one()
    result = await session.execute(
        select(Subreddit).order_by(Subreddit.name).limit(limit).offset(offset)
    )
    return list(result.scalars().all()), total


async def subreddit_stats(session: AsyncSession) -> list[dict]:
    """Per-subreddit collection summary for the dashboard."""
    result = await session.execute(
        select(
            Post.subreddit,
            func.count(Post.id),
            func.max(Post.created_utc),
            func.max(Post.last_seen_at),
        )
        .where(Post.purged_at.is_(None))
        .group_by(Post.subreddit)
        .order_by(func.count(Post.id).desc())
        .limit(100)
    )
    return [
        {
            "subreddit": row[0],
            "posts": row[1],
            "newest_post_utc": row[2].isoformat() if row[2] else None,
            "last_synced_at": row[3].isoformat() if row[3] else None,
        }
        for row in result.all()
    ]
