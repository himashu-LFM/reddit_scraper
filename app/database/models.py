"""SQLAlchemy 2.x models.

Index rationale is inline: every non-obvious index states the query it serves,
because an unused index is pure write-amplification cost.
"""

from __future__ import annotations

import enum
import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


TS = DateTime(timezone=True)


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------
class JobType(str, enum.Enum):
    SUBREDDIT_INCREMENTAL = "SUBREDDIT_INCREMENTAL"
    SUBREDDIT_HISTORICAL = "SUBREDDIT_HISTORICAL"
    SEARCH = "SEARCH"
    COMMENT_SYNC = "COMMENT_SYNC"
    REFRESH = "REFRESH"


class JobStatus(str, enum.Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class SortType(str, enum.Enum):
    NEW = "new"
    HOT = "hot"
    TOP = "top"
    RISING = "rising"


TERMINAL_STATUSES = {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}

_job_type_enum = Enum(JobType, name="job_type", native_enum=True, validate_strings=True)
_job_status_enum = Enum(JobStatus, name="job_status", native_enum=True, validate_strings=True)


# ---------------------------------------------------------------------------
# Reference entities
# ---------------------------------------------------------------------------
class Subreddit(Base):
    __tablename__ = "subreddits"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, index=True)
    reddit_id: Mapped[str | None] = mapped_column(String(32))
    title: Mapped[str | None] = mapped_column(Text)
    public_description: Mapped[str | None] = mapped_column(Text)
    subscribers: Mapped[int | None] = mapped_column(Integer)
    created_utc: Mapped[datetime | None] = mapped_column(TS)
    over_18: Mapped[bool | None] = mapped_column(Boolean)
    subreddit_type: Mapped[str | None] = mapped_column(String(32))
    raw_json: Mapped[dict | None] = mapped_column(JSONB)
    metadata_fetched_at: Mapped[datetime | None] = mapped_column(TS)
    first_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    last_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())


class Author(Base):
    __tablename__ = "authors"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    reddit_id: Mapped[str | None] = mapped_column(String(32))
    post_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    comment_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    first_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    last_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())


# ---------------------------------------------------------------------------
# Content
# ---------------------------------------------------------------------------
class Post(Base):
    __tablename__ = "posts"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    # Reddit's base-36 id ("1a2b3c"), globally unique -> the dedup key.
    reddit_id: Mapped[str] = mapped_column(String(32), nullable=False, unique=True)
    name: Mapped[str | None] = mapped_column(String(48))  # fullname, e.g. t3_1a2b3c

    subreddit: Mapped[str] = mapped_column(String(128), nullable=False)
    subreddit_id: Mapped[str | None] = mapped_column(String(32))
    author: Mapped[str | None] = mapped_column(String(128))

    title: Mapped[str | None] = mapped_column(Text)
    selftext: Mapped[str | None] = mapped_column(Text)
    url: Mapped[str | None] = mapped_column(Text)
    permalink: Mapped[str | None] = mapped_column(Text)
    domain: Mapped[str | None] = mapped_column(String(256))

    created_utc: Mapped[datetime] = mapped_column(TS, nullable=False)
    edited_utc: Mapped[datetime | None] = mapped_column(TS)

    score: Mapped[int | None] = mapped_column(Integer)
    upvote_ratio: Mapped[float | None] = mapped_column(Float)
    num_comments: Mapped[int | None] = mapped_column(Integer)

    is_self: Mapped[bool | None] = mapped_column(Boolean)
    is_video: Mapped[bool | None] = mapped_column(Boolean)
    is_original_content: Mapped[bool | None] = mapped_column(Boolean)
    over_18: Mapped[bool | None] = mapped_column(Boolean)
    spoiler: Mapped[bool | None] = mapped_column(Boolean)
    stickied: Mapped[bool | None] = mapped_column(Boolean)
    locked: Mapped[bool | None] = mapped_column(Boolean)
    archived: Mapped[bool | None] = mapped_column(Boolean)

    distinguished: Mapped[str | None] = mapped_column(String(32))
    flair: Mapped[str | None] = mapped_column(Text)
    thumbnail: Mapped[str | None] = mapped_column(Text)
    media: Mapped[dict | None] = mapped_column(JSONB)
    post_hint: Mapped[str | None] = mapped_column(String(64))

    raw_json: Mapped[dict | None] = mapped_column(JSONB)

    deleted: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")
    removed: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")

    comments_synced_at: Mapped[datetime | None] = mapped_column(TS)
    comments_synced_count: Mapped[int | None] = mapped_column(Integer)
    purged_at: Mapped[datetime | None] = mapped_column(TS)  # soft delete (retention)

    first_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    last_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())

    __table_args__ = (
        # Feed queries: "latest posts in r/x" and range scans by date.
        Index("ix_posts_subreddit_created", "subreddit", "created_utc"),
        # Ranking queries: "top posts in r/x". DESC matches the natural sort order.
        Index("ix_posts_subreddit_score", "subreddit", "score"),
        # Global chronological listing across all subreddits.
        Index("ix_posts_created_utc", "created_utc"),
        # Author lookups; partial because ~every deleted post shares '[deleted]'
        # and indexing that giant low-selectivity bucket is wasted space.
        Index("ix_posts_author", "author", postgresql_where=text("NOT deleted")),
        # Drives COMMENT_SYNC candidate selection (posts needing a comment pass).
        Index("ix_posts_comments_sync", "comments_synced_at", "num_comments"),
        CheckConstraint("char_length(reddit_id) > 0", name="ck_posts_reddit_id_nonempty"),
    )


class Comment(Base):
    __tablename__ = "comments"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    reddit_id: Mapped[str] = mapped_column(String(32), nullable=False, unique=True)
    name: Mapped[str | None] = mapped_column(String(48))

    # Reddit base-36 post id (t3 stripped). No FK: comments can legitimately
    # arrive before their post row when a search job matches a comment permalink.
    post_id: Mapped[str] = mapped_column(String(32), nullable=False)
    parent_id: Mapped[str | None] = mapped_column(String(48))  # fullname (t1_/t3_)

    subreddit: Mapped[str | None] = mapped_column(String(128))
    author: Mapped[str | None] = mapped_column(String(128))
    body: Mapped[str | None] = mapped_column(Text)

    created_utc: Mapped[datetime] = mapped_column(TS, nullable=False)
    edited_utc: Mapped[datetime | None] = mapped_column(TS)

    score: Mapped[int | None] = mapped_column(Integer)
    is_submitter: Mapped[bool | None] = mapped_column(Boolean)
    stickied: Mapped[bool | None] = mapped_column(Boolean)
    distinguished: Mapped[str | None] = mapped_column(String(32))
    depth: Mapped[int | None] = mapped_column(Integer)
    permalink: Mapped[str | None] = mapped_column(Text)

    deleted: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")
    removed: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")

    raw_json: Mapped[dict | None] = mapped_column(JSONB)
    purged_at: Mapped[datetime | None] = mapped_column(TS)

    first_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    last_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())

    __table_args__ = (
        # "all comments on post X, in order" — the single hottest comment query.
        Index("ix_comments_post_created", "post_id", "created_utc"),
        Index("ix_comments_created_utc", "created_utc"),
        Index("ix_comments_subreddit_created", "subreddit", "created_utc"),
        Index("ix_comments_author", "author", postgresql_where=text("NOT deleted")),
    )


class SearchMatch(Base):
    """Which keyword/query surfaced which post. Many-to-many by design: one post
    can match several keywords, and re-running a search must not duplicate rows."""

    __tablename__ = "search_matches"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_jobs.id", ondelete="SET NULL")
    )
    keyword: Mapped[str] = mapped_column(String(256), nullable=False)
    query: Mapped[str] = mapped_column(Text, nullable=False)
    subreddit: Mapped[str | None] = mapped_column(String(128))
    post_id: Mapped[str] = mapped_column(String(32), nullable=False)
    post_created_utc: Mapped[datetime | None] = mapped_column(TS)
    first_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    last_seen_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())

    __table_args__ = (
        UniqueConstraint("keyword", "post_id", name="uq_search_match_keyword_post"),
        Index("ix_search_matches_keyword", "keyword", "post_created_utc"),
    )


# ---------------------------------------------------------------------------
# Job control
# ---------------------------------------------------------------------------
class IngestionJob(Base):
    __tablename__ = "ingestion_jobs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    job_type: Mapped[JobType] = mapped_column(_job_type_enum, nullable=False)
    status: Mapped[JobStatus] = mapped_column(
        _job_status_enum, nullable=False, default=JobStatus.PENDING
    )

    subreddits: Mapped[list[str] | None] = mapped_column(ARRAY(String(128)))
    keywords: Mapped[list[str] | None] = mapped_column(ARRAY(String(256)))
    start_date: Mapped[datetime | None] = mapped_column(TS)
    end_date: Mapped[datetime | None] = mapped_column(TS)
    include_comments: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")
    sort_type: Mapped[str | None] = mapped_column(String(16))
    time_filter: Mapped[str | None] = mapped_column(String(16))
    max_items_per_target: Mapped[int | None] = mapped_column(Integer)

    # sha256 of the normalized job spec -> re-submitting returns the same job.
    idempotency_key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    schedule_cron: Mapped[str | None] = mapped_column(String(128))
    run_after: Mapped[datetime | None] = mapped_column(TS)

    total_fetched: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    total_inserted: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    total_updated: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    total_duplicates: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    total_errors: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    comments_fetched: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    comments_inserted: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    failed_record_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    failed_request_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    api_requests_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")

    attempt: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    worker_id: Mapped[str | None] = mapped_column(String(128))
    heartbeat_at: Mapped[datetime | None] = mapped_column(TS)
    cancel_requested: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="false"
    )

    started_at: Mapped[datetime | None] = mapped_column(TS)
    completed_at: Mapped[datetime | None] = mapped_column(TS)
    last_error: Mapped[str | None] = mapped_column(Text)
    notes: Mapped[dict | None] = mapped_column(JSONB)  # coverage report, warnings

    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        TS, default=utcnow, server_default=func.now(), onupdate=utcnow
    )

    __table_args__ = (
        # The worker's claim query: WHERE status=PENDING ORDER BY created_at.
        Index("ix_jobs_status_created", "status", "created_at"),
        Index("ix_jobs_created_at", "created_at"),
        # Stale-job reaper: WHERE status=RUNNING AND heartbeat_at < cutoff.
        Index("ix_jobs_heartbeat", "heartbeat_at", postgresql_where=text("status = 'RUNNING'")),
    )


class IngestionCheckpoint(Base):
    """Resume position. Written in the same transaction as the rows it covers."""

    __tablename__ = "ingestion_checkpoints"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_jobs.id", ondelete="CASCADE"), nullable=False
    )
    subreddit: Mapped[str] = mapped_column(String(128), nullable=False)
    # Distinguishes checkpoints within one job: "new", "top:all", "search:AI agents".
    scope: Mapped[str] = mapped_column(String(128), nullable=False, server_default="default")

    last_post_id: Mapped[str | None] = mapped_column(String(32))
    last_created_utc: Mapped[datetime | None] = mapped_column(TS)
    cursor: Mapped[str | None] = mapped_column(String(64))  # Reddit `after` fullname
    pages_done: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    items_done: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    exhausted: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")
    last_successful_request: Mapped[datetime | None] = mapped_column(TS)
    updated_at: Mapped[datetime] = mapped_column(
        TS, default=utcnow, server_default=func.now(), onupdate=utcnow
    )

    __table_args__ = (
        UniqueConstraint("job_id", "subreddit", "scope", name="uq_checkpoint_job_sub_scope"),
        Index("ix_checkpoints_job_id", "job_id"),
        # Cross-job resume: a new incremental job inherits the newest position
        # already collected for that subreddit instead of re-walking history.
        Index("ix_checkpoints_sub_scope", "subreddit", "scope", "last_created_utc"),
    )


# ---------------------------------------------------------------------------
# Raw layer + observability
# ---------------------------------------------------------------------------
class RawRedditResponse(Base):
    __tablename__ = "raw_reddit_responses"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_jobs.id", ondelete="SET NULL")
    )
    endpoint: Mapped[str] = mapped_column(Text, nullable=False)
    request_params: Mapped[dict | None] = mapped_column(JSONB)
    response_json: Mapped[dict | None] = mapped_column(JSONB)
    status_code: Mapped[int | None] = mapped_column(Integer)
    received_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())

    # Only index received_at: the retention sweeper is the sole reader.
    __table_args__ = (Index("ix_raw_received_at", "received_at"),)


class ApiRequest(Base):
    __tablename__ = "api_requests"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_jobs.id", ondelete="SET NULL")
    )
    endpoint: Mapped[str] = mapped_column(Text, nullable=False)
    method: Mapped[str] = mapped_column(String(8), nullable=False, server_default="GET")
    started_at: Mapped[datetime] = mapped_column(TS, nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(TS)
    status_code: Mapped[int | None] = mapped_column(Integer)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    response_size: Mapped[int | None] = mapped_column(Integer)
    error_type: Mapped[str | None] = mapped_column(String(64))
    rate_limited: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")
    cached: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")

    __table_args__ = (
        Index("ix_api_requests_started", "started_at"),
        Index("ix_api_requests_job", "job_id"),
    )


class IngestionError(Base):
    __tablename__ = "ingestion_errors"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_jobs.id", ondelete="CASCADE")
    )
    stage: Mapped[str] = mapped_column(String(64), nullable=False)
    error_type: Mapped[str] = mapped_column(String(128), nullable=False)
    message: Mapped[str | None] = mapped_column(Text)
    context: Mapped[dict | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())

    __table_args__ = (Index("ix_errors_job_created", "job_id", "created_at"),)


class ResponseCache(Base):
    """TTL cache in Postgres. Exists so the system needs no Redis."""

    __tablename__ = "response_cache"

    cache_key: Mapped[str] = mapped_column(String(200), primary_key=True)
    value: Mapped[dict] = mapped_column(JSONB, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(TS, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())

    __table_args__ = (Index("ix_cache_expires", "expires_at"),)


class ExportJob(Base):
    __tablename__ = "export_jobs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_jobs.id", ondelete="CASCADE")
    )
    entity: Mapped[str] = mapped_column(String(16), nullable=False, server_default="posts")
    format: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default="PENDING")
    filters: Mapped[dict | None] = mapped_column(JSONB)
    file_path: Mapped[str | None] = mapped_column(Text)
    row_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    byte_size: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, server_default=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(TS)

    __table_args__ = (Index("ix_export_jobs_status", "status", "created_at"),)
