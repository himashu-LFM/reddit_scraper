"""Request/response models. Validation happens here, before anything else runs."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.database.models import JobStatus, JobType
from app.reddit.models import SUBREDDIT_RE

MAX_SUBREDDITS_PER_JOB = 50
MAX_KEYWORDS_PER_JOB = 50


class JobCreateRequest(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "subreddits": ["technology", "programming"],
                    "include_comments": True,
                },
                {
                    "subreddits": ["programming", "artificialintelligence", "LocalLLaMA"],
                    "keywords": ["AI agents", "Claude Code", "MCP", "LangChain"],
                    "include_comments": False,
                },
                {
                    "subreddits": ["technology"],
                    "start_date": "2026-01-01T00:00:00Z",
                    "end_date": "2026-08-01T00:00:00Z",
                    "include_comments": True,
                    "sort_type": "new",
                },
            ]
        }
    )

    subreddits: list[str] = Field(
        default_factory=list,
        max_length=MAX_SUBREDDITS_PER_JOB,
        description="Subreddit names without the `r/` prefix.",
    )
    keywords: list[str] = Field(
        default_factory=list,
        max_length=MAX_KEYWORDS_PER_JOB,
        description="Supplying keywords makes this a SEARCH job.",
    )
    start_date: datetime | None = Field(
        default=None,
        description=(
            "Presence of start_date requests a historical backfill. Reddit's Data "
            "API cannot serve unlimited history — see the `notes.coverage` block on "
            "the finished job for what was actually reachable."
        ),
    )
    end_date: datetime | None = None
    include_comments: bool = Field(
        default=False,
        description="Comments are the most expensive data to collect; opt in deliberately.",
    )
    sort_type: Literal["new", "hot", "top", "rising"] = "new"
    time_filter: Literal["hour", "day", "week", "month", "year", "all"] | None = None
    job_type: JobType | None = Field(
        default=None, description="Override the inferred collection mode."
    )
    max_items_per_target: int | None = Field(default=None, ge=1, le=100_000)
    schedule: str | None = Field(
        default=None,
        description="Cron expression or a preset: 5m, 10m, 15m, 30m, hourly, daily.",
    )

    @field_validator("subreddits")
    @classmethod
    def _check_subreddits(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for item in value:
            name = (item or "").strip().lstrip("/").removeprefix("r/").strip("/")
            if not SUBREDDIT_RE.match(name):
                raise ValueError(
                    f"invalid subreddit {item!r}: 2-21 characters of letters, digits or _"
                )
            cleaned.append(name)
        return cleaned

    @field_validator("keywords")
    @classmethod
    def _check_keywords(cls, value: list[str]) -> list[str]:
        cleaned = [k.strip() for k in value if k and k.strip()]
        for keyword in cleaned:
            if len(keyword) > 256:
                raise ValueError("keyword too long (max 256 characters)")
        return cleaned

    @model_validator(mode="after")
    def _check_targets(self) -> JobCreateRequest:
        if not self.subreddits and not self.keywords:
            raise ValueError("provide at least one subreddit or keyword")
        if self.start_date and self.end_date and self.start_date >= self.end_date:
            raise ValueError("start_date must be earlier than end_date")
        if self.sort_type == "top" and self.time_filter is None:
            self.time_filter = "all"
        return self


class JobCreateResponse(BaseModel):
    job_id: uuid.UUID
    status: JobStatus
    job_type: JobType
    deduplicated: bool = Field(
        default=False,
        description="True when an identical job already existed and was returned instead.",
    )
    message: str | None = None


class JobCounters(BaseModel):
    posts_fetched: int = 0
    posts_inserted: int = 0
    posts_updated: int = 0
    duplicates: int = 0
    comments_fetched: int = 0
    comments_inserted: int = 0
    errors: int = 0
    failed_records: int = 0
    failed_requests: int = 0
    api_requests: int = 0


class CheckpointOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    subreddit: str
    scope: str
    last_post_id: str | None = None
    last_created_utc: datetime | None = None
    cursor: str | None = None
    pages_done: int = 0
    items_done: int = 0
    exhausted: bool = False
    updated_at: datetime | None = None


class ErrorOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    stage: str
    error_type: str
    message: str | None = None
    created_at: datetime


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    job_id: uuid.UUID
    job_type: JobType
    status: JobStatus
    subreddits: list[str] | None = None
    keywords: list[str] | None = None
    start_date: datetime | None = None
    end_date: datetime | None = None
    include_comments: bool = False
    sort_type: str | None = None
    schedule_cron: str | None = None
    attempt: int = 0
    counters: JobCounters
    started_at: datetime | None = None
    completed_at: datetime | None = None
    last_error: str | None = None
    notes: dict[str, Any] | None = None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_model(cls, job: Any) -> JobOut:
        return cls(
            job_id=job.id,
            job_type=job.job_type,
            status=job.status,
            subreddits=job.subreddits,
            keywords=job.keywords,
            start_date=job.start_date,
            end_date=job.end_date,
            include_comments=job.include_comments,
            sort_type=job.sort_type,
            schedule_cron=job.schedule_cron,
            attempt=job.attempt,
            counters=JobCounters(
                posts_fetched=job.total_fetched,
                posts_inserted=job.total_inserted,
                posts_updated=job.total_updated,
                duplicates=job.total_duplicates,
                comments_fetched=job.comments_fetched,
                comments_inserted=job.comments_inserted,
                errors=job.total_errors,
                failed_records=job.failed_record_count,
                failed_requests=job.failed_request_count,
                api_requests=job.api_requests_count,
            ),
            started_at=job.started_at,
            completed_at=job.completed_at,
            last_error=job.last_error,
            notes=job.notes,
            created_at=job.created_at,
            updated_at=job.updated_at,
        )


class JobDetailOut(JobOut):
    checkpoints: list[CheckpointOut] = Field(default_factory=list)
    recent_errors: list[ErrorOut] = Field(default_factory=list)


class JobListOut(BaseModel):
    items: list[JobOut]
    total: int
    limit: int
    offset: int


class PostOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    reddit_id: str
    name: str | None = None
    subreddit: str
    author: str | None = None
    title: str | None = None
    selftext: str | None = None
    url: str | None = None
    permalink: str | None = None
    domain: str | None = None
    created_utc: datetime
    edited_utc: datetime | None = None
    score: int | None = None
    upvote_ratio: float | None = None
    num_comments: int | None = None
    over_18: bool | None = None
    stickied: bool | None = None
    locked: bool | None = None
    flair: str | None = None
    post_hint: str | None = None
    deleted: bool = False
    removed: bool = False
    first_seen_at: datetime
    last_seen_at: datetime


class CommentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    reddit_id: str
    post_id: str
    parent_id: str | None = None
    subreddit: str | None = None
    author: str | None = None
    body: str | None = None
    created_utc: datetime
    edited_utc: datetime | None = None
    score: int | None = None
    is_submitter: bool | None = None
    depth: int | None = None
    permalink: str | None = None
    deleted: bool = False
    removed: bool = False
    first_seen_at: datetime
    last_seen_at: datetime


class SubredditOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    title: str | None = None
    public_description: str | None = None
    subscribers: int | None = None
    over_18: bool | None = None
    subreddit_type: str | None = None
    created_utc: datetime | None = None
    metadata_fetched_at: datetime | None = None


class CursorPage(BaseModel):
    """Cursor pagination. Database offsets are never exposed for content queries."""

    items: list[Any]
    next_cursor: str | None = None
    limit: int
    has_more: bool = False


class PostPage(CursorPage):
    items: list[PostOut]


class CommentPage(CursorPage):
    items: list[CommentOut]


class SubredditListOut(BaseModel):
    items: list[SubredditOut]
    total: int
    limit: int
    offset: int


class HealthOut(BaseModel):
    status: str
    version: str
    environment: str


class ReadinessOut(BaseModel):
    status: str
    database: bool
    reddit_configured: bool
    problems: list[str] = Field(default_factory=list)


class ExportAcceptedOut(BaseModel):
    export_id: uuid.UUID
    status: str
    message: str


class ErrorResponse(BaseModel):
    detail: str
    error_type: str | None = None
