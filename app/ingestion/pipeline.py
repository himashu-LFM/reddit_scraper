"""Ingestion runtime: context, batched transactional writer, and the job runner.

The transactional contract lives here. `BatchWriter.flush()` writes rows, authors,
API-request records, errors *and* the checkpoint inside a single
`session_scope()`. Either all of it lands or none of it does, so a crash can never
leave the checkpoint ahead of the data.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.database.models import IngestionJob, JobStatus, utcnow
from app.database.repositories import checkpoints as ckpt_repo
from app.database.repositories import content as content_repo
from app.database.repositories import jobs as job_repo
from app.database.repositories import observability as obs_repo
from app.database.session import session_scope
from app.reddit.client import RedditClient
from app.reddit.errors import RedditError

log = get_logger("ingestion")


class JobCancelled(Exception):
    """Raised when a cooperative cancel is observed at a checkpoint boundary."""


@dataclass
class JobStats:
    fetched: int = 0
    inserted: int = 0
    updated: int = 0
    duplicates: int = 0
    errors: int = 0
    failed_records: int = 0
    failed_requests: int = 0
    comments_fetched: int = 0
    comments_inserted: int = 0
    api_requests: int = 0

    def as_counter_deltas(self) -> dict[str, int]:
        return {
            "total_fetched": self.fetched,
            "total_inserted": self.inserted,
            "total_updated": self.updated,
            "total_duplicates": self.duplicates,
            "total_errors": self.errors,
            "failed_record_count": self.failed_records,
            "failed_request_count": self.failed_requests,
            "comments_fetched": self.comments_fetched,
            "comments_inserted": self.comments_inserted,
            "api_requests_count": self.api_requests,
        }

    def reset(self) -> None:
        for name in self.__dataclass_fields__:
            setattr(self, name, 0)


@dataclass
class IngestionContext:
    """Everything a job handler needs. Handlers never build their own client."""

    job_id: uuid.UUID
    job: IngestionJob
    client: RedditClient
    # default_factory, not default: from Python 3.11 dataclasses reject any
    # default whose type is unhashable, and pydantic models are. get_settings()
    # is lru_cached, so this still resolves to the one process-wide instance.
    settings: Settings = field(default_factory=get_settings)
    stats: JobStats = field(default_factory=JobStats)
    warnings: list[str] = field(default_factory=list)
    coverage: dict[str, Any] = field(default_factory=dict)
    _pending_errors: list[tuple[str, str, str, dict | None]] = field(default_factory=list)

    def note_error(
        self, stage: str, error_type: str, message: str, context: dict | None = None
    ) -> None:
        """Queue a structured error; written with the next flush."""
        self._pending_errors.append((stage, error_type, message, context))
        self.stats.errors += 1
        log.warning("ingestion_error", stage=stage, error=error_type, message=message)

    def take_errors(self) -> list[tuple[str, str, str, dict | None]]:
        errs, self._pending_errors = self._pending_errors, []
        return errs

    async def check_cancelled(self) -> None:
        """Heartbeat and honor a cancel request. Called between pages only, so a
        cancel never interrupts a half-written batch."""
        async with session_scope() as session:
            cancelled = await job_repo.heartbeat(session, self.job_id)
        if cancelled:
            raise JobCancelled(f"job {self.job_id} cancelled by request")


@dataclass
class _PendingCheckpoint:
    subreddit: str
    scope: str
    cursor: str | None = None
    last_post_id: str | None = None
    last_created_utc: datetime | None = None
    pages_done: int = 0
    items_done: int = 0
    exhausted: bool = False


class BatchWriter:
    """Accumulates normalized rows and flushes them atomically with a checkpoint.

    Flush happens when the buffer reaches BATCH_SIZE, or when the caller finishes a
    target. Nothing is written per-record: that is the difference between one
    transaction per 100 posts and 100 transactions.
    """

    def __init__(
        self,
        ctx: IngestionContext,
        *,
        kind: Literal["posts", "comments"] = "posts",
        batch_size: int | None = None,
    ) -> None:
        self.ctx = ctx
        self.kind = kind
        self.batch_size = batch_size or ctx.settings.batch_size
        self._rows: list[dict] = []
        self._authors: set[str] = set()
        self._search_matches: list[dict] = []
        self._checkpoint: _PendingCheckpoint | None = None
        self._post_sync_marks: list[tuple[str, int]] = []

    def stage(
        self,
        rows: list[dict],
        *,
        checkpoint: _PendingCheckpoint | None = None,
        search_matches: list[dict] | None = None,
    ) -> None:
        self._rows.extend(rows)
        self._authors.update(r["author"] for r in rows if r.get("author"))
        if search_matches:
            self._search_matches.extend(search_matches)
        if checkpoint is not None:
            self._checkpoint = checkpoint

    def mark_comments_synced(self, post_id: str, count: int) -> None:
        self._post_sync_marks.append((post_id, count))

    @property
    def pending(self) -> int:
        return len(self._rows)

    async def maybe_flush(self) -> None:
        if len(self._rows) >= self.batch_size:
            await self.flush()

    async def flush(self) -> None:
        """One transaction: rows + authors + api_requests + errors + checkpoint."""
        rows = self._rows
        checkpoint = self._checkpoint
        errors = self.ctx.take_errors()
        request_records = self.ctx.client.drain_request_log()
        matches = self._search_matches
        sync_marks = self._post_sync_marks

        if not any([rows, checkpoint, errors, request_records, matches, sync_marks]):
            return

        authors = self._authors
        self._rows = []
        self._authors = set()
        self._search_matches = []
        self._post_sync_marks = []
        self._checkpoint = None

        async with session_scope() as session:
            if rows:
                if self.kind == "posts":
                    result = await content_repo.upsert_posts(session, rows)
                    self.ctx.stats.inserted += result.inserted
                    self.ctx.stats.updated += result.updated
                    # A record we already had is, by definition, a duplicate fetch.
                    self.ctx.stats.duplicates += result.updated
                else:
                    result = await content_repo.upsert_comments(session, rows)
                    self.ctx.stats.comments_inserted += result.inserted
                await content_repo.touch_authors(session, authors)

            if matches:
                await content_repo.upsert_search_matches(session, self.ctx.job_id, matches)

            for post_id, count in sync_marks:
                await content_repo.mark_comments_synced(session, post_id, count)

            if request_records:
                self.ctx.stats.api_requests += len(request_records)
                await obs_repo.record_api_requests(
                    session, [r.as_row() | {"job_id": self.ctx.job_id} for r in request_records]
                )

            for stage, error_type, message, context in errors:
                await job_repo.record_error(
                    session, self.ctx.job_id, stage, error_type, message, context
                )

            if checkpoint is not None:
                # Same transaction as the rows above — this is the invariant that
                # makes restart-after-crash safe.
                await ckpt_repo.save_checkpoint(
                    session,
                    self.ctx.job_id,
                    checkpoint.subreddit,
                    scope=checkpoint.scope,
                    cursor=checkpoint.cursor,
                    last_post_id=checkpoint.last_post_id,
                    last_created_utc=checkpoint.last_created_utc,
                    pages_done=checkpoint.pages_done,
                    items_done=checkpoint.items_done,
                    exhausted=checkpoint.exhausted,
                )

            await job_repo.update_counters(
                session, self.ctx.job_id, **self.ctx.stats.as_counter_deltas()
            )
            self.ctx.stats.reset()


async def finalize_job(
    job_id: uuid.UUID,
    status: JobStatus,
    *,
    error: str | None = None,
    notes: dict | None = None,
) -> None:
    async with session_scope() as session:
        await job_repo.set_status(session, job_id, status, error=error, notes=notes)


def summarize_reddit_error(exc: BaseException) -> str:
    if isinstance(exc, RedditError):
        return f"{exc.error_type}: {exc.message}"
    return f"{type(exc).__name__}: {exc}"


def coverage_notes(ctx: IngestionContext) -> dict[str, Any]:
    notes: dict[str, Any] = {}
    if ctx.coverage:
        notes["coverage"] = ctx.coverage
    if ctx.warnings:
        notes["warnings"] = ctx.warnings[:50]
    notes["finished_at"] = utcnow().isoformat()
    return notes
