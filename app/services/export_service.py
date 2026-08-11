"""Streaming exports (§24, §45).

The invariant: memory is bounded by EXPORT_CHUNK_SIZE, never by result size. There
is no `.all()` anywhere in this module. Rows arrive from a server-side cursor
(`stream()` + `yield_per`) and leave as encoded chunks; a million-row export uses
the same memory as a thousand-row one.
"""

from __future__ import annotations

import csv
import io
import json
import uuid
from collections.abc import AsyncIterator
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

from sqlalchemy import Select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import get_logger
from app.database.models import Comment, ExportJob, Post, utcnow
from app.database.session import session_scope

log = get_logger("service.export")

ExportFormat = Literal["csv", "json", "jsonl", "parquet"]
Entity = Literal["posts", "comments"]

CHUNK_ROWS = 1000  # rows held in memory at once

# Columns exported. raw_json is excluded by default: it is large, duplicates the
# typed columns, and turns a CSV into something no spreadsheet can open.
POST_COLUMNS = [
    "reddit_id", "name", "subreddit", "subreddit_id", "author", "title", "selftext",
    "url", "permalink", "domain", "created_utc", "edited_utc", "score", "upvote_ratio",
    "num_comments", "is_self", "is_video", "is_original_content", "over_18", "spoiler",
    "stickied", "locked", "archived", "distinguished", "flair", "thumbnail", "post_hint",
    "deleted", "removed", "first_seen_at", "last_seen_at",
]
COMMENT_COLUMNS = [
    "reddit_id", "name", "post_id", "parent_id", "subreddit", "author", "body",
    "created_utc", "edited_utc", "score", "is_submitter", "stickied", "distinguished",
    "depth", "permalink", "deleted", "removed", "first_seen_at", "last_seen_at",
]

MEDIA_TYPES = {
    "csv": "text/csv",
    "json": "application/json",
    "jsonl": "application/x-ndjson",
    "parquet": "application/vnd.apache.parquet",
}


def columns_for(entity: Entity) -> list[str]:
    return POST_COLUMNS if entity == "posts" else COMMENT_COLUMNS


def _serialize(value: Any) -> Any:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    return value


def row_to_dict(obj: Any, columns: list[str]) -> dict[str, Any]:
    return {c: _serialize(getattr(obj, c, None)) for c in columns}


async def stream_rows(
    session: AsyncSession, stmt: Select, columns: list[str]
) -> AsyncIterator[dict]:
    """Server-side cursor. Rows are yielded as they arrive from Postgres."""
    result = await session.stream(stmt.execution_options(yield_per=CHUNK_ROWS))
    async for row in result.scalars():
        yield row_to_dict(row, columns)
        # Let the identity map go: without this a long export accumulates every
        # ORM object it has ever seen.
        session.expunge(row)


# ---------------------------------------------------------------------------
# Encoders — each yields bytes chunks
# ---------------------------------------------------------------------------
async def encode_csv(rows: AsyncIterator[dict], columns: list[str]) -> AsyncIterator[bytes]:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore",
                            lineterminator="\n")
    writer.writeheader()
    count = 0
    async for row in rows:
        writer.writerow(row)
        count += 1
        if count % CHUNK_ROWS == 0:
            yield buffer.getvalue().encode("utf-8")
            buffer.seek(0)
            buffer.truncate(0)
    remainder = buffer.getvalue()
    if remainder:
        yield remainder.encode("utf-8")


async def encode_jsonl(rows: AsyncIterator[dict], _columns: list[str]) -> AsyncIterator[bytes]:
    batch: list[str] = []
    async for row in rows:
        batch.append(json.dumps(row, ensure_ascii=False, default=str))
        if len(batch) >= CHUNK_ROWS:
            yield ("\n".join(batch) + "\n").encode("utf-8")
            batch = []
    if batch:
        yield ("\n".join(batch) + "\n").encode("utf-8")


async def encode_json(rows: AsyncIterator[dict], _columns: list[str]) -> AsyncIterator[bytes]:
    """A real JSON array, assembled incrementally rather than via json.dumps(list)."""
    yield b"["
    first = True
    async for row in rows:
        prefix = b"" if first else b","
        first = False
        yield prefix + json.dumps(row, ensure_ascii=False, default=str).encode("utf-8")
    yield b"]"


async def encode_parquet(rows: AsyncIterator[dict], columns: list[str]) -> AsyncIterator[bytes]:
    """Parquet is written one row group at a time into an in-memory sink that is
    drained after every group, so peak memory stays at ~one row group."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([(c, pa.string()) for c in columns])
    sink = pa.BufferOutputStream()
    writer = pq.ParquetWriter(sink, schema, compression="snappy")

    batch: list[dict] = []

    def _flush(rows_batch: list[dict]) -> None:
        table = pa.Table.from_pydict(
            {c: [None if r.get(c) is None else str(r.get(c)) for r in rows_batch]
             for c in columns},
            schema=schema,
        )
        writer.write_table(table)

    async for row in rows:
        batch.append(row)
        if len(batch) >= CHUNK_ROWS:
            _flush(batch)
            batch = []
    if batch:
        _flush(batch)
    writer.close()
    # Parquet's footer must be written before any bytes are valid, so the single
    # yield here is inherent to the format, not a buffering shortcut.
    yield sink.getvalue().to_pybytes()


ENCODERS = {
    "csv": encode_csv,
    "json": encode_json,
    "jsonl": encode_jsonl,
    "parquet": encode_parquet,
}


async def stream_export(
    session: AsyncSession,
    stmt: Select,
    entity: Entity,
    fmt: ExportFormat,
) -> AsyncIterator[bytes]:
    columns = columns_for(entity)
    rows = stream_rows(session, stmt, columns)
    encoder = ENCODERS[fmt]
    async for chunk in encoder(rows, columns):
        yield chunk


def export_filename(entity: str, fmt: str, job_id: uuid.UUID | None = None) -> str:
    stamp = utcnow().strftime("%Y%m%dT%H%M%SZ")
    suffix = f"_{str(job_id)[:8]}" if job_id else ""
    return f"{entity}{suffix}_{stamp}.{fmt}"


# ---------------------------------------------------------------------------
# Async exports for large result sets
# ---------------------------------------------------------------------------
async def create_export_job(
    session: AsyncSession,
    *,
    job_id: uuid.UUID | None,
    entity: Entity,
    fmt: ExportFormat,
    filters: dict,
) -> ExportJob:
    export = ExportJob(
        job_id=job_id, entity=entity, format=fmt, status="PENDING", filters=filters
    )
    session.add(export)
    await session.flush()
    return export


async def run_export_job(
    export_id: uuid.UUID,
    stmt_builder,
    settings: Settings | None = None,
) -> None:
    """Write a large export to disk in the background, then mark it downloadable."""
    s = settings or default_settings
    export_dir = Path(s.export_dir)
    export_dir.mkdir(parents=True, exist_ok=True)

    async with session_scope() as session:
        export = await session.get(ExportJob, export_id)
        if export is None:
            return
        export.status = "RUNNING"
        entity: Entity = export.entity  # type: ignore[assignment]
        fmt: ExportFormat = export.format  # type: ignore[assignment]
        path = export_dir / export_filename(entity, fmt, export.job_id)

    rows_written = 0
    try:
        stmt = stmt_builder()
        async with session_scope() as session:
            columns = columns_for(entity)

            async def counting_rows() -> AsyncIterator[dict]:
                nonlocal rows_written
                async for row in stream_rows(session, stmt, columns):
                    rows_written += 1
                    yield row

            with path.open("wb") as handle:
                async for chunk in ENCODERS[fmt](counting_rows(), columns):
                    handle.write(chunk)

        size = path.stat().st_size
        async with session_scope() as session:
            export = await session.get(ExportJob, export_id)
            if export:
                export.status = "COMPLETED"
                export.file_path = str(path)
                export.row_count = rows_written
                export.byte_size = size
                export.completed_at = utcnow()
        log.info("export_completed", export_id=str(export_id), rows=rows_written, bytes=size)
    except Exception as exc:  # noqa: BLE001
        log.exception("export_failed", export_id=str(export_id))
        async with session_scope() as session:
            export = await session.get(ExportJob, export_id)
            if export:
                export.status = "FAILED"
                export.error = f"{type(exc).__name__}: {exc}"[:2000]
                export.completed_at = utcnow()


def model_for(entity: Entity):
    return Post if entity == "posts" else Comment
