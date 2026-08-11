"""Post collection: incremental, historical, and search.

The three differ only in how they decide *when to stop*, which is exactly where
API cost is won or lost.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.core.logging import get_logger
from app.database.repositories import checkpoints as ckpt_repo
from app.database.repositories import content as content_repo
from app.database.repositories import observability as obs_repo
from app.database.session import session_scope
from app.ingestion.normalize import normalize_post, normalize_subreddit
from app.ingestion.pipeline import BatchWriter, IngestionContext, _PendingCheckpoint
from app.ingestion.validation import in_date_range, partition_posts
from app.reddit.errors import RedditForbidden, RedditNotFound
from app.reddit.models import KIND_POST, Page, validate_subreddit_name

log = get_logger("ingestion.posts")

HISTORICAL_UNAVAILABLE = "historical_data_unavailable"


async def sync_subreddit_metadata(ctx: IngestionContext, subreddit: str) -> None:
    """Refresh subreddit metadata, but only past the cache TTL (§19/§29 rule 5)."""
    cache_key = f"subreddit_about:{subreddit.lower()}"
    async with session_scope() as session:
        cached = await obs_repo.cache_get(session, cache_key)
    if cached is not None:
        return

    try:
        data = await ctx.client.get_subreddit_info(subreddit)
    except (RedditNotFound, RedditForbidden) as exc:
        ctx.note_error("subreddit_metadata", exc.error_type, exc.message, {"subreddit": subreddit})
        return

    row = normalize_subreddit(data)
    if not row.get("name"):
        return
    async with session_scope() as session:
        await content_repo.upsert_subreddit(session, row)
        await obs_repo.cache_set(
            session, cache_key, {"ok": True}, ctx.settings.cache_subreddit_ttl
        )


def _newest(rows: list[dict]) -> tuple[str | None, datetime | None]:
    newest = None
    for row in rows:
        created = row.get("created_utc")
        if isinstance(created, datetime) and (newest is None or created > newest[1]):
            newest = (row["reddit_id"], created)
    return newest or (None, None)


def _normalize_page(ctx: IngestionContext, page: Page, subreddit: str) -> list[dict]:
    """Normalize + validate one page. Bad records are counted, never fatal."""
    raw_rows = [normalize_post(t) for t in page.of_kind(KIND_POST)]
    report = partition_posts(raw_rows)
    for row, reason in report.invalid:
        ctx.stats.failed_records += 1
        ctx.note_error(
            "normalize_post",
            "InvalidRecord",
            reason,
            {"subreddit": subreddit, "reddit_id": row.get("reddit_id")},
        )
    return report.valid


async def ingest_incremental(
    ctx: IngestionContext,
    subreddit: str,
    *,
    sort: str = "new",
    time_filter: str | None = None,
    max_items: int | None = None,
) -> None:
    """Collect only what is newer than the checkpoint.

    Early stop: once a whole page contains nothing newer than the watermark *and*
    no unseen id, pagination halts. On a quiet subreddit this costs exactly one
    request per run instead of walking the full listing.
    """
    sub = validate_subreddit_name(subreddit)
    scope = sort if sort != "top" else f"top:{time_filter or 'all'}"

    watermark: datetime | None
    async with session_scope() as session:
        checkpoint = await ckpt_repo.get_checkpoint(session, ctx.job_id, sub, scope)
        if checkpoint is not None and checkpoint.last_created_utc:
            watermark = checkpoint.last_created_utc
            resume_cursor = checkpoint.cursor
            pages_done = checkpoint.pages_done
            items_done = checkpoint.items_done
        else:
            # First run for this job: inherit the position other jobs already
            # reached, so we don't re-download a subreddit someone else synced.
            last_id, last_ts = await ckpt_repo.latest_position_for_subreddit(session, sub, scope)
            if last_ts is None:
                seeded = await content_repo.newest_post_for_subreddit(session, sub)
                last_ts = seeded[1] if seeded else None
            watermark = last_ts
            resume_cursor = None
            pages_done = items_done = 0

    if watermark is not None:
        log.info("incremental_resume", subreddit=sub, since=watermark.isoformat())

    writer = BatchWriter(ctx, kind="posts")
    stop_requested = False
    total_items = items_done

    def should_stop(page: Page) -> bool:
        return stop_requested

    pages = ctx.client.paginate_subreddit(
        sub,
        sort=sort,
        time_filter=time_filter,
        start_after=resume_cursor,
        page_size=ctx.settings.page_size,
        stop=should_stop,
    )

    async for page in pages:
        await ctx.check_cancelled()
        rows = _normalize_page(ctx, page, sub)
        ctx.stats.fetched += len(rows)
        pages_done += 1

        if watermark is not None:
            fresh = [r for r in rows if r["created_utc"] > watermark]
            # No post on this page beats the watermark: everything past here is
            # older still, so there is nothing left to collect.
            if not fresh:
                stop_requested = True
            rows = fresh

        if rows:
            total_items += len(rows)
            newest_id, newest_ts = _newest(rows)
            writer.stage(
                rows,
                checkpoint=_PendingCheckpoint(
                    subreddit=sub,
                    scope=scope,
                    cursor=page.after,
                    last_post_id=newest_id,
                    last_created_utc=newest_ts,
                    pages_done=pages_done,
                    items_done=total_items,
                ),
            )
            await writer.maybe_flush()

        if max_items is not None and total_items >= max_items:
            stop_requested = True
        if stop_requested:
            break

    # Cursor is cleared: the next scheduled run starts from the top of /new again,
    # which is what "incremental" means. The watermark is what prevents rework.
    writer.stage(
        [],
        checkpoint=_PendingCheckpoint(
            subreddit=sub,
            scope=scope,
            cursor=None,
            pages_done=pages_done,
            items_done=total_items,
            exhausted=False,
        ),
    )
    await writer.flush()
    log.info("incremental_done", subreddit=sub, new_posts=total_items, pages=pages_done)


async def ingest_historical(
    ctx: IngestionContext,
    subreddit: str,
    *,
    start_date: datetime | None,
    end_date: datetime | None,
    sort: str = "new",
    time_filter: str | None = None,
    max_items: int | None = None,
) -> None:
    """Best-effort backfill within the listing window.

    The Data API's listings stop yielding an `after` cursor at roughly 1000 items.
    This walks as far as the API allows, keeps everything inside the requested
    range, and records precisely how far back it actually got. If the request
    reaches past that boundary, the job reports `historical_data_unavailable` —
    it does not pretend to have a complete archive.
    """
    sub = validate_subreddit_name(subreddit)
    scope = f"hist:{sort}" + (f":{time_filter}" if time_filter else "")

    async with session_scope() as session:
        checkpoint = await ckpt_repo.get_checkpoint(session, ctx.job_id, sub, scope)
    resume_cursor = checkpoint.cursor if checkpoint else None
    pages_done = checkpoint.pages_done if checkpoint else 0
    items_done = checkpoint.items_done if checkpoint else 0

    if checkpoint is not None and checkpoint.exhausted:
        log.info("historical_already_exhausted", subreddit=sub)
        _record_coverage(ctx, sub, start_date, None, pages_done, exhausted=True)
        return

    writer = BatchWriter(ctx, kind="posts")
    stop_requested = False
    oldest_seen: datetime | None = None
    total_items = items_done
    cursor_exhausted = False
    last_cursor: str | None = resume_cursor

    def should_stop(page: Page) -> bool:
        return stop_requested

    pages = ctx.client.paginate_subreddit(
        sub,
        sort=sort,
        time_filter=time_filter,
        start_after=resume_cursor,
        page_size=ctx.settings.page_size,
        stop=should_stop,
    )

    async for page in pages:
        await ctx.check_cancelled()
        rows = _normalize_page(ctx, page, sub)
        ctx.stats.fetched += len(rows)
        pages_done += 1
        last_cursor = page.after

        for row in rows:
            created = row["created_utc"]
            if oldest_seen is None or created < oldest_seen:
                oldest_seen = created

        kept = [r for r in rows if in_date_range(r, start_date, end_date)]

        # /new is strictly reverse-chronological: once the whole page predates the
        # requested start, every later page does too.
        if sort == "new" and start_date is not None and rows and all(
            r["created_utc"] < start_date for r in rows
        ):
            stop_requested = True

        if kept:
            total_items += len(kept)
            newest_id, newest_ts = _newest(kept)
            writer.stage(
                kept,
                checkpoint=_PendingCheckpoint(
                    subreddit=sub,
                    scope=scope,
                    cursor=page.after,
                    last_post_id=newest_id,
                    last_created_utc=newest_ts,
                    pages_done=pages_done,
                    items_done=total_items,
                ),
            )
            await writer.maybe_flush()

        if not page.after:
            cursor_exhausted = True
            stop_requested = True
        if max_items is not None and total_items >= max_items:
            stop_requested = True
        if stop_requested:
            break

    writer.stage(
        [],
        checkpoint=_PendingCheckpoint(
            subreddit=sub,
            scope=scope,
            # Keep the cursor unless the listing ran out: a re-run then continues
            # walking backwards instead of restarting from the top.
            cursor=None if cursor_exhausted else last_cursor,
            pages_done=pages_done,
            items_done=total_items,
            exhausted=cursor_exhausted,
        ),
    )
    await writer.flush()
    _record_coverage(ctx, sub, start_date, oldest_seen, pages_done, exhausted=cursor_exhausted)


def _record_coverage(
    ctx: IngestionContext,
    subreddit: str,
    requested_start: datetime | None,
    oldest_reached: datetime | None,
    pages: int,
    *,
    exhausted: bool,
) -> None:
    """Record honestly what range was actually reachable."""
    entry: dict[str, Any] = {
        "oldest_reached_utc": oldest_reached.isoformat() if oldest_reached else None,
        "requested_start_utc": requested_start.isoformat() if requested_start else None,
        "pages_fetched": pages,
        "listing_cursor_exhausted": exhausted,
        "complete": True,
    }

    # The API ran out of pages before reaching the requested start date.
    if requested_start is not None and exhausted and (
        oldest_reached is None or oldest_reached > requested_start
    ):
        entry["complete"] = False
        entry["status"] = HISTORICAL_UNAVAILABLE
        entry["explanation"] = (
            "Reddit's listing endpoints stop paginating at roughly 1000 items, so "
            f"r/{subreddit} could only be walked back to "
            f"{oldest_reached.isoformat() if oldest_reached else 'no posts'}, which is "
            "later than the requested start_date. Posts before that point are not "
            "retrievable through the official Data API. Everything within the "
            "reachable window has been collected and stored."
        )
        ctx.warnings.append(f"{HISTORICAL_UNAVAILABLE}: r/{subreddit}")

    ctx.coverage[subreddit] = entry


async def ingest_search(
    ctx: IngestionContext,
    keyword: str,
    *,
    subreddit: str | None,
    sort: str = "new",
    time_filter: str = "all",
    start_date: datetime | None = None,
    end_date: datetime | None = None,
    max_items: int | None = None,
) -> None:
    """Keyword collection, with the query result cached to avoid re-searching."""
    sub = validate_subreddit_name(subreddit) if subreddit else None
    scope = f"search:{keyword}"[:128]
    target = sub or "_all_"

    cache_key = f"search:{keyword.lower()}:{(sub or '*').lower()}:{sort}:{time_filter}"[:200]
    async with session_scope() as session:
        if await obs_repo.cache_get(session, cache_key) is not None:
            log.info("search_cache_hit", keyword=keyword, subreddit=sub)
            ctx.warnings.append(f"search skipped (cached): {keyword} in r/{sub or '*'}")
            return
        checkpoint = await ckpt_repo.get_checkpoint(session, ctx.job_id, target, scope)

    watermark = checkpoint.last_created_utc if checkpoint else None
    writer = BatchWriter(ctx, kind="posts")
    stop_requested = False
    total_items = 0
    pages_done = 0

    def should_stop(page: Page) -> bool:
        return stop_requested

    pages = ctx.client.paginate_search(
        keyword,
        subreddit=sub,
        sort=sort,
        time_filter=time_filter,
        page_size=ctx.settings.page_size,
        stop=should_stop,
    )

    async for page in pages:
        await ctx.check_cancelled()
        rows = _normalize_page(ctx, page, sub or "*")
        ctx.stats.fetched += len(rows)
        pages_done += 1

        if start_date or end_date:
            rows = [r for r in rows if in_date_range(r, start_date, end_date)]
        if watermark is not None and sort == "new":
            fresh = [r for r in rows if r["created_utc"] > watermark]
            if not fresh and rows:
                stop_requested = True
            rows = fresh

        if rows:
            total_items += len(rows)
            newest_id, newest_ts = _newest(rows)
            matches = [
                {
                    "keyword": keyword[:256],
                    "query": keyword[:2000],
                    "subreddit": r["subreddit"],
                    "post_id": r["reddit_id"],
                    "post_created_utc": r["created_utc"],
                    "first_seen_at": r["first_seen_at"],
                    "last_seen_at": r["last_seen_at"],
                }
                for r in rows
            ]
            writer.stage(
                rows,
                search_matches=matches,
                checkpoint=_PendingCheckpoint(
                    subreddit=target,
                    scope=scope,
                    cursor=page.after,
                    last_post_id=newest_id,
                    last_created_utc=newest_ts,
                    pages_done=pages_done,
                    items_done=total_items,
                ),
            )
            await writer.maybe_flush()

        if max_items is not None and total_items >= max_items:
            stop_requested = True
        if stop_requested:
            break

    writer.stage(
        [],
        checkpoint=_PendingCheckpoint(
            subreddit=target, scope=scope, cursor=None,
            pages_done=pages_done, items_done=total_items,
        ),
    )
    await writer.flush()

    async with session_scope() as session:
        await obs_repo.cache_set(session, cache_key, {"n": total_items},
                                 ctx.settings.cache_search_ttl)
    log.info("search_done", keyword=keyword, subreddit=sub, matches=total_items)


async def refresh_known_posts(
    ctx: IngestionContext,
    *,
    subreddits: list[str] | None,
    limit: int = 1000,
) -> None:
    """Re-check stored posts for deleted/removed state changes (§33).

    Uses /api/info at 100 ids per request — two orders of magnitude cheaper than
    re-fetching each post individually.
    """
    async with session_scope() as session:
        ids = await content_repo.stale_post_ids_for_refresh(
            session, subreddits, limit, ctx.settings.post_resync_min_seconds
        )
    if not ids:
        log.info("refresh_nothing_stale")
        return

    writer = BatchWriter(ctx, kind="posts")
    now = datetime.now(timezone.utc)

    for start in range(0, len(ids), 100):
        await ctx.check_cancelled()
        chunk = ids[start : start + 100]
        try:
            page = await ctx.client.get_info([f"t3_{i}" for i in chunk])
        except Exception as exc:  # noqa: BLE001 - one bad chunk must not stop the pass
            ctx.stats.failed_requests += 1
            ctx.note_error("refresh", type(exc).__name__, str(exc), {"count": len(chunk)})
            continue

        returned = {t.data.get("id") for t in page.of_kind(KIND_POST)}
        rows = [r for r in (normalize_post(t, now=now) for t in page.of_kind(KIND_POST)) if r]
        ctx.stats.fetched += len(rows)

        # Ids Reddit no longer returns at all: the post is gone entirely.
        for missing in set(chunk) - returned:
            rows.append({"reddit_id": missing, "deleted": True, "removed": True,
                         "last_seen_at": now})

        # Rows built from a missing id lack required columns; upsert only full rows
        # and handle the tombstones with a targeted update instead.
        full_rows = [r for r in rows if "created_utc" in r]
        tombstones = [r["reddit_id"] for r in rows if "created_utc" not in r]
        writer.stage(full_rows)
        if tombstones:
            await _mark_gone(tombstones)
        await writer.maybe_flush()

    await writer.flush()
    log.info("refresh_done", checked=len(ids))


async def _mark_gone(reddit_ids: list[str]) -> None:
    from sqlalchemy import update

    from app.database.models import Post, utcnow

    async with session_scope() as session:
        await session.execute(
            update(Post)
            .where(Post.reddit_id.in_(reddit_ids))
            .values(deleted=True, removed=True, last_seen_at=utcnow())
        )
