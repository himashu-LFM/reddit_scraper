"""Comment collection.

Comments are the most expensive thing this platform can fetch: one request per
post, and posts outnumber requests everywhere else by ~100:1. So they are opt-in
(`include_comments`) and gated on evidence that the thread actually changed.
"""

from __future__ import annotations

from app.core.logging import get_logger
from app.database.repositories import content as content_repo
from app.database.session import session_scope
from app.ingestion.normalize import normalize_comment
from app.ingestion.pipeline import BatchWriter, IngestionContext
from app.ingestion.validation import partition_comments
from app.reddit.errors import RedditForbidden, RedditNotFound, RedditRateLimited
from app.reddit.models import validate_thing_id

log = get_logger("ingestion.comments")


async def ingest_comments_for_posts(
    ctx: IngestionContext,
    post_ids: list[str] | None = None,
    *,
    subreddits: list[str] | None = None,
    limit: int | None = None,
) -> None:
    """Fetch comments for posts that need it.

    Selection rule (the cost control): a post is a candidate only if it has never
    been comment-synced, or its `num_comments` differs from the count we stored at
    the last sync. An unchanged thread is never re-downloaded.
    """
    max_posts = limit or 500
    async with session_scope() as session:
        candidates = await content_repo.posts_needing_comment_sync(
            session,
            subreddits,
            max_posts,
            ctx.settings.post_resync_min_seconds,
            post_ids=post_ids,
        )

    if not candidates:
        log.info("comments_nothing_to_sync")
        return

    log.info("comments_sync_start", posts=len(candidates))
    writer = BatchWriter(ctx, kind="comments")

    for post_id, _expected in candidates:
        await ctx.check_cancelled()
        try:
            count = await _ingest_one_post(ctx, writer, post_id)
        except RedditRateLimited:
            # The client already honored Retry-After and exhausted its retries.
            # Stop the comment pass rather than keep pressing a throttled API.
            ctx.stats.failed_requests += 1
            ctx.note_error("comments", "RedditRateLimited",
                           "rate limited after retries; ending comment pass early",
                           {"post_id": post_id})
            break
        except (RedditNotFound, RedditForbidden) as exc:
            # Deleted post or private sub: record it, mark it synced so we do not
            # keep paying for the same 404, and move on.
            ctx.stats.failed_requests += 1
            ctx.note_error("comments", exc.error_type, exc.message, {"post_id": post_id})
            writer.mark_comments_synced(post_id, 0)
            continue
        except Exception as exc:  # noqa: BLE001 - one post must not kill the job
            ctx.stats.failed_requests += 1
            ctx.note_error("comments", type(exc).__name__, str(exc), {"post_id": post_id})
            continue

        writer.mark_comments_synced(post_id, count)
        await writer.maybe_flush()

    await writer.flush()
    log.info("comments_sync_done", posts=len(candidates), fetched=ctx.stats.comments_fetched)


async def _ingest_one_post(ctx: IngestionContext, writer: BatchWriter, post_id: str) -> int:
    pid = validate_thing_id(post_id)
    _post_page, things = await ctx.client.get_post_comments(
        pid, limit=ctx.settings.comment_fetch_limit
    )

    raw_rows = [normalize_comment(t, post_id=pid) for t in things]
    report = partition_comments(raw_rows)
    for row, reason in report.invalid:
        ctx.stats.failed_records += 1
        ctx.note_error(
            "normalize_comment", "InvalidRecord", reason,
            {"post_id": pid, "reddit_id": row.get("reddit_id")},
        )

    ctx.stats.comments_fetched += len(report.valid)
    writer.stage(report.valid)
    return len(report.valid)
