"""Retention and cleanup (§34).

Deliberate asymmetry:
  * raw responses, api_requests and cache rows are *hard* deleted — they are
    derived/observability data and regenerating them costs nothing but time.
  * posts and comments are only ever *soft* deleted (`purged_at` set, bulky text
    nulled). Losing collected content to a misconfigured retention value would be
    unrecoverable, so the system refuses to do it.
"""

from __future__ import annotations

from datetime import timedelta

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import get_logger
from app.database.models import utcnow
from app.database.repositories import content as content_repo
from app.database.repositories import observability as obs_repo
from app.database.session import session_scope

log = get_logger("retention")


async def run_cleanup(settings: Settings | None = None, dry_run: bool = False) -> dict[str, int]:
    s = settings or default_settings
    now = utcnow()
    result: dict[str, int] = {}

    async with session_scope() as session:
        if s.raw_data_retention_days:
            cutoff = now - timedelta(days=s.raw_data_retention_days)
            result["raw_responses_deleted"] = (
                0 if dry_run else await obs_repo.delete_raw_older_than(session, cutoff)
            )

        if s.api_request_retention_days:
            cutoff = now - timedelta(days=s.api_request_retention_days)
            result["api_requests_deleted"] = (
                0 if dry_run else await obs_repo.delete_api_requests_older_than(session, cutoff)
            )

        result["cache_entries_expired"] = (
            0 if dry_run else await obs_repo.cache_purge_expired(session)
        )

        if s.post_retention_days:
            cutoff = now - timedelta(days=s.post_retention_days)
            result["posts_soft_purged"] = (
                0 if dry_run else await content_repo.soft_purge_posts(session, cutoff)
            )

        if s.comment_retention_days:
            cutoff = now - timedelta(days=s.comment_retention_days)
            result["comments_soft_purged"] = (
                0 if dry_run else await content_repo.soft_purge_comments(session, cutoff)
            )

    log.info("cleanup_done", dry_run=dry_run, **result)
    return result
