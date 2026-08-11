"""Reddit `thing` -> database row.

Rule for this whole module: **never raise on a missing or odd field**. Reddit adds,
renames and blanks attributes without notice, and a normalizer that throws turns a
cosmetic API change into a failed job. Anything unrecognized falls through to
`raw_json`; anything absent becomes NULL.

Genuinely unusable records (no id, no timestamp) are rejected by `validation.py`
rather than by an exception here.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.reddit.models import Thing

# Reddit's tombstones. Their presence in a text field means the content is gone,
# not that the user literally wrote "[deleted]".
TOMBSTONES = {"[deleted]", "[removed]"}

# Trimmed from raw_json: large, redundant with typed columns, or pure noise.
# Keeping them multiplies storage cost for data nothing queries.
_RAW_DROP = {
    "selftext_html", "media_embed", "secure_media_embed", "preview",
    "all_awardings", "awarders", "gildings", "treatment_tags",
    "link_flair_richtext", "author_flair_richtext", "user_reports",
    "mod_reports", "report_reasons", "body_html", "replies",
}

_MAX_TEXT = 400_000  # Reddit caps selftext ~40k; this is a defensive ceiling.


def _epoch_to_dt(value: Any) -> datetime | None:
    """created_utc arrives as a float; edited arrives as False or a float."""
    if value is None or value is False or value is True:
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return None
    if seconds <= 0:
        return None
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _text(value: Any, limit: int = _MAX_TEXT) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    text = value if isinstance(value, str) else str(value)
    text = text.replace("\x00", "")  # Postgres rejects NUL in text columns
    if not text:
        return None
    return text[:limit]


def _str(value: Any, limit: int) -> str | None:
    return _text(value, limit)


def _int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    if isinstance(value, str):
        low = value.strip().lower()
        if low in ("true", "1", "yes"):
            return True
        if low in ("false", "0", "no"):
            return False
    return None


def _json(value: Any) -> dict | None:
    return value if isinstance(value, dict) and value else None


def trim_raw(data: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in data.items() if k not in _RAW_DROP}


def detect_state(data: dict[str, Any], *body_fields: str) -> tuple[bool, bool]:
    """(deleted, removed).

    `deleted` = the author removed it (author becomes '[deleted]').
    `removed` = a moderator/admin removed it (body '[removed]', or
    removed_by_category set). The two can both be true.
    """
    author = data.get("author")
    body_values = [data.get(f) for f in body_fields]

    deleted = author in TOMBSTONES or any(v == "[deleted]" for v in body_values)
    removed = (
        any(v == "[removed]" for v in body_values)
        or bool(data.get("removed_by_category"))
        or _bool(data.get("removed")) is True
        or _bool(data.get("spam")) is True
    )
    return bool(deleted), bool(removed)


def normalize_post(thing: Thing | dict, *, now: datetime | None = None) -> dict[str, Any] | None:
    """Return a `posts` row, or None if the record has no usable identity."""
    data = thing.data if isinstance(thing, Thing) else thing
    if not isinstance(data, dict):
        return None

    reddit_id = _str(data.get("id"), 32)
    if not reddit_id:
        # Some payloads carry only the fullname.
        name = _str(data.get("name"), 48)
        if name and "_" in name:
            reddit_id = name.split("_", 1)[1][:32]
    if not reddit_id:
        return None

    created = _epoch_to_dt(data.get("created_utc")) or _epoch_to_dt(data.get("created"))
    if created is None:
        return None

    subreddit = _str(data.get("subreddit"), 128)
    if not subreddit:
        # Fall back to the permalink: /r/<sub>/comments/...
        permalink = data.get("permalink") or ""
        parts = [p for p in str(permalink).split("/") if p]
        if len(parts) >= 2 and parts[0] == "r":
            subreddit = parts[1][:128]
    if not subreddit:
        return None

    deleted, removed = detect_state(data, "selftext")
    stamp = now or datetime.now(timezone.utc)

    flair = _text(data.get("link_flair_text")) or _text(data.get("author_flair_text"))
    edited = _epoch_to_dt(data.get("edited"))

    return {
        "reddit_id": reddit_id,
        "name": _str(data.get("name"), 48) or f"t3_{reddit_id}",
        "subreddit": subreddit,
        "subreddit_id": _str(data.get("subreddit_id"), 32),
        "author": _str(data.get("author"), 128),
        "title": _text(data.get("title"), 1000),
        "selftext": _text(data.get("selftext")),
        "url": _text(data.get("url_overridden_by_dest") or data.get("url"), 4000),
        "permalink": _text(data.get("permalink"), 2000),
        "domain": _str(data.get("domain"), 256),
        "created_utc": created,
        "edited_utc": edited,
        "score": _int(data.get("score")),
        "upvote_ratio": _float(data.get("upvote_ratio")),
        "num_comments": _int(data.get("num_comments")),
        "is_self": _bool(data.get("is_self")),
        "is_video": _bool(data.get("is_video")),
        "is_original_content": _bool(data.get("is_original_content")),
        "over_18": _bool(data.get("over_18")),
        "spoiler": _bool(data.get("spoiler")),
        "stickied": _bool(data.get("stickied")),
        "locked": _bool(data.get("locked")),
        "archived": _bool(data.get("archived")),
        "distinguished": _str(data.get("distinguished"), 32),
        "flair": flair,
        "thumbnail": _text(data.get("thumbnail"), 2000),
        "media": _json(data.get("media")) or _json(data.get("secure_media")),
        "post_hint": _str(data.get("post_hint"), 64),
        "raw_json": trim_raw(data),
        "deleted": deleted,
        "removed": removed,
        "first_seen_at": stamp,
        "last_seen_at": stamp,
    }


def normalize_comment(
    thing: Thing | dict,
    *,
    post_id: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    data = thing.data if isinstance(thing, Thing) else thing
    if not isinstance(data, dict):
        return None

    reddit_id = _str(data.get("id"), 32)
    if not reddit_id:
        name = _str(data.get("name"), 48)
        if name and "_" in name:
            reddit_id = name.split("_", 1)[1][:32]
    if not reddit_id:
        return None

    created = _epoch_to_dt(data.get("created_utc")) or _epoch_to_dt(data.get("created"))
    if created is None:
        return None

    # link_id is the parent post fullname (t3_xxx).
    link_id = _str(data.get("link_id"), 48)
    resolved_post = post_id
    if not resolved_post and link_id and "_" in link_id:
        resolved_post = link_id.split("_", 1)[1][:32]
    if not resolved_post:
        return None

    deleted, removed = detect_state(data, "body")
    stamp = now or datetime.now(timezone.utc)

    return {
        "reddit_id": reddit_id,
        "name": _str(data.get("name"), 48) or f"t1_{reddit_id}",
        "post_id": resolved_post,
        "parent_id": _str(data.get("parent_id"), 48),
        "subreddit": _str(data.get("subreddit"), 128),
        "author": _str(data.get("author"), 128),
        "body": _text(data.get("body")),
        "created_utc": created,
        "edited_utc": _epoch_to_dt(data.get("edited")),
        "score": _int(data.get("score")),
        "is_submitter": _bool(data.get("is_submitter")),
        "stickied": _bool(data.get("stickied")),
        "distinguished": _str(data.get("distinguished"), 32),
        "depth": _int(data.get("depth")),
        "permalink": _text(data.get("permalink"), 2000),
        "deleted": deleted,
        "removed": removed,
        "raw_json": trim_raw(data),
        "first_seen_at": stamp,
        "last_seen_at": stamp,
    }


def _first_bool(*values: Any) -> bool | None:
    """First value that parses as a bool.

    `a or b` is wrong here: a legitimate False would fall through to the next
    candidate and end up as None.
    """
    for value in values:
        parsed = _bool(value)
        if parsed is not None:
            return parsed
    return None


def normalize_subreddit(data: dict[str, Any], *, now: datetime | None = None) -> dict[str, Any]:
    stamp = now or datetime.now(timezone.utc)
    name = _str(data.get("display_name"), 128) or _str(data.get("name"), 128) or ""
    return {
        "name": name,
        "reddit_id": _str(data.get("id"), 32),
        "title": _text(data.get("title"), 500),
        "public_description": _text(data.get("public_description"), 5000),
        "subscribers": _int(data.get("subscribers")),
        "created_utc": _epoch_to_dt(data.get("created_utc")),
        "over_18": _first_bool(data.get("over18"), data.get("over_18")),
        "subreddit_type": _str(data.get("subreddit_type"), 32),
        "raw_json": trim_raw(data),
        "metadata_fetched_at": stamp,
        "last_seen_at": stamp,
        "first_seen_at": stamp,
    }
