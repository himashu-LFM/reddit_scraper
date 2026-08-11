"""Response envelope validation.

Reddit wraps everything in `{"kind": ..., "data": ...}`. We validate only the
envelope, never the inner fields: Reddit adds and removes post attributes without
notice, and a strict inner model would turn a harmless new field into an outage.
Field-level tolerance lives in the normalizer.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from app.reddit.errors import RedditInvalidResponse

KIND_POST = "t3"
KIND_COMMENT = "t1"
KIND_SUBREDDIT = "t5"
KIND_MORE = "more"
KIND_LISTING = "Listing"

# Reddit's own rule for subreddit names. Enforced before any name reaches a URL,
# so a user-supplied value can never escape the path (§35: no arbitrary URLs).
SUBREDDIT_RE = re.compile(r"^[A-Za-z0-9_]{2,21}$")
# Base-36 thing ids.
THING_ID_RE = re.compile(r"^[a-z0-9]{1,13}$")


def validate_subreddit_name(name: str) -> str:
    cleaned = (name or "").strip().lstrip("/").removeprefix("r/").strip("/")
    if not SUBREDDIT_RE.match(cleaned):
        raise ValueError(
            f"invalid subreddit name {name!r}: expected 2-21 chars of [A-Za-z0-9_]"
        )
    return cleaned


def validate_thing_id(value: str) -> str:
    """Accept `t3_abc123` or `abc123`, return the bare base-36 id."""
    cleaned = (value or "").strip().lower()
    if "_" in cleaned:
        cleaned = cleaned.split("_", 1)[1]
    if not THING_ID_RE.match(cleaned):
        raise ValueError(f"invalid reddit id {value!r}")
    return cleaned


@dataclass(slots=True)
class Thing:
    kind: str
    data: dict[str, Any]

    @property
    def id(self) -> str | None:
        return self.data.get("id")

    @property
    def fullname(self) -> str | None:
        return self.data.get("name") or (f"{self.kind}_{self.id}" if self.id else None)


@dataclass(slots=True)
class Page:
    """One listing page."""

    things: list[Thing]
    after: str | None
    before: str | None
    raw: dict[str, Any]

    def __len__(self) -> int:
        return len(self.things)

    def of_kind(self, kind: str) -> Iterator[Thing]:
        return (t for t in self.things if t.kind == kind)


def parse_listing(payload: Any, *, endpoint: str = "") -> Page:
    """Validate a Listing envelope.

    Reddit answers some errors with HTTP 200 and a body like
    {"error": 500} or an HTML interstitial, so a 200 is not proof of success.
    """
    if not isinstance(payload, dict):
        raise RedditInvalidResponse(
            f"{endpoint}: expected a JSON object, got {type(payload).__name__}"
        )
    if "error" in payload and "data" not in payload:
        raise RedditInvalidResponse(f"{endpoint}: reddit returned error={payload.get('error')!r}")
    if payload.get("kind") != KIND_LISTING:
        raise RedditInvalidResponse(
            f"{endpoint}: expected kind=Listing, got {payload.get('kind')!r}"
        )

    data = payload.get("data")
    if not isinstance(data, dict):
        raise RedditInvalidResponse(f"{endpoint}: Listing has no data object")

    children = data.get("children")
    if children is None:
        children = []
    if not isinstance(children, list):
        raise RedditInvalidResponse(f"{endpoint}: Listing.children is not a list")

    things: list[Thing] = []
    for child in children:
        # A malformed child is skipped, not fatal: one bad record must never
        # terminate a page (§26).
        if isinstance(child, dict) and isinstance(child.get("data"), dict):
            things.append(Thing(kind=str(child.get("kind", "")), data=child["data"]))

    return Page(
        things=things,
        after=data.get("after") or None,
        before=data.get("before") or None,
        raw=payload,
    )


def parse_comment_tree(payload: Any, *, endpoint: str = "") -> tuple[Page, list[Thing]]:
    """/comments/{id} returns [post_listing, comment_listing].

    Returns (post_page, flattened_comments). `more` stubs are dropped: expanding
    them costs an extra request each, and the pipeline's `morechildren` pass
    handles them explicitly when the caller opts in.
    """
    if not isinstance(payload, list) or len(payload) < 2:
        raise RedditInvalidResponse(
            f"{endpoint}: expected a 2-element array from a comments endpoint"
        )

    post_page = parse_listing(payload[0], endpoint=endpoint)
    comment_page = parse_listing(payload[1], endpoint=endpoint)

    flat: list[Thing] = []
    stack: list[Thing] = list(comment_page.things)
    while stack:
        thing = stack.pop()
        if thing.kind == KIND_MORE:
            continue
        if thing.kind == KIND_COMMENT:
            flat.append(thing)
        replies = thing.data.get("replies")
        if isinstance(replies, dict):
            try:
                child_page = parse_listing(replies, endpoint=endpoint)
            except RedditInvalidResponse:
                continue
            stack.extend(child_page.things)
    return post_page, flat


def more_children_ids(payload: Any) -> list[str]:
    """Extract un-loaded comment ids from `more` stubs in a comment tree."""
    ids: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            if node.get("kind") == KIND_MORE:
                data = node.get("data") or {}
                ids.extend(str(i) for i in (data.get("children") or []))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(payload)
    return ids
