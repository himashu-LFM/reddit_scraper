"""Canned Reddit payloads. Tests never touch the live API (§39)."""

from __future__ import annotations

import time
from typing import Any

BASE_TS = 1_767_225_600.0  # 2026-01-01T00:00:00Z


def make_post(
    post_id: str = "abc123",
    *,
    subreddit: str = "technology",
    created_utc: float | None = None,
    author: str = "someuser",
    score: int = 42,
    num_comments: int = 7,
    selftext: str = "Body text.",
    title: str = "A title",
    **overrides: Any,
) -> dict:
    data = {
        "id": post_id,
        "name": f"t3_{post_id}",
        "subreddit": subreddit,
        "subreddit_id": "t5_2qh16",
        "author": author,
        "title": title,
        "selftext": selftext,
        "url": f"https://reddit.com/r/{subreddit}/comments/{post_id}/",
        "permalink": f"/r/{subreddit}/comments/{post_id}/a_title/",
        "domain": "self.technology",
        "created_utc": created_utc if created_utc is not None else BASE_TS,
        "edited": False,
        "score": score,
        "upvote_ratio": 0.93,
        "num_comments": num_comments,
        "is_self": True,
        "is_video": False,
        "is_original_content": False,
        "over_18": False,
        "spoiler": False,
        "stickied": False,
        "locked": False,
        "archived": False,
        "distinguished": None,
        "link_flair_text": "Discussion",
        "thumbnail": "self",
        "post_hint": None,
        "selftext_html": "<p>should be dropped from raw_json</p>",
        "preview": {"images": ["large blob that should be dropped"]},
    }
    data.update(overrides)
    return {"kind": "t3", "data": data}


def make_comment(
    comment_id: str = "cmt001",
    *,
    post_id: str = "abc123",
    parent_id: str | None = None,
    body: str = "A comment.",
    created_utc: float | None = None,
    author: str = "commenter",
    depth: int = 0,
    replies: dict | None = None,
    **overrides: Any,
) -> dict:
    data = {
        "id": comment_id,
        "name": f"t1_{comment_id}",
        "link_id": f"t3_{post_id}",
        "parent_id": parent_id or f"t3_{post_id}",
        "subreddit": "technology",
        "author": author,
        "body": body,
        "created_utc": created_utc if created_utc is not None else BASE_TS + 60,
        "edited": False,
        "score": 5,
        "is_submitter": False,
        "stickied": False,
        "distinguished": None,
        "depth": depth,
        "permalink": f"/r/technology/comments/{post_id}/x/{comment_id}/",
        "body_html": "<p>dropped</p>",
        "replies": replies if replies is not None else "",
    }
    data.update(overrides)
    return {"kind": "t1", "data": data}


def make_listing(children: list[dict], after: str | None = None) -> dict:
    return {
        "kind": "Listing",
        "data": {
            "after": after,
            "before": None,
            "dist": len(children),
            "children": children,
        },
    }


def make_comment_tree(post: dict, comments: list[dict]) -> list[dict]:
    """The two-element array /comments/{id} returns."""
    return [make_listing([post]), make_listing(comments)]


def make_subreddit_about(name: str = "technology") -> dict:
    return {
        "kind": "t5",
        "data": {
            "id": "2qh16",
            "display_name": name,
            "title": "Technology",
            "public_description": "Tech news.",
            "subscribers": 15_000_000,
            "created_utc": 1_201_233_135.0,
            "over18": False,
            "subreddit_type": "public",
        },
    }


def page_of_posts(count: int, start_index: int = 0, subreddit: str = "technology",
                  after: str | None = None, newest_first: bool = True) -> dict:
    """A listing page in reverse-chronological order, like /new."""
    children = []
    for i in range(count):
        index = start_index + i
        offset = -index * 3600 if newest_first else index * 3600
        children.append(
            make_post(
                f"p{index:05d}",
                subreddit=subreddit,
                created_utc=BASE_TS + offset,
                title=f"Post {index}",
            )
        )
    return make_listing(children, after=after)


TOKEN_RESPONSE = {
    "access_token": "test-access-token",
    "token_type": "bearer",
    "expires_in": 3600,
    "scope": "*",
}

# --- Awkward-but-real payloads -------------------------------------------
DELETED_POST = make_post(
    "del001", author="[deleted]", selftext="[deleted]", title="Removed thing"
)
REMOVED_POST = make_post(
    "rem001", selftext="[removed]", removed_by_category="moderator"
)
MALFORMED_POST_NO_ID = {"kind": "t3", "data": {"subreddit": "technology",
                                               "created_utc": BASE_TS}}
MALFORMED_POST_NO_TIME = {"kind": "t3", "data": {"id": "noTime", "subreddit": "technology"}}
MALFORMED_POST_NOT_DICT = {"kind": "t3", "data": "this is not an object"}
POST_WITH_NULL_BYTE = make_post("nul001", selftext="before\x00after")
POST_MISSING_OPTIONAL_FIELDS = {
    "kind": "t3",
    "data": {"id": "min001", "subreddit": "technology", "created_utc": BASE_TS},
}
POST_FUTURE = make_post("fut001", created_utc=time.time() + 86_400 * 30)
