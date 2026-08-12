#!/usr/bin/env python3
"""Scrape all text from a single Reddit post (title, body, and every comment).

Why this exists
---------------
The full platform in ``app/`` is a database-backed ingestion service. For the
simple case — "give me one post URL, dump all its text" — this one file is all
you need. No PostgreSQL, no server, no job queue.

Reddit no longer serves the old anonymous ``<url>.json`` trick (it now redirects
to a login wall), so this authenticates with the official API using an app-only
OAuth token. That needs a free Reddit "script" app — see the setup notes printed
when credentials are missing, or README section 4.

Usage
-----
    python scrape_post.py <reddit-post-url>
    python scrape_post.py <url> --format text          # readable transcript to stdout
    python scrape_post.py <url> --out post.json         # write structured JSON
    python scrape_post.py <url> --out post.txt --format text
    python scrape_post.py <url> --expand-more           # also fetch collapsed comments
    python scrape_post.py <url> --sort top --limit 500

Credentials are read from the environment or the project's ``.env`` file:
    REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USER_AGENT
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

import requests

TOKEN_URL = "https://www.reddit.com/api/v1/access_token"
API_BASE = "https://oauth.reddit.com"

# t3_ = post/link, t1_ = comment, "more" = collapsed/unloaded comment stub.
KIND_COMMENT = "t1"
KIND_MORE = "more"


# --------------------------------------------------------------------------- #
# Credentials
# --------------------------------------------------------------------------- #
def load_env_file(path: Path) -> dict[str, str]:
    """Minimal .env reader — KEY=VALUE lines, ignores comments and blanks."""
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        # Strip inline comments and surrounding quotes/whitespace.
        value = value.split("  #", 1)[0].strip().strip('"').strip("'")
        values[key.strip()] = value
    return values


def get_credentials() -> tuple[str, str, str]:
    """Resolve (client_id, client_secret, user_agent) from env, then .env."""
    import os

    env_file = load_env_file(Path(__file__).with_name(".env"))

    def pick(name: str, default: str = "") -> str:
        return os.environ.get(name) or env_file.get(name, default)

    client_id = pick("REDDIT_CLIENT_ID")
    client_secret = pick("REDDIT_CLIENT_SECRET")
    user_agent = pick("REDDIT_USER_AGENT") or "python:reddit-post-scraper:v1.0 (by /u/unknown)"

    if not client_id or not client_secret:
        sys.exit(
            "ERROR: Reddit API credentials are not set.\n\n"
            "Reddit blocks anonymous scraping, so you need a free app-only token.\n"
            "Set it up once (about 2 minutes):\n"
            "  1. Go to https://www.reddit.com/prefs/apps  (log in)\n"
            "  2. Click 'create another app...' at the bottom\n"
            "  3. Choose type 'script'\n"
            "  4. redirect uri: http://localhost:8000/auth/reddit/callback\n"
            "  5. Copy the client id (under the app name) and the secret.\n\n"
            "Then put them in reddit_scraper/.env :\n"
            "  REDDIT_CLIENT_ID=your_id_here\n"
            "  REDDIT_CLIENT_SECRET=your_secret_here\n"
            "  REDDIT_USER_AGENT=python:reddit-post-scraper:v1.0 (by /u/your_username)\n"
        )
    return client_id, client_secret, user_agent


def get_token(client_id: str, client_secret: str, user_agent: str) -> str:
    """App-only OAuth (client_credentials). No user account needed."""
    resp = requests.post(
        TOKEN_URL,
        data={"grant_type": "client_credentials"},
        auth=(client_id, client_secret),
        headers={"User-Agent": user_agent},
        timeout=30,
    )
    if resp.status_code in (401, 403):
        sys.exit(
            f"ERROR: Reddit rejected the credentials (HTTP {resp.status_code}). "
            "Check REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET, and that the app type is 'script'."
        )
    resp.raise_for_status()
    token = resp.json().get("access_token")
    if not token:
        sys.exit(f"ERROR: no access_token in token response: {resp.json()!r}")
    return token


# --------------------------------------------------------------------------- #
# URL parsing
# --------------------------------------------------------------------------- #
def extract_post_id(url_or_id: str) -> str:
    """Pull the base-36 post id out of any Reddit URL, or accept a bare id.

    Handles: full comments URLs, /r/<sub>/comments/<id>/..., redd.it short links,
    t3_<id> fullnames, and a plain <id>.
    """
    value = url_or_id.strip()

    # Bare id or fullname.
    if re.fullmatch(r"(t3_)?[a-z0-9]{1,13}", value, re.IGNORECASE):
        return value.split("_", 1)[-1].lower()

    # /comments/<id>/ anywhere in the path.
    match = re.search(r"/comments/([a-z0-9]{1,13})", value, re.IGNORECASE)
    if match:
        return match.group(1).lower()

    # redd.it/<id> short links.
    match = re.search(r"redd\.it/([a-z0-9]{1,13})", value, re.IGNORECASE)
    if match:
        return match.group(1).lower()

    sys.exit(f"ERROR: could not find a post id in {url_or_id!r}")


# --------------------------------------------------------------------------- #
# Fetch + parse
# --------------------------------------------------------------------------- #
def api_get(session: requests.Session, path: str, params: dict[str, Any]) -> Any:
    params = {**params, "raw_json": 1}  # stop HTML-escaping of &, <, > in text
    resp = session.get(f"{API_BASE}{path}", params=params, timeout=30)
    if resp.status_code == 429:
        # Respect a rate-limit pause once, then retry.
        wait = float(resp.headers.get("retry-after", 5))
        print(f"  rate limited, waiting {wait:.0f}s...", file=sys.stderr)
        time.sleep(wait)
        resp = session.get(f"{API_BASE}{path}", params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def walk_comments(children: list[dict], depth: int = 0) -> tuple[list[dict], list[str]]:
    """Recursively flatten a comment tree.

    Returns (flat_comments, more_ids) where more_ids are collapsed comments that
    Reddit did not inline (fetched later only if --expand-more is set).
    """
    flat: list[dict] = []
    more_ids: list[str] = []
    for child in children:
        kind = child.get("kind")
        data = child.get("data", {})
        if kind == KIND_MORE:
            more_ids.extend(data.get("children", []))
            continue
        if kind != KIND_COMMENT:
            continue
        flat.append(
            {
                "id": data.get("id"),
                "author": data.get("author"),
                "body": data.get("body", ""),
                "score": data.get("score"),
                "created_utc": data.get("created_utc"),
                "depth": depth,
                "parent_id": data.get("parent_id"),
            }
        )
        replies = data.get("replies")
        if isinstance(replies, dict):
            sub_flat, sub_more = walk_comments(
                replies.get("data", {}).get("children", []), depth + 1
            )
            flat.extend(sub_flat)
            more_ids.extend(sub_more)
    return flat, more_ids


def expand_more(
    session: requests.Session, link_fullname: str, more_ids: list[str], max_requests: int = 20
) -> list[dict]:
    """Fetch comments hidden behind 'more' stubs via /api/morechildren.

    Bounded by max_requests so a giant thread can't run forever. 100 ids/request.
    """
    fetched: list[dict] = []
    requests_made = 0
    queue = list(more_ids)
    while queue and requests_made < max_requests:
        batch, queue = queue[:100], queue[100:]
        payload = api_get(
            session,
            "/api/morechildren",
            {"api_type": "json", "link_id": link_fullname, "children": ",".join(batch)},
        )
        requests_made += 1
        things = payload.get("json", {}).get("data", {}).get("things", [])
        for thing in things:
            if thing.get("kind") == KIND_MORE:
                queue.extend(thing.get("data", {}).get("children", []))
            elif thing.get("kind") == KIND_COMMENT:
                d = thing.get("data", {})
                fetched.append(
                    {
                        "id": d.get("id"),
                        "author": d.get("author"),
                        "body": d.get("body", ""),
                        "score": d.get("score"),
                        "created_utc": d.get("created_utc"),
                        "depth": None,  # morechildren doesn't give reliable depth
                        "parent_id": d.get("parent_id"),
                    }
                )
    if queue:
        print(
            f"  note: {len(queue)} more comment ids left unfetched "
            f"(hit --max-more-requests={max_requests})",
            file=sys.stderr,
        )
    return fetched


def scrape(args: argparse.Namespace) -> dict[str, Any]:
    client_id, client_secret, user_agent = get_credentials()
    post_id = extract_post_id(args.url)

    token = get_token(client_id, client_secret, user_agent)
    session = requests.Session()
    session.headers.update(
        {"Authorization": f"Bearer {token}", "User-Agent": user_agent}
    )

    print(f"Fetching post {post_id} ...", file=sys.stderr)
    payload = api_get(
        session,
        f"/comments/{post_id}",
        {"limit": args.limit, "sort": args.sort, "depth": args.depth},
    )
    # A comments endpoint returns [post_listing, comment_listing].
    post = payload[0]["data"]["children"][0]["data"]
    comments, more_ids = walk_comments(payload[1]["data"]["children"])

    if args.expand_more and more_ids:
        print(
            f"Expanding {len(more_ids)} collapsed comments ...", file=sys.stderr
        )
        comments.extend(
            expand_more(session, post["name"], more_ids, args.max_more_requests)
        )

    return {
        "post": {
            "id": post.get("id"),
            "fullname": post.get("name"),
            "title": post.get("title"),
            "author": post.get("author"),
            "subreddit": post.get("subreddit"),
            "url": "https://www.reddit.com" + post.get("permalink", ""),
            "created_utc": post.get("created_utc"),
            "score": post.get("score"),
            "upvote_ratio": post.get("upvote_ratio"),
            "num_comments": post.get("num_comments"),
            "is_self": post.get("is_self"),
            "link_url": post.get("url"),  # external link, if a link post
            "selftext": post.get("selftext", ""),
            "flair": post.get("link_flair_text"),
        },
        "comments": comments,
        "comments_collected": len(comments),
        "comments_unexpanded": 0 if args.expand_more else len(more_ids),
    }


# --------------------------------------------------------------------------- #
# Output
# --------------------------------------------------------------------------- #
def render_text(result: dict[str, Any]) -> str:
    p = result["post"]
    lines = [
        "=" * 80,
        f"TITLE: {p['title']}",
        f"SUBREDDIT: r/{p['subreddit']}    AUTHOR: u/{p['author']}",
        f"SCORE: {p['score']}    COMMENTS: {p['num_comments']}    URL: {p['url']}",
        "=" * 80,
        "",
        "POST BODY:",
        (p["selftext"].strip() or "(no text body — link/image post: " + str(p["link_url"]) + ")"),
        "",
        "-" * 80,
        f"COMMENTS ({result['comments_collected']} collected):",
        "-" * 80,
    ]
    for c in result["comments"]:
        indent = "    " * (c["depth"] or 0)
        lines.append("")
        lines.append(f"{indent}u/{c['author']} ({c['score']} pts):")
        for body_line in (c["body"] or "").splitlines() or [""]:
            lines.append(f"{indent}  {body_line}")
    if result["comments_unexpanded"]:
        lines.append("")
        lines.append(
            f"[{result['comments_unexpanded']} more comments collapsed — "
            f"re-run with --expand-more to fetch them]"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Scrape all text (title, body, comments) from a single Reddit post."
    )
    parser.add_argument("url", help="Reddit post URL, redd.it link, or post id.")
    parser.add_argument(
        "--format", choices=["json", "text"], default="json",
        help="Output format (default: json).",
    )
    parser.add_argument(
        "--out", type=Path, default=None,
        help="Write to this file instead of stdout.",
    )
    parser.add_argument("--sort", default="top", help="Comment sort: top|new|best|controversial|old|qa")
    parser.add_argument("--limit", type=int, default=500, help="Comments per request (max 500).")
    parser.add_argument("--depth", type=int, default=None, help="Max reply depth (default: all).")
    parser.add_argument(
        "--expand-more", action="store_true",
        help="Also fetch comments hidden behind 'load more' stubs (extra requests).",
    )
    parser.add_argument(
        "--max-more-requests", type=int, default=20,
        help="Cap on /api/morechildren requests when --expand-more is set.",
    )
    args = parser.parse_args()

    result = scrape(args)

    if args.format == "json":
        output = json.dumps(result, indent=2, ensure_ascii=False)
    else:
        output = render_text(result)

    if args.out:
        args.out.write_text(output, encoding="utf-8")
        print(
            f"Wrote {args.out}  ({result['comments_collected']} comments, "
            f"{len(output):,} chars)",
            file=sys.stderr,
        )
    else:
        print(output)


if __name__ == "__main__":
    main()
