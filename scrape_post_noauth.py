#!/usr/bin/env python3
"""Scrape a single Reddit post's text WITHOUT any API key, credentials, or login.

How it works
------------
Reddit blocks anonymous access to the ``<url>.json`` endpoint (403 / login wall),
but it still serves a public Atom feed at ``<post-url>/.rss``. That feed contains
the post's title and body plus its comments, and needs no authentication at all.

    python scrape_post_noauth.py <reddit-post-url>
    python scrape_post_noauth.py <url> --format json
    python scrape_post_noauth.py <url> --out post.txt
    python scrape_post_noauth.py <url> --sort new

Honest limitations of the no-auth RSS route (vs. the authenticated scrape_post.py):
  * No comment scores / vote counts (the feed doesn't include them).
  * Comments come back as a flat list — reply nesting/depth is not preserved.
  * The feed returns roughly one page of comments (~the default listing), so on
    very large threads the deepest/late comments may be missing. For a complete
    thread with scores and structure, use scrape_post.py (needs a free API app).

Only dependency: ``requests`` (Python's stdlib covers the rest).
"""

from __future__ import annotations

import argparse
import html
import json
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import requests

ATOM = {"a": "http://www.w3.org/2005/Atom"}
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"


def extract_post_url(url_or_id: str) -> str:
    """Return a canonical https reddit post URL from a URL, redd.it link, or id."""
    value = url_or_id.strip()

    match = re.search(r"/comments/([a-z0-9]{1,13})", value, re.IGNORECASE)
    if match:
        # Normalise to www and strip any trailing junk after the id segment.
        base = re.sub(r"^https?://[^/]+", "https://www.reddit.com", value)
        return base.split("?")[0].rstrip("/")

    match = re.search(r"redd\.it/([a-z0-9]{1,13})", value, re.IGNORECASE)
    if match:
        return f"https://www.reddit.com/comments/{match.group(1).lower()}"

    if re.fullmatch(r"(t3_)?[a-z0-9]{1,13}", value, re.IGNORECASE):
        return f"https://www.reddit.com/comments/{value.split('_', 1)[-1].lower()}"

    sys.exit(f"ERROR: could not find a post id/URL in {url_or_id!r}")


def html_to_text(raw: str | None) -> str:
    """Turn Reddit's md-HTML fragment into readable plain text."""
    if not raw:
        return ""
    text = html.unescape(raw)
    text = re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)  # <!-- SC_OFF --> markers
    text = re.sub(r"</p\s*>|<br\s*/?>", "\n", text, flags=re.IGNORECASE)  # breaks -> newlines
    text = re.sub(r"<li>", "\n- ", text, flags=re.IGNORECASE)
    text = re.sub(r"<[^>]+>", "", text)  # drop remaining tags
    # Reddit appends a "submitted by /u/x [link] [comments]" footer to entries.
    text = re.sub(
        r"\s*submitted by\s*/u/\S+\s*(\[link\]\s*)?(\[comments\]\s*)?$",
        "",
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(r"\n{3,}", "\n\n", text)  # collapse blank runs
    return text.strip()


def fetch_feed(post_url: str, sort: str, limit: int) -> ET.Element:
    rss_url = f"{post_url}/.rss"
    resp = requests.get(
        rss_url,
        params={"sort": sort, "limit": limit},
        headers={"User-Agent": UA, "Accept": "application/atom+xml, */*"},
        timeout=30,
    )
    if "login" in str(resp.url):
        sys.exit(
            "ERROR: Reddit redirected to a login wall for this feed.\n"
            "This network/IP is being treated as a bot. Options:\n"
            "  * try again from a normal home connection, or\n"
            "  * use scrape_post.py (free API app, still no user login)."
        )
    if resp.status_code != 200:
        sys.exit(f"ERROR: RSS request failed (HTTP {resp.status_code}) for {rss_url}")
    try:
        return ET.fromstring(resp.content)
    except ET.ParseError as exc:
        sys.exit(f"ERROR: response was not valid XML ({exc}). Reddit may be blocking this request.")


def scrape(post_url: str, sort: str, limit: int) -> dict[str, Any]:
    root = fetch_feed(post_url, sort, limit)
    entries = root.findall("a:entry", ATOM)
    if not entries:
        sys.exit("ERROR: feed had no entries — the post may be deleted, private, or quarantined.")

    def text_of(el: ET.Element, tag: str) -> str | None:
        found = el.find(f"a:{tag}", ATOM)
        return found.text if found is not None else None

    def author_of(el: ET.Element) -> str | None:
        found = el.find("a:author/a:name", ATOM)
        return (found.text or "").lstrip("/").removeprefix("u/") if found is not None else None

    def link_of(el: ET.Element) -> str | None:
        found = el.find("a:link", ATOM)
        return found.get("href") if found is not None else None

    # Entry 0 is the post itself (id starts with t3_); the rest are comments (t1_).
    post_entry = entries[0]
    subreddit = None
    cat = post_entry.find("a:category", ATOM)
    if cat is not None:
        subreddit = cat.get("term")

    post = {
        "id": (text_of(post_entry, "id") or "").removeprefix("t3_"),
        "title": text_of(post_entry, "title"),
        "author": author_of(post_entry),
        "subreddit": subreddit,
        "url": link_of(post_entry),
        "created": text_of(post_entry, "published") or text_of(post_entry, "updated"),
        "selftext": html_to_text(text_of(post_entry, "content")),
    }

    comments = []
    for entry in entries[1:]:
        comments.append(
            {
                "id": (text_of(entry, "id") or "").removeprefix("t1_"),
                "author": author_of(entry),
                "body": html_to_text(text_of(entry, "content")),
                "url": link_of(entry),
                "created": text_of(entry, "updated"),
            }
        )

    return {"post": post, "comments": comments, "comments_collected": len(comments)}


def render_text(result: dict[str, Any]) -> str:
    p = result["post"]
    lines = [
        "=" * 80,
        f"TITLE: {p['title']}",
        f"SUBREDDIT: r/{p['subreddit']}    AUTHOR: u/{p['author']}",
        f"URL: {p['url']}",
        "=" * 80,
        "",
        "POST BODY:",
        p["selftext"] or "(no text body — likely a link/image post)",
        "",
        "-" * 80,
        f"COMMENTS ({result['comments_collected']}):",
        "-" * 80,
    ]
    for i, c in enumerate(result["comments"], 1):
        lines.append("")
        lines.append(f"[{i}] u/{c['author']}:")
        lines.append(c["body"] or "(empty)")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Scrape a Reddit post's text with no API, no credentials, no login (via RSS)."
    )
    parser.add_argument("url", help="Reddit post URL, redd.it link, or post id.")
    parser.add_argument("--format", choices=["json", "text"], default="text")
    parser.add_argument("--out", type=Path, default=None, help="Write to file instead of stdout.")
    parser.add_argument("--sort", default="top", help="Comment sort: top|new|best|old|controversial")
    parser.add_argument("--limit", type=int, default=100, help="Requested comment count (feed may cap it).")
    args = parser.parse_args()

    result = scrape(extract_post_url(args.url), args.sort, args.limit)
    output = json.dumps(result, indent=2, ensure_ascii=False) if args.format == "json" else render_text(result)

    if args.out:
        args.out.write_text(output, encoding="utf-8")
        print(f"Wrote {args.out}  ({result['comments_collected']} comments, {len(output):,} chars)", file=sys.stderr)
    else:
        print(output)


if __name__ == "__main__":
    main()
