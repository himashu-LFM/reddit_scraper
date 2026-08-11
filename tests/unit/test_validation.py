"""Data-quality gate (§42) and date-range filtering."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from app.ingestion.validation import (
    in_date_range,
    partition_comments,
    partition_posts,
    validate_comment,
    validate_post,
)

NOW = datetime(2026, 8, 10, tzinfo=timezone.utc)
GOOD = datetime(2026, 1, 1, tzinfo=timezone.utc)


def post(**overrides) -> dict:
    return {"reddit_id": "a1", "subreddit": "technology", "created_utc": GOOD, **overrides}


def comment(**overrides) -> dict:
    return {"reddit_id": "c1", "post_id": "a1", "created_utc": GOOD, **overrides}


class TestValidatePost:
    def test_valid_post_passes(self):
        assert validate_post(post(), now=NOW) is None

    def test_missing_reddit_id_fails(self):
        assert "reddit_id" in validate_post(post(reddit_id=None), now=NOW)

    def test_missing_subreddit_fails(self):
        assert "subreddit" in validate_post(post(subreddit=None), now=NOW)

    def test_missing_timestamp_fails(self):
        assert "created_utc" in validate_post(post(created_utc=None), now=NOW)

    def test_naive_timestamp_is_rejected(self):
        # A naive datetime silently means "local time" to Postgres — never allow it.
        error = validate_post(post(created_utc=datetime(2026, 1, 1)), now=NOW)
        assert "naive" in error

    def test_timestamp_before_reddit_existed_is_rejected(self):
        error = validate_post(
            post(created_utc=datetime(1999, 1, 1, tzinfo=timezone.utc)), now=NOW
        )
        assert "predates" in error

    def test_far_future_timestamp_is_rejected(self):
        error = validate_post(post(created_utc=NOW + timedelta(days=30)), now=NOW)
        assert "future" in error

    def test_small_clock_skew_is_tolerated(self):
        assert validate_post(post(created_utc=NOW + timedelta(hours=1)), now=NOW) is None


class TestValidateComment:
    def test_valid_comment_passes(self):
        assert validate_comment(comment(), now=NOW) is None

    def test_missing_post_id_fails(self):
        assert "post_id" in validate_comment(comment(post_id=None), now=NOW)


class TestPartition:
    def test_splits_valid_from_invalid_without_raising(self):
        report = partition_posts(
            [post(reddit_id="ok1"), post(reddit_id=None), None, post(reddit_id="ok2")],
            now=NOW,
        )
        assert len(report.valid) == 2
        assert report.invalid_count == 2
        assert {r["reddit_id"] for r in report.valid} == {"ok1", "ok2"}

    def test_none_entries_are_reported_not_dropped_silently(self):
        report = partition_posts([None], now=NOW)
        assert report.invalid_count == 1
        assert "normalized" in report.invalid[0][1]

    def test_comments_partition(self):
        report = partition_comments([comment(), comment(reddit_id=None)], now=NOW)
        assert len(report.valid) == 1
        assert report.invalid_count == 1


class TestDateRange:
    @pytest.mark.parametrize(
        "created,start,end,expected",
        [
            (GOOD, None, None, True),
            (GOOD, GOOD, None, True),                                    # inclusive start
            (GOOD, GOOD + timedelta(days=1), None, False),
            (GOOD, None, GOOD, False),                                   # exclusive end
            (GOOD, None, GOOD + timedelta(seconds=1), True),
            (GOOD, GOOD - timedelta(days=1), GOOD + timedelta(days=1), True),
        ],
    )
    def test_window_boundaries(self, created, start, end, expected):
        assert in_date_range({"created_utc": created}, start, end) is expected

    def test_missing_timestamp_is_excluded(self):
        assert in_date_range({"created_utc": None}, None, None) is False
