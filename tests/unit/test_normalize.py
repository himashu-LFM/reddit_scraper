"""Normalizer: tolerance for missing, odd and hostile field values."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from app.ingestion.normalize import (
    detect_state,
    normalize_comment,
    normalize_post,
    normalize_subreddit,
    trim_raw,
)
from app.reddit.models import Thing
from tests.fixtures import reddit_responses as fx


def _thing(payload: dict) -> Thing:
    return Thing(kind=payload["kind"], data=payload["data"])


class TestNormalizePost:
    def test_maps_core_fields(self):
        row = normalize_post(_thing(fx.make_post("abc123", score=99)))
        assert row["reddit_id"] == "abc123"
        assert row["name"] == "t3_abc123"
        assert row["subreddit"] == "technology"
        assert row["score"] == 99
        assert row["title"] == "A title"
        assert row["flair"] == "Discussion"
        assert row["created_utc"] == datetime.fromtimestamp(fx.BASE_TS, tz=timezone.utc)
        assert row["created_utc"].tzinfo is not None

    def test_missing_optional_fields_become_null_not_errors(self):
        row = normalize_post(_thing(fx.POST_MISSING_OPTIONAL_FIELDS))
        assert row is not None
        assert row["reddit_id"] == "min001"
        assert row["title"] is None
        assert row["score"] is None
        assert row["upvote_ratio"] is None
        assert row["deleted"] is False

    def test_missing_id_returns_none_rather_than_raising(self):
        assert normalize_post(_thing(fx.MALFORMED_POST_NO_ID)) is None

    def test_missing_timestamp_returns_none(self):
        assert normalize_post(_thing(fx.MALFORMED_POST_NO_TIME)) is None

    def test_non_dict_data_returns_none(self):
        assert normalize_post(Thing(kind="t3", data="not a dict")) is None  # type: ignore[arg-type]

    def test_id_recovered_from_fullname(self):
        row = normalize_post({"name": "t3_xyz789", "subreddit": "test",
                              "created_utc": fx.BASE_TS})
        assert row["reddit_id"] == "xyz789"

    def test_subreddit_recovered_from_permalink(self):
        row = normalize_post({
            "id": "aa1", "created_utc": fx.BASE_TS,
            "permalink": "/r/rescued/comments/aa1/title/",
        })
        assert row["subreddit"] == "rescued"

    def test_null_bytes_are_stripped(self):
        # Postgres rejects NUL in text columns; it must never reach the driver.
        row = normalize_post(_thing(fx.POST_WITH_NULL_BYTE))
        assert "\x00" not in row["selftext"]
        assert row["selftext"] == "beforeafter"

    def test_edited_false_becomes_null(self):
        row = normalize_post(_thing(fx.make_post("e1", edited=False)))
        assert row["edited_utc"] is None

    def test_edited_timestamp_is_parsed(self):
        row = normalize_post(_thing(fx.make_post("e2", edited=fx.BASE_TS + 500)))
        assert row["edited_utc"] == datetime.fromtimestamp(fx.BASE_TS + 500, tz=timezone.utc)

    def test_raw_json_drops_bulky_fields(self):
        row = normalize_post(_thing(fx.make_post("r1")))
        assert "selftext_html" not in row["raw_json"]
        assert "preview" not in row["raw_json"]
        assert row["raw_json"]["id"] == "r1"

    @pytest.mark.parametrize("value", [None, "not-a-number", -1, 0, [], {}])
    def test_garbage_timestamps_do_not_raise(self, value):
        result = normalize_post({"id": "g1", "subreddit": "t", "created_utc": value})
        assert result is None  # rejected, not crashed

    @pytest.mark.parametrize("score", ["not-a-number", None, [], {}])
    def test_garbage_numerics_become_null(self, score):
        row = normalize_post({"id": "g2", "subreddit": "t", "created_utc": fx.BASE_TS,
                              "score": score})
        assert row["score"] is None

    def test_url_overridden_by_dest_wins(self):
        row = normalize_post(_thing(fx.make_post(
            "u1", url="https://reddit.com/x", url_overridden_by_dest="https://real.example"
        )))
        assert row["url"] == "https://real.example"


class TestDeletedRemoved:
    def test_deleted_author_sets_deleted_flag(self):
        row = normalize_post(_thing(fx.DELETED_POST))
        assert row["deleted"] is True
        assert row["author"] == "[deleted]"

    def test_removed_by_moderator_sets_removed_flag(self):
        row = normalize_post(_thing(fx.REMOVED_POST))
        assert row["removed"] is True

    def test_normal_post_has_neither_flag(self):
        row = normalize_post(_thing(fx.make_post("ok1")))
        assert row["deleted"] is False
        assert row["removed"] is False

    def test_detect_state_handles_both_at_once(self):
        deleted, removed = detect_state(
            {"author": "[deleted]", "body": "[removed]"}, "body"
        )
        assert deleted is True
        assert removed is True

    def test_user_writing_the_word_deleted_is_not_a_tombstone(self):
        # Only an exact match counts; a post *about* deletion is normal content.
        deleted, removed = detect_state(
            {"author": "real_user", "selftext": "I think [deleted] posts are odd"}, "selftext"
        )
        assert deleted is False
        assert removed is False


class TestNormalizeComment:
    def test_maps_core_fields(self):
        row = normalize_comment(_thing(fx.make_comment("c1", post_id="abc123")))
        assert row["reddit_id"] == "c1"
        assert row["post_id"] == "abc123"
        assert row["parent_id"] == "t3_abc123"
        assert row["body"] == "A comment."
        assert row["depth"] == 0

    def test_post_id_derived_from_link_id(self):
        row = normalize_comment({"id": "c2", "link_id": "t3_zzz999",
                                 "created_utc": fx.BASE_TS})
        assert row["post_id"] == "zzz999"

    def test_explicit_post_id_overrides_link_id(self):
        row = normalize_comment(
            {"id": "c3", "link_id": "t3_other", "created_utc": fx.BASE_TS},
            post_id="explicit",
        )
        assert row["post_id"] == "explicit"

    def test_without_any_post_reference_returns_none(self):
        assert normalize_comment({"id": "c4", "created_utc": fx.BASE_TS}) is None

    def test_removed_body(self):
        row = normalize_comment(_thing(fx.make_comment("c5", body="[removed]")))
        assert row["removed"] is True

    def test_replies_are_dropped_from_raw_json(self):
        row = normalize_comment(_thing(fx.make_comment("c6")))
        assert "replies" not in row["raw_json"]
        assert "body_html" not in row["raw_json"]


class TestNormalizeSubreddit:
    def test_maps_metadata(self):
        row = normalize_subreddit(fx.make_subreddit_about()["data"])
        assert row["name"] == "technology"
        assert row["subscribers"] == 15_000_000
        assert row["over_18"] is False
        assert row["metadata_fetched_at"] is not None


def test_trim_raw_is_non_destructive_to_the_input():
    original = {"id": "x", "preview": {"big": True}}
    trimmed = trim_raw(original)
    assert "preview" not in trimmed
    assert "preview" in original  # caller's dict untouched
