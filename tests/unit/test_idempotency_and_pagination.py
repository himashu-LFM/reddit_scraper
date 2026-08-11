"""Job idempotency keys (§43), cursor pagination (§44) and config validation."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from app.database.models import JobType
from app.database.repositories.jobs import compute_idempotency_key
from app.services.query_service import InvalidCursor, decode_cursor, encode_cursor

D1 = datetime(2026, 1, 1, tzinfo=timezone.utc)
D2 = datetime(2026, 8, 1, tzinfo=timezone.utc)


def key(**overrides):
    params = {
        "job_type": JobType.SUBREDDIT_INCREMENTAL,
        "subreddits": ["technology"],
        "keywords": [],
        "start_date": None,
        "end_date": None,
        "sort_type": "new",
        "include_comments": False,
    }
    params.update(overrides)
    return compute_idempotency_key(**params)


class TestIdempotencyKey:
    def test_identical_specs_produce_the_same_key(self):
        assert key() == key()

    def test_subreddit_order_does_not_matter(self):
        # ["a","b"] and ["b","a"] describe the same collection job.
        assert key(subreddits=["a", "b"]) == key(subreddits=["b", "a"])

    def test_subreddit_case_does_not_matter(self):
        assert key(subreddits=["Technology"]) == key(subreddits=["technology"])

    def test_keyword_order_does_not_matter(self):
        assert key(keywords=["mcp", "ai"]) == key(keywords=["ai", "mcp"])

    def test_duplicate_targets_collapse(self):
        assert key(subreddits=["a", "a", "b"]) == key(subreddits=["a", "b"])

    @pytest.mark.parametrize(
        "overrides",
        [
            {"subreddits": ["other"]},
            {"keywords": ["ai"]},
            {"start_date": D1},
            {"end_date": D2},
            {"sort_type": "top"},
            {"include_comments": True},
            {"job_type": JobType.SUBREDDIT_HISTORICAL},
        ],
    )
    def test_any_meaningful_difference_changes_the_key(self, overrides):
        assert key(**overrides) != key()

    def test_key_is_a_hex_sha256(self):
        result = key()
        assert len(result) == 64
        assert all(c in "0123456789abcdef" for c in result)

    def test_accepts_a_plain_string_job_type(self):
        assert key(job_type="SUBREDDIT_INCREMENTAL") == key()


class TestCursors:
    def test_round_trips_a_datetime_cursor(self):
        cursor = encode_cursor(D1, 12345)
        value, row_id = decode_cursor(cursor)
        assert value == D1
        assert row_id == 12345

    def test_round_trips_an_integer_cursor(self):
        value, row_id = decode_cursor(encode_cursor(42, 7))
        assert value == 42
        assert row_id == 7

    def test_cursor_is_url_safe(self):
        cursor = encode_cursor(D1, 999)
        assert all(c.isalnum() or c in "-_" for c in cursor)

    @pytest.mark.parametrize(
        "bad", ["not-base64!!", "", "YWJj", "eyJ4Ijoxf" "Q", "!!!!"]
    )
    def test_malformed_cursors_raise_invalid_cursor(self, bad):
        with pytest.raises(InvalidCursor):
            decode_cursor(bad)

    def test_cursor_does_not_leak_a_row_offset(self):
        # A cursor encodes a sort position, not "row N of the table".
        import base64
        import json

        decoded = json.loads(base64.urlsafe_b64decode(encode_cursor(D1, 5) + "==").decode())
        assert set(decoded) == {"v", "i"}


class TestSettings:
    def test_csv_env_values_become_lists(self):
        from app.core.config import Settings

        s = Settings(api_keys="a, b ,c", cors_origins="http://x,http://y")
        assert s.api_keys == ["a", "b", "c"]
        assert s.cors_origins == ["http://x", "http://y"]

    def test_empty_csv_becomes_an_empty_list(self):
        from app.core.config import Settings

        assert Settings(api_keys="").api_keys == []

    def test_sync_url_is_derived_for_alembic(self):
        from app.core.config import Settings

        s = Settings(database_url="postgresql+asyncpg://u:p@h/db")
        assert "asyncpg" not in s.sync_database_url

    def test_sync_driver_url_is_upgraded_to_async(self):
        # A sync URL would otherwise fail deep inside AsyncEngine with a confusing error.
        from app.core.config import Settings

        assert Settings(database_url="postgresql://u:p@h/db").database_url.startswith(
            "postgresql+asyncpg://"
        )

    def test_empty_retention_means_keep_forever(self):
        from app.core.config import Settings

        assert Settings(post_retention_days="").post_retention_days is None

    def test_auth_disabled_without_keys(self):
        from app.core.config import Settings

        assert Settings(api_keys=[]).auth_enabled is False
        assert Settings(api_keys=["k"]).auth_enabled is True

    def test_production_without_api_keys_is_reported_as_a_problem(self):
        from app.core.config import Settings

        problems = Settings(
            app_env="production", api_keys=[],
            reddit_client_id="x", reddit_client_secret="y",
            reddit_user_agent="web:app:v1 (by /u/real)",
        ).validate_runtime()
        assert any("API_KEYS" in p for p in problems)

    def test_placeholder_user_agent_is_reported(self):
        from app.core.config import Settings

        problems = Settings(
            reddit_client_id="x", reddit_client_secret="y",
            reddit_user_agent="web:reddit-data-platform:v1.0.0 (by /u/unset)",
        ).validate_runtime()
        assert any("USER_AGENT" in p for p in problems)

    def test_page_size_cannot_exceed_reddits_maximum(self):
        from pydantic import ValidationError

        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings(page_size=500)


class TestScheduleTriggers:
    def test_presets_are_accepted(self):
        from app.ingestion.scheduler import build_trigger

        for preset in ("5m", "15m", "hourly", "daily"):
            assert build_trigger(preset) is not None

    def test_cron_expressions_are_accepted(self):
        from app.ingestion.scheduler import build_trigger

        assert build_trigger("*/10 * * * *") is not None

    @pytest.mark.parametrize("bad", ["every minute", "", "1 2 3", "not-a-schedule"])
    def test_invalid_schedules_are_rejected(self, bad):
        from app.ingestion.scheduler import build_trigger

        with pytest.raises(ValueError):
            build_trigger(bad)
