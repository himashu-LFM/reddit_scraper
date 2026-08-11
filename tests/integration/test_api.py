"""HTTP surface: auth, validation, pagination, job lifecycle, exports."""

from __future__ import annotations

import csv
import io
import json
from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient

from app.database.repositories import content as content_repo
from tests.conftest import requires_db

pytestmark = requires_db

NOW = datetime.now(timezone.utc)


@pytest.fixture
async def api(patched_sessions, monkeypatch):
    """App instance with the scheduler and inline worker disabled.

    Both would compete with the test for the job queue and make assertions
    non-deterministic.
    """
    from app.core import config as config_module

    monkeypatch.setattr(config_module.settings, "scheduler_enabled", False)
    monkeypatch.setattr(config_module.settings, "run_worker_in_api", False)
    monkeypatch.setattr(config_module.settings, "api_keys", [])

    from app.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def seeded(patched_sessions):
    """20 posts and 10 comments across two subreddits."""
    posts = [
        {
            "reddit_id": f"post{i:03d}",
            "name": f"t3_post{i:03d}",
            "subreddit": "technology" if i % 2 == 0 else "programming",
            "author": f"user{i % 5}",
            "title": f"Title {i}" + (" special" if i == 3 else ""),
            "selftext": "Content here",
            "created_utc": NOW - timedelta(hours=i),
            "score": i * 10,
            "num_comments": i,
            "deleted": False,
            "removed": False,
            "first_seen_at": NOW,
            "last_seen_at": NOW,
        }
        for i in range(20)
    ]
    comments = [
        {
            "reddit_id": f"cmt{i:03d}",
            "post_id": "post000",
            "parent_id": "t3_post000",
            "subreddit": "technology",
            "author": f"user{i % 3}",
            "body": f"Comment {i}",
            "created_utc": NOW - timedelta(minutes=i),
            "score": i,
            "deleted": False,
            "removed": False,
            "first_seen_at": NOW,
            "last_seen_at": NOW,
        }
        for i in range(10)
    ]
    async with patched_sessions() as session:
        await content_repo.upsert_posts(session, posts)
        await content_repo.upsert_comments(session, comments)
        await session.commit()
    return {"posts": posts, "comments": comments}


class TestHealth:
    async def test_health_is_always_ok(self, api):
        response = await api.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"

    async def test_readiness_reports_the_database(self, api):
        response = await api.get("/health/ready")
        assert response.json()["database"] is True

    async def test_health_needs_no_api_key(self, api, monkeypatch):
        from app.core import config as config_module

        monkeypatch.setattr(config_module.settings, "api_keys", ["secret"])
        assert (await api.get("/health")).status_code == 200


class TestAuth:
    async def test_protected_route_rejects_a_missing_key(self, api, monkeypatch):
        from app.core import config as config_module
        from app.core import security

        monkeypatch.setattr(config_module.settings, "api_keys", ["secret-key"])
        monkeypatch.setattr(security.settings, "api_keys", ["secret-key"])
        assert (await api.get("/posts")).status_code == 401

    async def test_protected_route_accepts_a_valid_key(self, api, seeded, monkeypatch):
        from app.core import config as config_module
        from app.core import security

        monkeypatch.setattr(config_module.settings, "api_keys", ["secret-key"])
        monkeypatch.setattr(security.settings, "api_keys", ["secret-key"])
        response = await api.get("/posts", headers={"X-API-Key": "secret-key"})
        assert response.status_code == 200

    async def test_bearer_scheme_works_too(self, api, seeded, monkeypatch):
        from app.core import config as config_module
        from app.core import security

        monkeypatch.setattr(config_module.settings, "api_keys", ["secret-key"])
        monkeypatch.setattr(security.settings, "api_keys", ["secret-key"])
        response = await api.get("/posts", headers={"Authorization": "Bearer secret-key"})
        assert response.status_code == 200


class TestJobCreation:
    async def test_creates_a_job(self, api):
        response = await api.post("/jobs", json={"subreddits": ["technology"],
                                                 "include_comments": True})
        assert response.status_code == 201
        body = response.json()
        assert body["status"] == "PENDING"
        assert body["job_type"] == "SUBREDDIT_INCREMENTAL"
        assert "job_id" in body

    async def test_matches_the_documented_response_shape(self, api):
        """§58: POST /jobs returns {job_id, status}."""
        body = (await api.post("/jobs", json={"subreddits": ["technology"],
                                              "include_comments": True})).json()
        assert set(body) >= {"job_id", "status"}
        assert body["status"] == "PENDING"

    async def test_identical_submission_is_deduplicated(self, api):
        payload = {"subreddits": ["technology"], "include_comments": False}
        first = await api.post("/jobs", json=payload)
        second = await api.post("/jobs", json=payload)

        assert first.status_code == 201
        assert second.status_code == 200          # existing job returned
        assert second.json()["deduplicated"] is True
        assert first.json()["job_id"] == second.json()["job_id"]

    async def test_keywords_produce_a_search_job(self, api):
        response = await api.post("/jobs", json={
            "subreddits": ["programming"], "keywords": ["AI agents", "MCP"]
        })
        assert response.json()["job_type"] == "SEARCH"

    async def test_start_date_produces_a_historical_job_with_a_caveat(self, api):
        response = await api.post("/jobs", json={
            "subreddits": ["technology"], "start_date": "2026-01-01T00:00:00Z",
            "end_date": "2026-08-01T00:00:00Z",
        })
        body = response.json()
        assert body["job_type"] == "SUBREDDIT_HISTORICAL"
        # The API states the limitation up front rather than implying completeness.
        assert "1000" in body["message"]

    @pytest.mark.parametrize(
        "payload",
        [
            {},                                              # no targets
            {"subreddits": ["../etc/passwd"]},               # path traversal
            {"subreddits": ["has space"]},
            {"subreddits": ["a"]},                           # too short
            {"subreddits": ["x" * 30]},                      # too long
            {"subreddits": ["technology"], "sort_type": "bogus"},
            {"subreddits": ["technology"], "start_date": "2026-08-01T00:00:00Z",
             "end_date": "2026-01-01T00:00:00Z"},            # inverted range
            {"subreddits": ["technology"], "schedule": "not-a-schedule"},
            {"subreddits": ["t" * 22]},
        ],
    )
    async def test_invalid_specs_are_rejected(self, api, payload):
        response = await api.post("/jobs", json=payload)
        assert response.status_code in (400, 422)

    async def test_too_many_subreddits_is_rejected(self, api):
        response = await api.post("/jobs", json={"subreddits": [f"sub{i:03d}" for i in range(60)]})
        assert response.status_code == 422


class TestJobLifecycle:
    async def test_status_endpoint_returns_counters(self, api):
        job_id = (await api.post("/jobs", json={"subreddits": ["technology"]})).json()["job_id"]
        body = (await api.get(f"/jobs/{job_id}")).json()
        assert body["status"] == "PENDING"
        assert body["counters"]["posts_fetched"] == 0
        assert body["checkpoints"] == []

    async def test_unknown_job_is_404(self, api):
        response = await api.get("/jobs/00000000-0000-0000-0000-000000000000")
        assert response.status_code == 404

    async def test_malformed_uuid_is_422(self, api):
        assert (await api.get("/jobs/not-a-uuid")).status_code == 422

    async def test_pause_then_resume(self, api):
        job_id = (await api.post("/jobs", json={"subreddits": ["technology"]})).json()["job_id"]
        assert (await api.post(f"/jobs/{job_id}/pause")).json()["status"] == "PAUSED"
        assert (await api.post(f"/jobs/{job_id}/resume")).json()["status"] == "PENDING"

    async def test_cancel(self, api):
        job_id = (await api.post("/jobs", json={"subreddits": ["technology"]})).json()["job_id"]
        assert (await api.post(f"/jobs/{job_id}/cancel")).json()["status"] == "CANCELLED"

    async def test_illegal_transition_is_409(self, api):
        job_id = (await api.post("/jobs", json={"subreddits": ["technology"]})).json()["job_id"]
        await api.post(f"/jobs/{job_id}/cancel")
        assert (await api.post(f"/jobs/{job_id}/pause")).status_code == 409

    async def test_cancelled_job_can_be_retried(self, api):
        job_id = (await api.post("/jobs", json={"subreddits": ["technology"]})).json()["job_id"]
        await api.post(f"/jobs/{job_id}/cancel")
        assert (await api.post(f"/jobs/{job_id}/retry")).json()["status"] == "PENDING"

    async def test_job_list_is_filterable(self, api):
        await api.post("/jobs", json={"subreddits": ["technology"]})
        await api.post("/jobs", json={"subreddits": ["programming"], "keywords": ["ai"]})
        body = (await api.get("/jobs", params={"job_type": "SEARCH"})).json()
        assert body["total"] == 1


class TestQueries:
    async def test_lists_posts(self, api, seeded):
        body = (await api.get("/posts")).json()
        assert len(body["items"]) == 20
        assert body["items"][0]["created_utc"] > body["items"][1]["created_utc"]

    async def test_filters_by_subreddit(self, api, seeded):
        body = (await api.get("/posts", params={"subreddit": "technology"})).json()
        assert all(p["subreddit"] == "technology" for p in body["items"])
        assert len(body["items"]) == 10

    async def test_subreddit_filter_is_case_insensitive(self, api, seeded):
        body = (await api.get("/posts", params={"subreddit": "TECHNOLOGY"})).json()
        assert len(body["items"]) == 10

    async def test_filters_by_score_range(self, api, seeded):
        body = (await api.get("/posts", params={"min_score": 100, "max_score": 150})).json()
        assert all(100 <= p["score"] <= 150 for p in body["items"])

    async def test_filters_by_author(self, api, seeded):
        body = (await api.get("/posts", params={"author": "user1"})).json()
        assert all(p["author"] == "user1" for p in body["items"])

    async def test_substring_search(self, api, seeded):
        body = (await api.get("/posts", params={"search": "special"})).json()
        assert len(body["items"]) == 1

    async def test_sql_wildcards_in_search_are_escaped(self, api, seeded):
        # '%' must be a literal, not "match everything".
        body = (await api.get("/posts", params={"search": "%"})).json()
        assert len(body["items"]) == 0

    async def test_sql_injection_attempt_is_harmless(self, api, seeded):
        body = (await api.get("/posts", params={"author": "'; DROP TABLE posts; --"})).json()
        assert body["items"] == []
        assert (await api.get("/posts")).json()["items"]  # table intact

    async def test_cursor_pagination_walks_all_rows_without_repeats(self, api, seeded):
        seen, cursor, pages = [], None, 0
        while pages < 10:
            params = {"limit": 7}
            if cursor:
                params["cursor"] = cursor
            body = (await api.get("/posts", params=params)).json()
            seen.extend(p["reddit_id"] for p in body["items"])
            cursor = body["next_cursor"]
            pages += 1
            if not cursor:
                break
        assert len(seen) == 20
        assert len(set(seen)) == 20        # no duplicates across page boundaries

    async def test_malformed_cursor_is_400(self, api, seeded):
        assert (await api.get("/posts", params={"cursor": "!!!bad!!!"})).status_code == 400

    async def test_limit_is_capped(self, api, seeded, monkeypatch):
        from app.core import config as config_module

        monkeypatch.setattr(config_module.settings, "max_page_size", 5)
        body = (await api.get("/posts", params={"limit": 10_000})).json()
        assert len(body["items"]) <= 5

    async def test_get_single_post(self, api, seeded):
        body = (await api.get("/posts/post000")).json()
        assert body["reddit_id"] == "post000"

    async def test_unknown_post_is_404(self, api, seeded):
        assert (await api.get("/posts/nosuchpost")).status_code == 404

    async def test_comments_filtered_by_post(self, api, seeded):
        body = (await api.get("/comments", params={"post_id": "post000"})).json()
        assert len(body["items"]) == 10

    async def test_subreddits_endpoint(self, api, seeded):
        assert (await api.get("/subreddits")).status_code == 200


class TestMetrics:
    async def test_metrics_endpoint_returns_the_documented_counters(self, api, seeded):
        body = (await api.get("/metrics")).json()
        for key in (
            "reddit_requests_total", "reddit_rate_limit_hits", "reddit_posts_inserted",
            "ingestion_jobs_running", "ingestion_jobs_failed", "posts_stored",
        ):
            assert key in body
        assert body["posts_stored"] == 20

    async def test_subreddit_metrics(self, api, seeded):
        body = (await api.get("/metrics/subreddits")).json()
        assert {row["subreddit"] for row in body} == {"technology", "programming"}

    async def test_dashboard_renders(self, api):
        response = await api.get("/dashboard")
        assert response.status_code == 200
        assert "Reddit Ingestion" in response.text


class TestExports:
    async def test_csv_export_has_a_header_and_all_rows(self, api, seeded):
        response = await api.get("/export", params={"format": "csv", "entity": "posts"})
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/csv")

        rows = list(csv.DictReader(io.StringIO(response.text)))
        assert len(rows) == 20
        assert "reddit_id" in rows[0]
        assert "raw_json" not in rows[0]      # bulky column excluded by design

    async def test_json_export_is_a_valid_array(self, api, seeded):
        response = await api.get("/export", params={"format": "json"})
        payload = json.loads(response.text)
        assert isinstance(payload, list)
        assert len(payload) == 20

    async def test_jsonl_export_is_one_object_per_line(self, api, seeded):
        response = await api.get("/export", params={"format": "jsonl"})
        lines = [line for line in response.text.splitlines() if line.strip()]
        assert len(lines) == 20
        assert all(json.loads(line)["reddit_id"] for line in lines)

    async def test_parquet_export_is_readable(self, api, seeded):
        import pyarrow.parquet as pq

        response = await api.get("/export", params={"format": "parquet"})
        table = pq.read_table(io.BytesIO(response.content))
        assert table.num_rows == 20

    async def test_export_respects_filters(self, api, seeded):
        response = await api.get("/export", params={"format": "jsonl", "subreddit": "technology"})
        lines = [line for line in response.text.splitlines() if line.strip()]
        assert len(lines) == 10

    async def test_comment_export(self, api, seeded):
        response = await api.get("/export", params={"format": "csv", "entity": "comments"})
        rows = list(csv.DictReader(io.StringIO(response.text)))
        assert len(rows) == 10
        assert "body" in rows[0]

    async def test_empty_export_still_returns_a_header(self, api, seeded):
        response = await api.get("/export", params={"format": "csv", "subreddit": "nonexistent"})
        rows = list(csv.DictReader(io.StringIO(response.text)))
        assert rows == []
        assert "reddit_id" in response.text

    async def test_large_export_becomes_an_async_job(self, api, seeded, monkeypatch):
        from app.core import config as config_module

        monkeypatch.setattr(config_module.settings, "export_sync_max_rows", 5)
        response = await api.get("/export", params={"format": "csv"})
        assert response.status_code == 202
        body = json.loads(response.text)
        assert body["status"] == "PENDING"
        assert "export_id" in body

    async def test_job_export(self, api, seeded):
        job_id = (await api.post("/jobs", json={"subreddits": ["technology"]})).json()["job_id"]
        response = await api.get(f"/jobs/{job_id}/export", params={"format": "csv"})
        assert response.status_code == 200

    async def test_export_for_unknown_job_is_404(self, api):
        response = await api.get(
            "/jobs/00000000-0000-0000-0000-000000000000/export", params={"format": "csv"}
        )
        assert response.status_code == 404


class TestDocs:
    async def test_openapi_schema_is_generated(self, api):
        body = (await api.get("/openapi.json")).json()
        assert "/jobs" in body["paths"]
        assert "/posts" in body["paths"]

    async def test_swagger_and_redoc_are_served(self, api):
        assert (await api.get("/docs")).status_code == 200
        assert (await api.get("/redoc")).status_code == 200

    async def test_job_creation_has_documented_examples(self, api):
        body = (await api.get("/openapi.json")).json()
        schema = body["components"]["schemas"]["JobCreateRequest"]
        assert schema.get("examples")
