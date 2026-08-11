"""Reddit client behavior against a mocked API (§40 scenarios 1, 2, 6).

Every test here uses respx — nothing contacts Reddit.
"""

from __future__ import annotations

import httpx
import pytest
import respx

from app.reddit.client import API_BASE, RedditClient
from app.reddit.errors import (
    RedditCircuitOpen,
    RedditForbidden,
    RedditInvalidResponse,
    RedditNotFound,
    RedditRateLimited,
    RedditServerError,
    RedditTransportError,
)
from tests.fixtures import reddit_responses as fx


@pytest.fixture
def client(settings, token_provider):
    return RedditClient(settings, token_provider=token_provider)


class TestSuccessPath:
    @respx.mock
    async def test_fetches_and_parses_a_listing(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(3))
        )
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 3
        assert page.things[0].kind == "t3"
        await client.aclose()

    @respx.mock
    async def test_raw_json_param_is_always_sent(self, client):
        # Without raw_json=1 Reddit HTML-escapes &, < and > in every text body.
        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(1))
        )
        await client.get_subreddit_posts("technology")
        assert route.calls.last.request.url.params["raw_json"] == "1"
        await client.aclose()

    @respx.mock
    async def test_bearer_token_and_user_agent_are_sent(self, client, settings):
        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(1))
        )
        await client.get_subreddit_posts("technology")
        headers = route.calls.last.request.headers
        assert headers["authorization"] == "Bearer test-token"
        assert headers["user-agent"] == settings.reddit_user_agent
        await client.aclose()

    @respx.mock
    async def test_request_is_recorded_for_observability(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(1))
        )
        await client.get_subreddit_posts("technology")
        records = client.drain_request_log()
        assert len(records) == 1
        assert records[0].status_code == 200
        assert records[0].latency_ms is not None
        assert records[0].response_size > 0
        assert client.drain_request_log() == []  # drained, not duplicated
        await client.aclose()


class TestScenario1RateLimited:
    """§40 scenario 1: Reddit returns 429 -> respect Retry-After, wait, retry."""

    @respx.mock
    async def test_429_then_success_retries_and_succeeds(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(429, headers={"retry-after": "0.01"}),
            httpx.Response(200, json=fx.page_of_posts(2)),
        ]
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 2
        assert route.call_count == 2
        assert client.stats.rate_limited == 1
        await client.aclose()

    @respx.mock
    async def test_retry_after_value_is_honored_not_guessed(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(429, headers={"retry-after": "5"}),
            httpx.Response(200, json=fx.page_of_posts(1)),
        ]
        # The limiter must be penalized by the server-specified duration.
        penalized = []
        original = client.rate_limiter.note_rate_limited

        async def spy(retry_after):
            penalized.append(retry_after)
            # Do not actually sleep 5s in a test.
            await original(0.001)

        client.rate_limiter.note_rate_limited = spy
        client.retry_policy = client.retry_policy.__class__(max_retries=3, base=0.001,
                                                            max_delay=0.01)
        await client.get_subreddit_posts("technology")
        assert penalized == [5.0]
        await client.aclose()

    @respx.mock
    async def test_persistent_429_eventually_raises(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(429, headers={"retry-after": "0.001"})
        )
        with pytest.raises(RedditRateLimited):
            await client.get_subreddit_posts("technology")
        await client.aclose()

    @respx.mock
    async def test_falls_back_to_ratelimit_reset_header(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(429, headers={"x-ratelimit-reset": "0.01"}),
            httpx.Response(200, json=fx.page_of_posts(1)),
        ]
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 1
        await client.aclose()


class TestScenario2ServerErrors:
    """§40 scenario 2: 5xx -> exponential backoff, retry."""

    @pytest.mark.parametrize("code", [500, 502, 503, 504])
    @respx.mock
    async def test_5xx_is_retried(self, client, code):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(code),
            httpx.Response(200, json=fx.page_of_posts(1)),
        ]
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 1
        assert route.call_count == 2
        await client.aclose()

    @respx.mock
    async def test_retries_are_bounded_never_infinite(self, client, settings):
        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(503)
        )
        with pytest.raises(RedditServerError):
            await client.get_subreddit_posts("technology")
        assert route.call_count == settings.reddit_max_retries + 1
        await client.aclose()

    @respx.mock
    async def test_network_errors_are_retried(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.ConnectError("connection refused"),
            httpx.Response(200, json=fx.page_of_posts(1)),
        ]
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 1
        await client.aclose()

    @respx.mock
    async def test_timeouts_are_retried_then_surface(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            side_effect=httpx.ReadTimeout("too slow")
        )
        with pytest.raises(RedditTransportError):
            await client.get_subreddit_posts("technology")
        await client.aclose()


class TestNonRetryableStatuses:
    @respx.mock
    async def test_403_is_not_retried(self, client):
        route = respx.get(f"{API_BASE}/r/private/new").mock(return_value=httpx.Response(403))
        with pytest.raises(RedditForbidden):
            await client.get_subreddit_posts("private")
        # Retrying a denial is exactly how access gets revoked.
        assert route.call_count == 1
        await client.aclose()

    @respx.mock
    async def test_404_is_not_retried(self, client):
        route = respx.get(f"{API_BASE}/r/nosuchsub/new").mock(return_value=httpx.Response(404))
        with pytest.raises(RedditNotFound):
            await client.get_subreddit_posts("nosuchsub")
        assert route.call_count == 1
        await client.aclose()

    @respx.mock
    async def test_401_refreshes_the_token_once_then_retries(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(401),
            httpx.Response(200, json=fx.page_of_posts(1)),
        ]
        token_route = respx.post("https://www.reddit.com/api/v1/access_token").mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 1
        assert token_route.called  # the token really was refreshed
        await client.aclose()

    @respx.mock
    async def test_repeated_401_gives_up_rather_than_looping(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(return_value=httpx.Response(401))
        respx.post("https://www.reddit.com/api/v1/access_token").mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        with pytest.raises(Exception) as exc_info:
            await client.get_subreddit_posts("technology")
        assert "Unauthorized" in type(exc_info.value).__name__
        await client.aclose()


class TestCircuitBreaker:
    @respx.mock
    async def test_opens_after_consecutive_failures_and_fails_fast(self, settings,
                                                                   token_provider):
        settings.reddit_circuit_fail_threshold = 2
        settings.reddit_max_retries = 0
        client = RedditClient(settings, token_provider=token_provider)
        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(503)
        )

        for _ in range(2):
            with pytest.raises(RedditServerError):
                await client.get_subreddit_posts("technology")

        calls_before = route.call_count
        with pytest.raises(RedditCircuitOpen):
            await client.get_subreddit_posts("technology")
        # Circuit open means no socket was opened at all.
        assert route.call_count == calls_before
        await client.aclose()

    @respx.mock
    async def test_success_resets_the_failure_count(self, settings, token_provider):
        settings.reddit_circuit_fail_threshold = 2
        settings.reddit_max_retries = 0
        client = RedditClient(settings, token_provider=token_provider)
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(503),
            httpx.Response(200, json=fx.page_of_posts(1)),
            httpx.Response(503),
            httpx.Response(200, json=fx.page_of_posts(1)),
        ]
        with pytest.raises(RedditServerError):
            await client.get_subreddit_posts("technology")
        await client.get_subreddit_posts("technology")
        with pytest.raises(RedditServerError):
            await client.get_subreddit_posts("technology")
        # Would be open if failures accumulated across the success.
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 1
        await client.aclose()


class TestMalformedResponses:
    """§40 scenario 6: malformed data is an error to log, not a crash."""

    @respx.mock
    async def test_non_json_body_raises_typed_error(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, text="<html>Reddit is down</html>")
        )
        with pytest.raises(RedditInvalidResponse):
            await client.get_subreddit_posts("technology")
        await client.aclose()

    @respx.mock
    async def test_error_payload_with_200_status_is_detected(self, client):
        # Reddit sometimes answers errors with HTTP 200 and {"error": 500}.
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json={"error": 500})
        )
        with pytest.raises(RedditInvalidResponse):
            await client.get_subreddit_posts("technology")
        await client.aclose()

    @respx.mock
    async def test_wrong_kind_is_detected(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json={"kind": "t3", "data": {}})
        )
        with pytest.raises(RedditInvalidResponse):
            await client.get_subreddit_posts("technology")
        await client.aclose()

    @respx.mock
    async def test_malformed_child_is_skipped_and_the_page_survives(self, client):
        payload = fx.make_listing([
            fx.make_post("good1"),
            {"kind": "t3", "data": "not an object"},
            {"no_data_key": True},
            fx.make_post("good2"),
        ])
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=payload)
        )
        page = await client.get_subreddit_posts("technology")
        assert len(page) == 2  # the two good posts survived
        await client.aclose()


class TestEndpointSafety:
    """§35: users can never cause an arbitrary Reddit URL to be requested."""

    @pytest.mark.parametrize(
        "bad",
        ["../../admin", "tech/../../x", "a", "x" * 30, "has space", "semi;colon",
         "http://evil.example", "sub/../other", ""],
    )
    async def test_invalid_subreddit_names_are_rejected(self, client, bad):
        with pytest.raises(ValueError):
            await client.get_subreddit_posts(bad)
        await client.aclose()

    @respx.mock
    async def test_r_prefix_and_slashes_are_normalized(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(1))
        )
        await client.get_subreddit_posts("/r/technology/")
        assert route.called
        await client.aclose()

    async def test_invalid_sort_is_rejected(self, client):
        with pytest.raises(ValueError):
            await client.get_subreddit_posts("technology", sort="DROP TABLE posts")
        await client.aclose()

    async def test_empty_search_query_is_rejected(self, client):
        with pytest.raises(ValueError):
            await client.search_posts("")
        await client.aclose()

    async def test_get_info_rejects_oversized_batches(self, client):
        with pytest.raises(ValueError):
            await client.get_info([f"t3_p{i}" for i in range(101)])
        await client.aclose()

    async def test_get_info_rejects_bare_ids(self, client):
        with pytest.raises(ValueError):
            await client.get_info(["abc123"])
        await client.aclose()

    async def test_there_is_no_arbitrary_url_method(self, client):
        # The absence of a generic fetch(url) method is the guarantee.
        for name in ("get", "fetch", "request_url", "raw_request"):
            assert not hasattr(client, name), f"client exposes {name}()"
        await client.aclose()


class TestPagination:
    @respx.mock
    async def test_follows_the_after_cursor(self, client):
        route = respx.get(f"{API_BASE}/r/technology/new")
        route.side_effect = [
            httpx.Response(200, json=fx.page_of_posts(2, 0, after="t3_p00001")),
            httpx.Response(200, json=fx.page_of_posts(2, 2, after="t3_p00003")),
            httpx.Response(200, json=fx.page_of_posts(2, 4, after=None)),
        ]
        pages = [p async for p in client.paginate_subreddit("technology")]
        assert len(pages) == 3
        assert route.calls[1].request.url.params["after"] == "t3_p00001"
        await client.aclose()

    @respx.mock
    async def test_stops_when_cursor_is_exhausted(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(2, after=None))
        )
        pages = [p async for p in client.paginate_subreddit("technology")]
        assert len(pages) == 1
        await client.aclose()

    @respx.mock
    async def test_respects_max_pages_ceiling(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(2, after="t3_more"))
        )
        pages = [p async for p in client.paginate_subreddit("technology", max_pages=3)]
        assert len(pages) == 3  # would loop forever without the cap
        await client.aclose()

    @respx.mock
    async def test_stop_predicate_halts_pagination_early(self, client):
        respx.get(f"{API_BASE}/r/technology/new").mock(
            return_value=httpx.Response(200, json=fx.page_of_posts(2, after="t3_more"))
        )
        pages = [
            p async for p in client.paginate_subreddit("technology", stop=lambda _p: True)
        ]
        assert len(pages) == 1
        await client.aclose()


class TestCommentEndpoint:
    @respx.mock
    async def test_flattens_a_nested_comment_tree(self, client):
        nested = fx.make_comment(
            "parent1",
            replies=fx.make_listing([
                fx.make_comment("child1", parent_id="t1_parent1", depth=1,
                                replies=fx.make_listing([
                                    fx.make_comment("grandchild1",
                                                    parent_id="t1_child1", depth=2)
                                ])),
            ]),
        )
        payload = fx.make_comment_tree(fx.make_post("abc123"), [nested])
        respx.get(f"{API_BASE}/comments/abc123").mock(
            return_value=httpx.Response(200, json=payload)
        )
        _page, comments = await client.get_post_comments("abc123")
        ids = {c.data["id"] for c in comments}
        assert ids == {"parent1", "child1", "grandchild1"}
        await client.aclose()

    @respx.mock
    async def test_more_stubs_are_dropped_not_fetched(self, client):
        payload = fx.make_comment_tree(
            fx.make_post("abc123"),
            [fx.make_comment("c1"), {"kind": "more", "data": {"children": ["x", "y"]}}],
        )
        respx.get(f"{API_BASE}/comments/abc123").mock(
            return_value=httpx.Response(200, json=payload)
        )
        _page, comments = await client.get_post_comments("abc123")
        assert len(comments) == 1
        await client.aclose()

    @respx.mock
    async def test_wrong_shape_raises_typed_error(self, client):
        respx.get(f"{API_BASE}/comments/abc123").mock(
            return_value=httpx.Response(200, json={"kind": "Listing", "data": {}})
        )
        with pytest.raises(RedditInvalidResponse):
            await client.get_post_comments("abc123")
        await client.aclose()
