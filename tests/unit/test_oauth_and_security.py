"""OAuth token handling, secret redaction, and API authentication."""

from __future__ import annotations

import asyncio
import logging
import time

import httpx
import pytest
import respx

from app.core.logging import _redact, configure_logging
from app.core.security import SlidingWindowLimiter
from app.reddit.errors import RedditAuthError
from app.reddit.oauth import TOKEN_URL, Token, TokenProvider
from tests.fixtures import reddit_responses as fx


class TestTokenProvider:
    @respx.mock
    async def test_fetches_a_client_credentials_token(self, settings):
        route = respx.post(TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        provider = TokenProvider(settings)
        token = await provider.get_token()
        assert token == "test-access-token"
        assert route.calls.last.request.content == b"grant_type=client_credentials"
        await provider.aclose()

    @respx.mock
    async def test_token_is_cached_between_calls(self, settings):
        route = respx.post(TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        provider = TokenProvider(settings)
        await provider.get_token()
        await provider.get_token()
        await provider.get_token()
        assert route.call_count == 1  # cached, not re-fetched
        await provider.aclose()

    @respx.mock
    async def test_concurrent_callers_trigger_one_token_request(self, settings):
        route = respx.post(TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        provider = TokenProvider(settings)
        await asyncio.gather(*(provider.get_token() for _ in range(10)))
        assert route.call_count == 1  # the lock collapsed the herd
        await provider.aclose()

    @respx.mock
    async def test_expired_token_is_refreshed(self, settings):
        route = respx.post(TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        provider = TokenProvider(settings)
        provider._token = Token(access_token="stale", expires_at=time.monotonic() - 1)
        token = await provider.get_token()
        assert token == "test-access-token"
        assert route.call_count == 1
        await provider.aclose()

    async def test_token_expires_early_by_a_safety_margin(self):
        # Expiring exactly at the boundary lets an in-flight request take a 401.
        token = Token(access_token="x", expires_at=time.monotonic() + 30)
        assert token.expired is True
        assert Token(access_token="x", expires_at=time.monotonic() + 300).expired is False

    async def test_repr_never_exposes_the_token(self):
        token = Token(access_token="super-secret-value", expires_at=time.monotonic() + 60)
        assert "super-secret-value" not in repr(token)

    @respx.mock
    async def test_bad_credentials_raise_a_clear_error(self, settings):
        respx.post(TOKEN_URL).mock(return_value=httpx.Response(401))
        provider = TokenProvider(settings)
        with pytest.raises(RedditAuthError, match="credentials"):
            await provider.get_token()
        await provider.aclose()

    async def test_missing_credentials_fail_before_any_network_call(self, settings):
        settings.reddit_client_id = ""
        provider = TokenProvider(settings)
        with pytest.raises(RedditAuthError, match="not configured"):
            await provider.get_token()
        await provider.aclose()

    async def test_authorization_code_grant_requires_a_refresh_token(self, settings):
        settings.reddit_grant_type = "authorization_code"
        settings.reddit_refresh_token = ""
        provider = TokenProvider(settings)
        with pytest.raises(RedditAuthError, match="REDDIT_REFRESH_TOKEN"):
            await provider.get_token()
        await provider.aclose()

    @respx.mock
    async def test_refresh_token_grant_sends_the_right_body(self, settings):
        settings.reddit_grant_type = "authorization_code"
        settings.reddit_refresh_token = "rt-123"
        route = respx.post(TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fx.TOKEN_RESPONSE)
        )
        provider = TokenProvider(settings)
        await provider.get_token()
        body = route.calls.last.request.content.decode()
        assert "grant_type=refresh_token" in body
        await provider.aclose()

    @respx.mock
    async def test_non_json_token_response_is_handled(self, settings):
        respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, text="<html/>"))
        provider = TokenProvider(settings)
        with pytest.raises(RedditAuthError):
            await provider.get_token()
        await provider.aclose()

    def test_authorize_url_contains_the_expected_params(self, settings):
        url = TokenProvider(settings).authorize_url(state="xyz")
        assert "client_id=test-client-id" in url
        assert "state=xyz" in url
        assert "duration=permanent" in url


class TestSecretRedaction:
    """§27: credentials must never reach a log sink."""

    def test_secret_keys_are_redacted(self):
        result = _redact(None, "info", {
            "event": "x", "client_secret": "hunter2", "access_token": "abc",
            "api_key": "k", "password": "p",
        })
        assert "hunter2" not in str(result)
        assert result["client_secret"] == "***REDACTED***"
        assert result["access_token"] == "***REDACTED***"
        assert result["api_key"] == "***REDACTED***"

    def test_bearer_tokens_in_free_text_are_scrubbed(self):
        result = _redact(None, "info", {
            "event": "req", "headers": "Authorization: Bearer eyJhbGciOi.secret.value"
        })
        assert "eyJhbGciOi.secret.value" not in result["headers"]

    def test_nested_dict_secrets_are_redacted(self):
        result = _redact(None, "info", {"params": {"code": "auth-code", "limit": 100}})
        assert result["params"]["code"] == "***REDACTED***"
        assert result["params"]["limit"] == 100

    def test_ordinary_fields_pass_through_untouched(self):
        result = _redact(None, "info", {"subreddit": "technology", "status": 200})
        assert result["subreddit"] == "technology"
        assert result["status"] == 200

    def test_configure_logging_installs_the_processor(self, caplog):
        configure_logging(level="INFO", fmt="json")
        import structlog

        with caplog.at_level(logging.INFO):
            structlog.get_logger("test").info("event", client_secret="leak-me")
        assert "leak-me" not in caplog.text


class TestApiRateLimiter:
    def test_allows_up_to_the_limit(self):
        limiter = SlidingWindowLimiter(3)
        assert all(limiter.check("client")[0] for _ in range(3))

    def test_blocks_past_the_limit_with_retry_after(self):
        limiter = SlidingWindowLimiter(2)
        limiter.check("client")
        limiter.check("client")
        allowed, retry_after = limiter.check("client")
        assert allowed is False
        assert retry_after >= 1

    def test_clients_are_tracked_independently(self):
        limiter = SlidingWindowLimiter(1)
        assert limiter.check("a")[0] is True
        assert limiter.check("b")[0] is True   # b unaffected by a
        assert limiter.check("a")[0] is False

    def test_prune_releases_memory_for_idle_clients(self):
        limiter = SlidingWindowLimiter(5)
        limiter.check("gone")
        limiter._hits["gone"][0] -= 120  # pretend the hit is two minutes old
        limiter.prune()
        assert "gone" not in limiter._hits


class TestApiKeyAuth:
    async def test_auth_is_bypassed_when_no_keys_are_configured(self, monkeypatch):
        from app.core import security

        monkeypatch.setattr(security.settings, "api_keys", [])
        result = await security.require_api_key(_FakeRequest(), None, None)
        assert result == "anonymous"

    async def test_valid_key_in_header_is_accepted(self, monkeypatch):
        from app.core import security

        monkeypatch.setattr(security.settings, "api_keys", ["good-key"])
        result = await security.require_api_key(_FakeRequest(), "good-key", None)
        assert result.startswith("key:")

    async def test_valid_bearer_token_is_accepted(self, monkeypatch):
        from app.core import security

        monkeypatch.setattr(security.settings, "api_keys", ["good-key"])
        result = await security.require_api_key(_FakeRequest(), None, "Bearer good-key")
        assert result.startswith("key:")

    @pytest.mark.parametrize("candidate", [None, "", "wrong-key", "good-ke", "good-keyy"])
    async def test_invalid_keys_are_rejected(self, monkeypatch, candidate):
        from fastapi import HTTPException

        from app.core import security

        monkeypatch.setattr(security.settings, "api_keys", ["good-key"])
        with pytest.raises(HTTPException) as exc_info:
            await security.require_api_key(_FakeRequest(), candidate, None)
        assert exc_info.value.status_code == 401

    async def test_principal_never_contains_the_whole_key(self, monkeypatch):
        from app.core import security

        monkeypatch.setattr(security.settings, "api_keys", ["supersecretkey123"])
        result = await security.require_api_key(_FakeRequest(), "supersecretkey123", None)
        assert "supersecretkey123" not in result


class _FakeRequest:
    def __init__(self) -> None:
        self.state = type("S", (), {})()
        self.client = type("C", (), {"host": "127.0.0.1"})()
