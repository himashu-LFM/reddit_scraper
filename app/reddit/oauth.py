"""Reddit OAuth2.

Two supported grants:
  * `client_credentials` — app-only reads. The default; needs no user account
    and is sufficient for every endpoint this platform uses.
  * `authorization_code` — user context via a stored refresh token, for
    deployments that need it.

Tokens live in memory only. They are never written to the database or a log.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from urllib.parse import urlencode

import httpx

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import get_logger
from app.reddit.errors import RedditAuthError

log = get_logger("reddit.oauth")

TOKEN_URL = "https://www.reddit.com/api/v1/access_token"  # noqa: S105 - endpoint, not a secret
AUTHORIZE_URL = "https://www.reddit.com/api/v1/authorize"
# Refresh this many seconds before actual expiry, so an in-flight request can't
# race the boundary and take a 401.
EXPIRY_MARGIN = 60.0


@dataclass
class Token:
    access_token: str
    expires_at: float
    scope: str = "*"

    @property
    def expired(self) -> bool:
        return time.monotonic() >= self.expires_at - EXPIRY_MARGIN

    def __repr__(self) -> str:  # never leak the token via repr/logs
        return f"<Token scope={self.scope!r} expires_in={self.expires_at - time.monotonic():.0f}s>"


class TokenProvider:
    def __init__(self, settings: Settings | None = None, client: httpx.AsyncClient | None = None):
        self.settings = settings or default_settings
        self._client = client
        self._owns_client = client is None
        self._token: Token | None = None
        self._lock = asyncio.Lock()

    async def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self.settings.reddit_request_timeout,
                headers={"User-Agent": self.settings.reddit_user_agent},
            )
        return self._client

    def authorize_url(self, state: str, scopes: tuple[str, ...] = ("read", "identity")) -> str:
        """Build the consent URL for the authorization_code flow."""
        params = {
            "client_id": self.settings.reddit_client_id,
            "response_type": "code",
            "state": state,
            "redirect_uri": self.settings.reddit_redirect_uri,
            "duration": "permanent",
            "scope": " ".join(scopes),
        }
        return f"{AUTHORIZE_URL}?{urlencode(params)}"

    async def get_token(self, force_refresh: bool = False) -> str:
        """Return a valid bearer token, fetching or refreshing as needed.

        The lock collapses a thundering herd: with N concurrent workers and an
        expired token, exactly one token request goes out.
        """
        async with self._lock:
            if not force_refresh and self._token and not self._token.expired:
                return self._token.access_token
            self._token = await self._fetch_token()
            return self._token.access_token

    async def _fetch_token(self) -> Token:
        s = self.settings
        if not s.reddit_client_id or not s.reddit_client_secret:
            raise RedditAuthError(
                "REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET are not configured"
            )

        if s.reddit_grant_type == "authorization_code":
            if not s.reddit_refresh_token:
                raise RedditAuthError(
                    "REDDIT_GRANT_TYPE=authorization_code requires REDDIT_REFRESH_TOKEN"
                )
            data = {"grant_type": "refresh_token", "refresh_token": s.reddit_refresh_token}
        else:
            data = {"grant_type": "client_credentials"}

        client = await self._http()
        try:
            response = await client.post(
                TOKEN_URL,
                data=data,
                auth=(s.reddit_client_id, s.reddit_client_secret),
                headers={"User-Agent": s.reddit_user_agent},
            )
        except httpx.HTTPError as exc:
            raise RedditAuthError(f"token request failed: {type(exc).__name__}") from exc

        if response.status_code in (401, 403):
            raise RedditAuthError(
                f"Reddit rejected the OAuth credentials (HTTP {response.status_code}). "
                "Check REDDIT_CLIENT_ID/SECRET and that the app type matches the grant."
            )
        if response.status_code != 200:
            raise RedditAuthError(f"token endpoint returned HTTP {response.status_code}")

        try:
            payload = response.json()
        except ValueError as exc:
            raise RedditAuthError("token endpoint returned a non-JSON body") from exc

        access = payload.get("access_token")
        if not access:
            # payload may contain an 'error' field; log the code only, never the body.
            raise RedditAuthError(f"no access_token in response (error={payload.get('error')!r})")

        expires_in = float(payload.get("expires_in", 3600))
        token = Token(
            access_token=access,
            expires_at=time.monotonic() + expires_in,
            scope=payload.get("scope", "*"),
        )
        log.info("reddit_token_acquired", grant=s.reddit_grant_type, expires_in=int(expires_in))
        return token

    async def exchange_code(self, code: str) -> dict:
        """Authorization-code exchange. Returns the raw payload for the operator
        to store as REDDIT_REFRESH_TOKEN; the value is never persisted here."""
        client = await self._http()
        response = await client.post(
            TOKEN_URL,
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": self.settings.reddit_redirect_uri,
            },
            auth=(self.settings.reddit_client_id, self.settings.reddit_client_secret),
            headers={"User-Agent": self.settings.reddit_user_agent},
        )
        if response.status_code != 200:
            raise RedditAuthError(f"code exchange failed: HTTP {response.status_code}")
        return response.json()

    def invalidate(self) -> None:
        self._token = None

    async def aclose(self) -> None:
        if self._client is not None and self._owns_client:
            await self._client.aclose()
        self._client = None
