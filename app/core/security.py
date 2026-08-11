"""API authentication and a small in-process request-rate limiter."""

from __future__ import annotations

import hmac
import time
from collections import defaultdict, deque

from fastapi import Header, HTTPException, Request, status

from app.core.config import settings


def _key_matches(candidate: str) -> bool:
    """Constant-time comparison against every configured key."""
    return any(hmac.compare_digest(candidate, known) for known in settings.api_keys)


async def require_api_key(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    authorization: str | None = Header(default=None),
) -> str:
    """Accept `X-API-Key: <key>` or `Authorization: Bearer <key>`.

    When API_KEYS is empty, auth is disabled — intended for local development only;
    Settings.validate_runtime() refuses to let that state reach production.
    """
    if not settings.auth_enabled:
        return "anonymous"

    candidate = x_api_key
    if not candidate and authorization and authorization.lower().startswith("bearer "):
        candidate = authorization[7:].strip()

    if not candidate or not _key_matches(candidate):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid API key",
            headers={"WWW-Authenticate": "Bearer"},
        )
    # Only ever expose a prefix; the full key must not reach logs or audit rows.
    principal = f"key:{candidate[:6]}"
    request.state.principal = principal
    return principal


class SlidingWindowLimiter:
    """Per-client limiter for our own API (not the Reddit limiter).

    In-process by design: a single-node deployment needs nothing more, and adding
    Redis for this alone would violate the cost constraint.
    """

    def __init__(self, limit_per_minute: int) -> None:
        self.limit = limit_per_minute
        self._hits: dict[str, deque[float]] = defaultdict(deque)

    def check(self, client_id: str) -> tuple[bool, int]:
        now = time.monotonic()
        window = self._hits[client_id]
        while window and now - window[0] > 60.0:
            window.popleft()
        if len(window) >= self.limit:
            retry_after = max(1, int(60.0 - (now - window[0])))
            return False, retry_after
        window.append(now)
        return True, 0

    def prune(self) -> None:
        now = time.monotonic()
        for client_id in list(self._hits):
            window = self._hits[client_id]
            while window and now - window[0] > 60.0:
                window.popleft()
            if not window:
                del self._hits[client_id]


api_limiter = SlidingWindowLimiter(settings.api_rate_limit_per_minute)
