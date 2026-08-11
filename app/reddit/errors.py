"""Typed Reddit client errors.

The distinction that matters is `retryable`: transport faults and 5xx are worth
another attempt, an authorization failure is not. Blindly retrying a 403 is how a
client gets its access revoked.
"""

from __future__ import annotations


class RedditError(Exception):
    retryable: bool = False

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code

    @property
    def error_type(self) -> str:
        return type(self).__name__


class RedditAuthError(RedditError):
    """OAuth failed: bad credentials, or a refresh token that no longer works."""


class RedditUnauthorized(RedditError):
    """401 — token expired. Handled by one refresh + one retry, not by backoff."""

    retryable = False


class RedditForbidden(RedditError):
    """403 — private/quarantined subreddit, or access genuinely denied.

    Never retried. This is the 'fail safely when Reddit denies access' path.
    """


class RedditNotFound(RedditError):
    """404 — banned/nonexistent subreddit or deleted post. Recorded, then skipped."""


class RedditRateLimited(RedditError):
    """429. Retried only after honoring Retry-After."""

    retryable = True

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message, status_code=429)
        self.retry_after = retry_after


class RedditServerError(RedditError):
    retryable = True


class RedditTransportError(RedditError):
    """Timeout, DNS failure, connection reset."""

    retryable = True


class RedditCircuitOpen(RedditError):
    """Too many consecutive failures; calls fail fast until the cooldown elapses."""


class RedditInvalidResponse(RedditError):
    """200 with a body that is not the JSON shape the endpoint promises."""
