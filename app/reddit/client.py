"""The only place in this codebase that talks to Reddit.

Design constraints:
  * There is no `get(url)` method. Callers choose an endpoint *method*; the URL is
    built here from validated components. A user-supplied string can never become
    an arbitrary Reddit request (§35).
  * Every request passes the rate limiter before a socket is opened.
  * Every request — including failures — produces an `api_requests` record.
  * Connections are pooled; a new connection per request is never created.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import get_logger
from app.database.models import utcnow
from app.reddit.errors import (
    RedditError,
    RedditForbidden,
    RedditInvalidResponse,
    RedditNotFound,
    RedditRateLimited,
    RedditServerError,
    RedditTransportError,
    RedditUnauthorized,
)
from app.reddit.models import (
    Page,
    Thing,
    parse_comment_tree,
    parse_listing,
    validate_subreddit_name,
    validate_thing_id,
)
from app.reddit.oauth import TokenProvider
from app.reddit.rate_limiter import RateLimiter
from app.reddit.retry import CircuitBreaker, RetryPolicy, parse_retry_after

log = get_logger("reddit.client")

API_BASE = "https://oauth.reddit.com"

VALID_SORTS = {"new", "hot", "top", "rising", "controversial"}
VALID_TIME_FILTERS = {"hour", "day", "week", "month", "year", "all"}
VALID_SEARCH_SORTS = {"relevance", "hot", "top", "new", "comments"}


@dataclass
class RequestRecord:
    """One row destined for `api_requests`."""

    endpoint: str
    method: str
    started_at: datetime
    completed_at: datetime | None = None
    status_code: int | None = None
    latency_ms: int | None = None
    retry_count: int = 0
    response_size: int | None = None
    error_type: str | None = None
    rate_limited: bool = False
    cached: bool = False
    job_id: uuid.UUID | None = None

    def as_row(self) -> dict:
        return {
            "job_id": self.job_id,
            "endpoint": self.endpoint[:500],
            "method": self.method,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "status_code": self.status_code,
            "latency_ms": self.latency_ms,
            "retry_count": self.retry_count,
            "response_size": self.response_size,
            "error_type": self.error_type,
            "rate_limited": self.rate_limited,
            "cached": self.cached,
        }


@dataclass
class ClientStats:
    requests: int = 0
    failures: int = 0
    rate_limited: int = 0
    retries: int = 0
    bytes_received: int = 0


class RedditClient:
    def __init__(
        self,
        settings: Settings | None = None,
        *,
        token_provider: TokenProvider | None = None,
        rate_limiter: RateLimiter | None = None,
        http_client: httpx.AsyncClient | None = None,
        job_id: uuid.UUID | None = None,
        on_raw_response: Callable[[str, dict, Any, int], Any] | None = None,
    ) -> None:
        self.settings = settings or default_settings
        self.job_id = job_id
        self.token_provider = token_provider or TokenProvider(self.settings)
        self.rate_limiter = rate_limiter or RateLimiter(
            requests_per_minute=self.settings.reddit_requests_per_minute,
            max_concurrency=self.settings.reddit_max_concurrency,
        )
        self.retry_policy = RetryPolicy(
            max_retries=self.settings.reddit_max_retries,
            base=self.settings.reddit_backoff_base,
            max_delay=self.settings.reddit_backoff_max,
        )
        self.breaker = CircuitBreaker(
            fail_threshold=self.settings.reddit_circuit_fail_threshold,
            reset_seconds=self.settings.reddit_circuit_reset_seconds,
        )
        self._client = http_client
        self._owns_client = http_client is None
        self.stats = ClientStats()
        # Drained by the pipeline and written to api_requests in batch.
        self.request_log: list[RequestRecord] = []
        self._on_raw_response = on_raw_response

    # -- lifecycle ---------------------------------------------------------
    async def __aenter__(self) -> RedditClient:
        await self._http()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    async def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=API_BASE,
                timeout=httpx.Timeout(self.settings.reddit_request_timeout),
                limits=httpx.Limits(
                    max_connections=self.settings.reddit_max_connections,
                    max_keepalive_connections=self.settings.reddit_max_keepalive,
                    keepalive_expiry=30.0,
                ),
                headers={"User-Agent": self.settings.reddit_user_agent},
                follow_redirects=False,
            )
        return self._client

    async def aclose(self) -> None:
        if self._client is not None and self._owns_client:
            await self._client.aclose()
        self._client = None
        await self.token_provider.aclose()

    def drain_request_log(self) -> list[RequestRecord]:
        records, self.request_log = self.request_log, []
        return records

    # -- core request ------------------------------------------------------
    async def _request(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET `path` with the full retry/rate-limit/observability treatment.

        Only ever called with paths this module constructs.
        """
        params = {k: v for k, v in (params or {}).items() if v is not None}
        # raw_json=1 stops Reddit HTML-escaping &, < and > in text bodies, which
        # would otherwise silently corrupt every stored selftext.
        params.setdefault("raw_json", 1)

        record = RequestRecord(
            endpoint=path, method="GET", started_at=utcnow(), job_id=self.job_id
        )
        attempt = 0
        last_error: RedditError | None = None
        refreshed_once = False

        while True:
            self.breaker.check()
            await self.rate_limiter.acquire()

            started = time.monotonic()
            try:
                # invalidate() already cleared any stale token; no force needed.
                token = await self.token_provider.get_token()
                client = await self._http()
                async with self.rate_limiter.semaphore:
                    response = await client.get(
                        path, params=params, headers={"Authorization": f"Bearer {token}"}
                    )
            except httpx.TimeoutException as exc:
                last_error = RedditTransportError(f"timeout: {exc!r}")
            except httpx.HTTPError as exc:
                last_error = RedditTransportError(f"{type(exc).__name__}: {exc}")
            else:
                latency_ms = int((time.monotonic() - started) * 1000)
                record.latency_ms = latency_ms
                record.status_code = response.status_code
                record.response_size = len(response.content)
                self.stats.bytes_received += len(response.content)
                await self.rate_limiter.note_headers(dict(response.headers))

                outcome = self._classify(response, path)
                if outcome is None:  # success
                    self.breaker.record_success()
                    self.stats.requests += 1
                    record.completed_at = utcnow()
                    record.retry_count = attempt
                    self.request_log.append(record)
                    log.info(
                        "reddit_request",
                        endpoint=path,
                        status=response.status_code,
                        latency_ms=latency_ms,
                        retries=attempt,
                        bytes=len(response.content),
                    )
                    try:
                        payload = response.json()
                    except ValueError as exc:
                        raise RedditInvalidResponse(
                            f"{path}: response body was not JSON"
                        ) from exc
                    if self._on_raw_response is not None:
                        await self._maybe_store_raw(path, params, payload, response.status_code)
                    return payload
                last_error = outcome

            # ---- failure path ----
            record.error_type = last_error.error_type
            if isinstance(last_error, RedditRateLimited):
                record.rate_limited = True
                self.stats.rate_limited += 1
                await self.rate_limiter.note_rate_limited(last_error.retry_after)

            # 401: refresh the token once and retry immediately, no backoff.
            if isinstance(last_error, RedditUnauthorized) and not refreshed_once:
                refreshed_once = True
                self.token_provider.invalidate()
                log.warning("reddit_token_refresh", endpoint=path)
                attempt += 1
                self.stats.retries += 1
                continue

            if not self.retry_policy.should_retry(attempt, last_error.retryable):
                self.breaker.record_failure()
                self.stats.failures += 1
                record.completed_at = utcnow()
                record.retry_count = attempt
                self.request_log.append(record)
                log.warning(
                    "reddit_request_failed",
                    endpoint=path,
                    error=last_error.error_type,
                    status=record.status_code,
                    attempts=attempt + 1,
                )
                raise last_error

            retry_after = getattr(last_error, "retry_after", None)
            delay = self.retry_policy.delay_for(attempt, retry_after)
            log.warning(
                "reddit_request_retry",
                endpoint=path,
                error=last_error.error_type,
                status=record.status_code,
                attempt=attempt + 1,
                sleep_s=round(delay, 2),
            )
            attempt += 1
            self.stats.retries += 1
            await asyncio.sleep(delay)

    def _classify(self, response: httpx.Response, path: str) -> RedditError | None:
        """Map an HTTP response to an error, or None when it is a success."""
        code = response.status_code
        if 200 <= code < 300:
            return None
        if code == 401:
            return RedditUnauthorized(f"{path}: unauthorized", status_code=401)
        if code == 403:
            return RedditForbidden(
                f"{path}: forbidden — subreddit may be private, quarantined, or "
                "the token lacks the required scope",
                status_code=403,
            )
        if code == 404:
            return RedditNotFound(f"{path}: not found", status_code=404)
        if code == 429:
            retry_after = parse_retry_after(response.headers.get("retry-after"))
            if retry_after is None:
                retry_after = parse_retry_after(response.headers.get("x-ratelimit-reset"))
            return RedditRateLimited(f"{path}: rate limited", retry_after=retry_after or 60.0)
        if code >= 500:
            return RedditServerError(f"{path}: server error {code}", status_code=code)
        # 3xx (Reddit redirects a nonexistent sub to /search) and other 4xx.
        if 300 <= code < 400:
            return RedditNotFound(f"{path}: redirected ({code}) — target likely does not exist",
                                  status_code=code)
        return RedditError(f"{path}: unexpected status {code}", status_code=code)

    async def _maybe_store_raw(self, path: str, params: dict, payload: Any, status: int) -> None:
        try:
            await self._on_raw_response(path, params, payload, status)  # type: ignore[misc]
        except Exception as exc:  # raw storage must never break ingestion
            log.warning("raw_response_store_failed", error=str(exc))

    # -- endpoints ---------------------------------------------------------
    async def get_subreddit_posts(
        self,
        subreddit: str,
        *,
        sort: str = "new",
        after: str | None = None,
        limit: int = 100,
        time_filter: str | None = None,
    ) -> Page:
        sub = validate_subreddit_name(subreddit)
        sort = sort.lower()
        if sort not in VALID_SORTS:
            raise ValueError(f"invalid sort {sort!r}; expected one of {sorted(VALID_SORTS)}")
        params: dict[str, Any] = {"limit": min(max(1, limit), 100), "after": after}
        if sort in ("top", "controversial"):
            tf = (time_filter or "all").lower()
            if tf not in VALID_TIME_FILTERS:
                raise ValueError(f"invalid time_filter {tf!r}")
            params["t"] = tf
        payload = await self._request(f"/r/{sub}/{sort}", params)
        return parse_listing(payload, endpoint=f"/r/{sub}/{sort}")

    async def search_posts(
        self,
        query: str,
        *,
        subreddit: str | None = None,
        sort: str = "new",
        time_filter: str = "all",
        after: str | None = None,
        limit: int = 100,
    ) -> Page:
        if not query or not query.strip():
            raise ValueError("search query must not be empty")
        if len(query) > 512:
            raise ValueError("search query too long (max 512 chars)")
        sort = sort.lower()
        if sort not in VALID_SEARCH_SORTS:
            raise ValueError(f"invalid search sort {sort!r}")
        if time_filter not in VALID_TIME_FILTERS:
            raise ValueError(f"invalid time_filter {time_filter!r}")

        params: dict[str, Any] = {
            "q": query,
            "sort": sort,
            "t": time_filter,
            "limit": min(max(1, limit), 100),
            "after": after,
            "type": "link",
        }
        if subreddit:
            sub = validate_subreddit_name(subreddit)
            params["restrict_sr"] = "true"
            path = f"/r/{sub}/search"
        else:
            path = "/search"
        payload = await self._request(path, params)
        return parse_listing(payload, endpoint=path)

    async def get_post_comments(
        self,
        post_id: str,
        *,
        subreddit: str | None = None,
        sort: str = "top",
        limit: int = 500,
        depth: int | None = None,
    ) -> tuple[Page, list[Thing]]:
        pid = validate_thing_id(post_id)
        path = f"/comments/{pid}"
        if subreddit:
            path = f"/r/{validate_subreddit_name(subreddit)}/comments/{pid}"
        params: dict[str, Any] = {"limit": min(max(1, limit), 500), "sort": sort, "depth": depth}
        payload = await self._request(path, params)
        return parse_comment_tree(payload, endpoint=path)

    async def get_info(self, fullnames: list[str]) -> Page:
        """Batch lookup, up to 100 things per request.

        This is the cheapest endpoint in the API per record and is what makes the
        REFRESH job (re-checking deleted/removed state) affordable.
        """
        if not fullnames:
            return Page(things=[], after=None, before=None, raw={})
        if len(fullnames) > 100:
            raise ValueError("get_info accepts at most 100 fullnames per request")
        for name in fullnames:
            if "_" not in name:
                raise ValueError(f"expected a fullname like t3_abc123, got {name!r}")
            validate_thing_id(name)
        payload = await self._request("/api/info", {"id": ",".join(fullnames)})
        return parse_listing(payload, endpoint="/api/info")

    async def get_post(self, post_id: str) -> Thing | None:
        page = await self.get_info([f"t3_{validate_thing_id(post_id)}"])
        return next(iter(page.things), None)

    async def get_subreddit_info(self, subreddit: str) -> dict[str, Any]:
        sub = validate_subreddit_name(subreddit)
        payload = await self._request(f"/r/{sub}/about", {})
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
            raise RedditInvalidResponse(f"/r/{sub}/about: unexpected payload shape")
        return payload["data"]

    # -- pagination --------------------------------------------------------
    async def paginate_subreddit(
        self,
        subreddit: str,
        *,
        sort: str = "new",
        time_filter: str | None = None,
        start_after: str | None = None,
        max_pages: int | None = None,
        page_size: int = 100,
        stop: Callable[[Page], bool] | None = None,
    ) -> AsyncIterator[Page]:
        """Walk a listing.

        Terminates on: exhausted `after` cursor, an empty page, `max_pages`, or a
        caller-supplied `stop` predicate (the early-stop that makes incremental
        sync cheap). `max_pages` defaults to the configured listing ceiling
        because Reddit stops serving `after` at roughly 1000 items regardless.
        """
        after = start_after
        pages = 0
        cap = max_pages if max_pages is not None else self.settings.max_pages_per_listing
        while pages < cap:
            page = await self.get_subreddit_posts(
                subreddit, sort=sort, after=after, limit=page_size, time_filter=time_filter
            )
            pages += 1
            yield page
            if stop is not None and stop(page):
                return
            if not page.after or len(page) == 0:
                return
            after = page.after

    async def paginate_search(
        self,
        query: str,
        *,
        subreddit: str | None = None,
        sort: str = "new",
        time_filter: str = "all",
        start_after: str | None = None,
        max_pages: int | None = None,
        page_size: int = 100,
        stop: Callable[[Page], bool] | None = None,
    ) -> AsyncIterator[Page]:
        after = start_after
        pages = 0
        cap = max_pages if max_pages is not None else self.settings.max_pages_per_listing
        while pages < cap:
            page = await self.search_posts(
                query,
                subreddit=subreddit,
                sort=sort,
                time_filter=time_filter,
                after=after,
                limit=page_size,
            )
            pages += 1
            yield page
            if stop is not None and stop(page):
                return
            if not page.after or len(page) == 0:
                return
            after = page.after
