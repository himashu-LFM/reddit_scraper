"""Shared FastAPI dependencies."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Annotated

from fastapi import Depends, HTTPException, Query, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.security import api_limiter, require_api_key
from app.database.session import get_session

SessionDep = Annotated[AsyncSession, Depends(get_session)]
PrincipalDep = Annotated[str, Depends(require_api_key)]


async def enforce_api_rate_limit(request: Request, principal: PrincipalDep) -> str:
    """Rate limit our own API (§35).

    Keyed by principal when authenticated, else by client address — an
    unauthenticated deployment is development-only, but it still should not be
    trivially hammerable.
    """
    client_id = principal if principal != "anonymous" else (
        request.client.host if request.client else "unknown"
    )
    allowed, retry_after = api_limiter.check(client_id)
    if not allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="API rate limit exceeded",
            headers={"Retry-After": str(retry_after)},
        )
    return principal


AuthDep = Annotated[str, Depends(enforce_api_rate_limit)]


def pagination_limit(
    limit: int = Query(
        default=100, ge=1, description="Rows per page; capped by MAX_PAGE_SIZE."
    ),
) -> int:
    """Hard cap on page size — there is no unbounded query in this API."""
    return min(limit, settings.max_page_size)


LimitDep = Annotated[int, Depends(pagination_limit)]


def normalize_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(
        timezone.utc
    )
