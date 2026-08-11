"""Liveness and readiness.

Both are unauthenticated on purpose: a load balancer probe cannot present an API
key, and neither endpoint discloses anything sensitive.
"""

from __future__ import annotations

from fastapi import APIRouter, Response, status

from app import __version__
from app.api.schemas import HealthOut, ReadinessOut
from app.core.config import settings
from app.database.session import check_database

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthOut, summary="Liveness probe")
async def health() -> HealthOut:
    """Returns 200 whenever the process is running. No dependencies checked."""
    return HealthOut(status="ok", version=__version__, environment=settings.app_env)


@router.get(
    "/health/ready",
    response_model=ReadinessOut,
    summary="Readiness probe",
    responses={503: {"description": "A dependency is not ready"}},
)
async def readiness(response: Response) -> ReadinessOut:
    """Checks the database and the Reddit configuration.

    Returns 503 when the service cannot actually do its job, so a deploy that is
    missing credentials fails visibly instead of silently collecting nothing.
    """
    db_ok = await check_database()
    problems = settings.validate_runtime()
    reddit_ok = bool(settings.reddit_client_id and settings.reddit_client_secret)

    ready = db_ok and reddit_ok
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    if not db_ok:
        problems.insert(0, "database is unreachable")

    return ReadinessOut(
        status="ready" if ready else "not_ready",
        database=db_ok,
        reddit_configured=reddit_ok,
        problems=problems,
    )
