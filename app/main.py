"""FastAPI application entry point."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app import __version__
from app.api.routes import admin, exports, health, jobs, posts
from app.core.config import settings
from app.core.logging import configure_logging, get_logger
from app.database.session import dispose_engine
from app.ingestion.scheduler import get_scheduler
from app.ingestion.worker import Worker
from app.reddit.errors import RedditError

configure_logging()
log = get_logger("api")

DESCRIPTION = """
A production Reddit **data ingestion service** built on Reddit's official OAuth
Data API.

**What it does**
* Incremental collection with checkpoints — never re-downloads what it already has
* Historical backfill *within the limits the Data API actually supports*
* Keyword/search collection with query caching
* Optional comment collection, gated on threads that actually changed
* Idempotent upserts, so re-running a job never duplicates rows
* Streaming CSV / JSON / JSONL / Parquet exports

**What it deliberately does not do**

No CAPTCHA handling, proxy rotation, account rotation, or any other rate-limit
evasion. Where Reddit's API cannot serve a request, the job reports
`historical_data_unavailable` with an explanation rather than working around it.

**Authentication** — send `X-API-Key: <key>` or `Authorization: Bearer <key>`
when `API_KEYS` is configured.
"""


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    problems = settings.validate_runtime()
    for problem in problems:
        log.warning("startup_configuration_warning", problem=problem)
    if settings.is_production and problems:
        # Refuse to start a production deployment that cannot work or is unsecured.
        raise RuntimeError("invalid production configuration: " + "; ".join(problems))

    worker_task: asyncio.Task | None = None
    worker: Worker | None = None

    if settings.scheduler_enabled:
        scheduler = get_scheduler(settings)
        scheduler.start()
        try:
            await scheduler.restore_from_database()
        except Exception:
            log.exception("schedule_restore_failed")

    if settings.run_worker_in_api:
        # Single-container mode: the API process also drains the job queue. Set
        # RUN_WORKER_IN_API=false when workers run as separate processes.
        worker = Worker(settings)
        worker_task = asyncio.create_task(worker.run_forever(), name="ingestion-worker")
        log.info("inline_worker_started")

    log.info("api_started", version=__version__, env=settings.app_env,
             auth_enabled=settings.auth_enabled)
    try:
        yield
    finally:
        if worker is not None and worker_task is not None:
            worker.stop()
            worker_task.cancel()
            try:
                await worker_task
            except asyncio.CancelledError:
                pass  # expected: we just cancelled it
            except Exception:
                log.exception("worker_shutdown_error")
            await worker.aclose()
        if settings.scheduler_enabled:
            get_scheduler(settings).shutdown()
        await dispose_engine()
        log.info("api_stopped")


app = FastAPI(
    title="Reddit Data Ingestion Platform",
    description=DESCRIPTION,
    version=__version__,
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
)

# CORS is closed by default; only explicitly listed origins are allowed.
if settings.cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "DELETE"],
        allow_headers=["X-API-Key", "Authorization", "Content-Type"],
    )


@app.middleware("http")
async def limit_body_size(request: Request, call_next):
    """Reject oversized bodies before they are parsed (§35)."""
    max_bytes = 1_000_000
    content_length = request.headers.get("content-length")
    if content_length and content_length.isdigit() and int(content_length) > max_bytes:
        return JSONResponse(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            content={"detail": f"request body exceeds {max_bytes} bytes"},
        )
    return await call_next(request)


@app.exception_handler(RedditError)
async def reddit_error_handler(_request: Request, exc: RedditError) -> JSONResponse:
    """Surface Reddit failures as 502, never as an opaque 500."""
    log.warning("reddit_error_response", error=exc.error_type, status=exc.status_code)
    return JSONResponse(
        status_code=status.HTTP_502_BAD_GATEWAY,
        content={"detail": exc.message, "error_type": exc.error_type},
    )


@app.exception_handler(ValueError)
async def value_error_handler(_request: Request, exc: ValueError) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": str(exc), "error_type": "ValueError"},
    )


app.include_router(health.router)
app.include_router(jobs.router)
app.include_router(posts.router)
app.include_router(exports.router)
app.include_router(admin.router)


@app.get("/", include_in_schema=False)
async def root() -> dict:
    return {
        "service": "reddit-data-ingestion",
        "version": __version__,
        "docs": "/docs",
        "dashboard": "/dashboard",
        "health": "/health",
    }
