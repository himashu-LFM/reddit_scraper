"""Structured logging with hard redaction of credentials."""

from __future__ import annotations

import logging
import re
import sys
from typing import Any

import structlog

from app.core.config import settings

# Keys whose values must never reach a log sink.
_SECRET_KEYS = {
    "client_secret", "reddit_client_secret", "password", "secret", "token",
    "access_token", "refresh_token", "authorization", "api_key", "apikey",
    "x-api-key", "code", "credentials",
}
_BEARER_RE = re.compile(r"(bearer\s+)[\w\-.~+/=]+", re.IGNORECASE)
_REDACTED = "***REDACTED***"


def _redact(_logger: Any, _name: str, event_dict: dict) -> dict:
    """Drop secret values by key, and scrub bearer tokens out of free text."""
    for key in list(event_dict):
        if key.lower() in _SECRET_KEYS:
            event_dict[key] = _REDACTED
        else:
            value = event_dict[key]
            if isinstance(value, str) and "bearer " in value.lower():
                event_dict[key] = _BEARER_RE.sub(rf"\1{_REDACTED}", value)
            elif isinstance(value, dict):
                event_dict[key] = {
                    k: (_REDACTED if k.lower() in _SECRET_KEYS else v) for k, v in value.items()
                }
    return event_dict


def configure_logging(level: str | None = None, fmt: str | None = None) -> None:
    level = (level or settings.log_level).upper()
    fmt = fmt or settings.log_format

    logging.basicConfig(format="%(message)s", stream=sys.stdout, level=level, force=True)
    for noisy in ("httpx", "httpcore", "apscheduler.executors.default", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    logging.getLogger("sqlalchemy.engine").setLevel(
        logging.INFO if settings.db_echo else logging.WARNING
    )

    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        _redact,
    ]
    processors.append(
        structlog.processors.JSONRenderer()
        if fmt == "json"
        else structlog.dev.ConsoleRenderer(colors=False)
    )

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(getattr(logging, level, logging.INFO)),
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str = "app") -> structlog.stdlib.BoundLogger:
    return structlog.get_logger(name)


def bind_job(job_id: str | None) -> None:
    """Bind a job id to every log line emitted by this task."""
    structlog.contextvars.clear_contextvars()
    if job_id:
        structlog.contextvars.bind_contextvars(job_id=str(job_id))
