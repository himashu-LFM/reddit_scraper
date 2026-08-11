"""Data-quality gate between normalization and the database (§42).

A record that fails here is counted and logged, never silently dropped and never
allowed to abort the batch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

# Reddit launched in 2005; anything older is a corrupt timestamp.
_EPOCH_FLOOR = datetime(2005, 1, 1, tzinfo=timezone.utc)
# Small tolerance for clock skew between us and Reddit.
_FUTURE_TOLERANCE = timedelta(hours=24)


@dataclass
class ValidationReport:
    valid: list[dict] = field(default_factory=list)
    invalid: list[tuple[dict, str]] = field(default_factory=list)

    @property
    def invalid_count(self) -> int:
        return len(self.invalid)


def _check_timestamp(value: Any, now: datetime) -> str | None:
    if not isinstance(value, datetime):
        return "created_utc missing or not a datetime"
    if value.tzinfo is None:
        return "created_utc is naive (must be timezone-aware)"
    if value < _EPOCH_FLOOR:
        return f"created_utc {value.isoformat()} predates Reddit"
    if value > now + _FUTURE_TOLERANCE:
        return f"created_utc {value.isoformat()} is implausibly in the future"
    return None


def validate_post(row: dict, *, now: datetime | None = None) -> str | None:
    """Return an error string, or None when the row is acceptable."""
    now = now or datetime.now(timezone.utc)
    if not row.get("reddit_id"):
        return "reddit_id missing"
    if not row.get("subreddit"):
        return "subreddit missing"
    return _check_timestamp(row.get("created_utc"), now)


def validate_comment(row: dict, *, now: datetime | None = None) -> str | None:
    now = now or datetime.now(timezone.utc)
    if not row.get("reddit_id"):
        return "reddit_id missing"
    if not row.get("post_id"):
        return "post_id missing"
    return _check_timestamp(row.get("created_utc"), now)


def partition_posts(rows: list[dict | None], *, now: datetime | None = None) -> ValidationReport:
    report = ValidationReport()
    for row in rows:
        if row is None:
            report.invalid.append(({}, "record could not be normalized"))
            continue
        error = validate_post(row, now=now)
        if error:
            report.invalid.append((row, error))
        else:
            report.valid.append(row)
    return report


def partition_comments(rows: list[dict | None], *, now: datetime | None = None) -> ValidationReport:
    report = ValidationReport()
    for row in rows:
        if row is None:
            report.invalid.append(({}, "record could not be normalized"))
            continue
        error = validate_comment(row, now=now)
        if error:
            report.invalid.append((row, error))
        else:
            report.valid.append(row)
    return report


def in_date_range(
    row: dict, start: datetime | None, end: datetime | None
) -> bool:
    """Inclusive-start, exclusive-end window filter on created_utc."""
    created = row.get("created_utc")
    if not isinstance(created, datetime):
        return False
    if start is not None and created < start:
        return False
    return not (end is not None and created >= end)
