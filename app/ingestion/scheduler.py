"""Scheduling adapter.

The ingestion logic knows nothing about *what* triggers it. This module is the
only place APScheduler is mentioned; swapping to cron, GitHub Actions or a
serverless timer means calling `reddit-scraper worker run-once` instead and
deleting nothing. That is the §12 "swap the scheduler without rewriting
ingestion" requirement, enforced by keeping the seam this thin.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import get_logger
from app.database.models import IngestionJob, JobStatus, JobType, utcnow
from app.database.repositories import jobs as job_repo
from app.database.session import session_scope
from app.ingestion.retention import run_cleanup

log = get_logger("scheduler")

# Human-friendly cadences -> APScheduler triggers.
INTERVAL_PRESETS: dict[str, timedelta] = {
    "5m": timedelta(minutes=5),
    "10m": timedelta(minutes=10),
    "15m": timedelta(minutes=15),
    "30m": timedelta(minutes=30),
    "hourly": timedelta(hours=1),
    "daily": timedelta(days=1),
}


def build_trigger(schedule: str) -> Any:
    """Accept a preset ('15m', 'hourly') or a 5-field cron expression."""
    schedule = schedule.strip()
    if schedule in INTERVAL_PRESETS:
        return IntervalTrigger(seconds=int(INTERVAL_PRESETS[schedule].total_seconds()))
    if len(schedule.split()) == 5:
        return CronTrigger.from_crontab(schedule)
    raise ValueError(
        f"unrecognized schedule {schedule!r}: use a cron expression or one of "
        f"{sorted(INTERVAL_PRESETS)}"
    )


async def enqueue_recurring_job(template_id: uuid.UUID) -> uuid.UUID | None:
    """Re-arm a recurring job template.

    A recurring template is simply a job that is set back to PENDING on its
    cadence. Its checkpoints persist, so each run picks up exactly where the last
    one stopped — that is what makes recurring collection cheap.
    """
    async with session_scope() as session:
        job = await job_repo.get_job(session, template_id)
        if job is None:
            log.warning("schedule_target_missing", job_id=str(template_id))
            return None
        if job.status in (JobStatus.RUNNING, JobStatus.PENDING):
            log.info("schedule_skipped_still_active", job_id=str(template_id),
                     status=job.status.value)
            return None
        if job.status == JobStatus.PAUSED:
            log.info("schedule_skipped_paused", job_id=str(template_id))
            return None

        job.status = JobStatus.PENDING
        job.run_after = utcnow()
        job.last_error = None
        job.completed_at = None
        log.info("schedule_job_requeued", job_id=str(template_id))
        return job.id


class IngestionScheduler:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or default_settings
        self.scheduler = AsyncIOScheduler(timezone="UTC")
        self._started = False

    def start(self) -> None:
        if self._started:
            return
        self.scheduler.add_job(
            self._cleanup_task,
            CronTrigger(hour=self.settings.cleanup_cron_hour, minute=0),
            id="retention_cleanup",
            replace_existing=True,
            max_instances=1,
        )
        self.scheduler.start()
        self._started = True
        log.info("scheduler_started", cleanup_hour=self.settings.cleanup_cron_hour)

    def shutdown(self) -> None:
        if self._started:
            self.scheduler.shutdown(wait=False)
            self._started = False
            log.info("scheduler_stopped")

    async def _cleanup_task(self) -> None:
        try:
            await run_cleanup(self.settings)
        except Exception:
            log.exception("scheduled_cleanup_failed")

    def schedule_job(self, job_id: uuid.UUID, schedule: str) -> None:
        trigger = build_trigger(schedule)
        self.scheduler.add_job(
            enqueue_recurring_job,
            trigger,
            args=[job_id],
            id=f"job:{job_id}",
            replace_existing=True,
            max_instances=1,
            coalesce=True,          # a backlog of missed runs collapses into one
            misfire_grace_time=300,
        )
        log.info("job_scheduled", job_id=str(job_id), schedule=schedule)

    def unschedule_job(self, job_id: uuid.UUID) -> None:
        try:
            self.scheduler.remove_job(f"job:{job_id}")
            log.info("job_unscheduled", job_id=str(job_id))
        except JobLookupError:
            # Already gone (never scheduled, or removed by another replica).
            log.debug("job_unschedule_noop", job_id=str(job_id))

    def next_run(self, job_id: uuid.UUID) -> datetime | None:
        job = self.scheduler.get_job(f"job:{job_id}")
        return getattr(job, "next_run_time", None) if job else None

    async def restore_from_database(self) -> int:
        """Re-register schedules after a restart.

        The schedule lives in the database (`ingestion_jobs.schedule_cron`), not in
        scheduler state, so no separate job store is needed and a redeploy loses
        nothing.
        """
        from sqlalchemy import select

        restored = 0
        async with session_scope() as session:
            result = await session.execute(
                select(IngestionJob).where(
                    IngestionJob.schedule_cron.is_not(None),
                    IngestionJob.status != JobStatus.CANCELLED,
                )
            )
            for job in result.scalars().all():
                try:
                    self.schedule_job(job.id, job.schedule_cron or "")
                    restored += 1
                except ValueError as exc:
                    log.warning("schedule_restore_failed", job_id=str(job.id), error=str(exc))
        log.info("schedules_restored", count=restored)
        return restored


_scheduler: IngestionScheduler | None = None


def get_scheduler(settings: Settings | None = None) -> IngestionScheduler:
    global _scheduler
    if _scheduler is None:
        _scheduler = IngestionScheduler(settings)
    return _scheduler


__all__ = [
    "IngestionScheduler",
    "JobType",
    "build_trigger",
    "enqueue_recurring_job",
    "get_scheduler",
]
