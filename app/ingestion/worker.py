"""Worker loop: claim a job, run it, repeat.

Works in three deployment shapes without code changes:
  * `run_forever()`  — background task inside the API container (single VPS)
  * `run_once()`     — one pass, then exit (cron / GitHub Actions / serverless)
  * several processes at once — `FOR UPDATE SKIP LOCKED` makes that safe.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import uuid

from app.core.config import Settings
from app.core.config import settings as default_settings
from app.core.logging import bind_job, get_logger
from app.database.models import JobStatus
from app.database.repositories import jobs as job_repo
from app.database.session import session_scope
from app.ingestion.runner import JobRunner

log = get_logger("worker")


def worker_identity() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


class Worker:
    def __init__(self, settings: Settings | None = None, worker_id: str | None = None) -> None:
        self.settings = settings or default_settings
        self.worker_id = worker_id or worker_identity()
        self.runner = JobRunner(self.settings)
        self._stopping = asyncio.Event()
        self.jobs_processed = 0

    def stop(self) -> None:
        self._stopping.set()

    async def aclose(self) -> None:
        await self.runner.aclose()

    async def claim_and_run_one(self) -> JobStatus | None:
        """Claim exactly one job. Returns None when the queue is empty."""
        async with session_scope() as session:
            job = await job_repo.claim_next_job(session, self.worker_id)
            if job is None:
                return None
            # Detach a snapshot: the runner's own sessions must not fight this one.
            session.expunge(job)

        log.info("job_claimed", job_id=str(job.id), worker=self.worker_id)
        try:
            status = await self.runner.run(job)
        except Exception:
            # run() already finalizes on failure; this guards the loop itself.
            log.exception("worker_run_error", job_id=str(job.id))
            status = JobStatus.FAILED
        finally:
            bind_job(None)
        self.jobs_processed += 1
        return status

    async def run_once(self, max_jobs: int = 1) -> int:
        """Drain up to `max_jobs`. This is the cron/serverless entry point."""
        await self.reap_stale()
        processed = 0
        while processed < max_jobs:
            status = await self.claim_and_run_one()
            if status is None:
                break
            processed += 1
        return processed

    async def run_forever(self) -> None:
        log.info("worker_started", worker=self.worker_id,
                 poll_seconds=self.settings.worker_poll_seconds)
        reap_counter = 0
        try:
            while not self._stopping.is_set():
                try:
                    # Reap roughly once a minute, not on every poll.
                    if reap_counter <= 0:
                        await self.reap_stale()
                        reap_counter = max(1, int(60 / max(self.settings.worker_poll_seconds, 1)))
                    reap_counter -= 1

                    status = await self.claim_and_run_one()
                    if status is not None:
                        continue  # more work may be waiting; skip the sleep
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # A transient database outage must not kill the worker.
                    log.exception("worker_loop_error")

                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        self._stopping.wait(), timeout=self.settings.worker_poll_seconds
                    )
        except asyncio.CancelledError:
            log.info("worker_cancelled")
            raise
        finally:
            log.info("worker_stopped", worker=self.worker_id, processed=self.jobs_processed)

    async def reap_stale(self) -> int:
        """Requeue jobs whose worker died. The checkpoint makes this cheap."""
        try:
            async with session_scope() as session:
                count = await job_repo.reap_stale_jobs(session, self.settings.job_stale_seconds)
            if count:
                log.warning("stale_jobs_requeued", count=count)
            return count
        except Exception:
            log.exception("reap_failed")
            return 0
