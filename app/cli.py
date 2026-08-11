"""Operator CLI.

    reddit-scraper job create --subreddit technology
    reddit-scraper job status <job_id>
    reddit-scraper sync technology
    reddit-scraper export <job_id> --format csv
    reddit-scraper cleanup

Also the entry point for cron / GitHub Actions / serverless deployments:

    reddit-scraper worker run-once
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

import typer
from rich.console import Console
from rich.table import Table

from app.core.config import settings
from app.core.logging import configure_logging, get_logger
from app.services.export_service import Entity, ExportFormat

app = typer.Typer(help="Reddit data ingestion platform", no_args_is_help=True)
job_app = typer.Typer(help="Manage ingestion jobs", no_args_is_help=True)
worker_app = typer.Typer(help="Run the ingestion worker", no_args_is_help=True)
db_app = typer.Typer(help="Database utilities", no_args_is_help=True)
app.add_typer(job_app, name="job")
app.add_typer(worker_app, name="worker")
app.add_typer(db_app, name="db")

console = Console()
log = get_logger("cli")


def _init() -> None:
    configure_logging(fmt="console")


def _parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise typer.BadParameter(f"invalid date {value!r}; use YYYY-MM-DD") from exc
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------
@job_app.command("create")
def job_create(
    subreddit: list[str] = typer.Option([], "--subreddit", "-s", help="Repeatable."),
    keyword: list[str] = typer.Option(
        [], "--keyword", "-k", help="Repeatable; makes it a SEARCH job."
    ),
    start_date: str | None = typer.Option(
        None, help="YYYY-MM-DD — requests a historical backfill."
    ),
    end_date: str | None = typer.Option(None, help="YYYY-MM-DD"),
    include_comments: bool = typer.Option(False, "--include-comments"),
    sort: str = typer.Option("new", help="new | hot | top | rising"),
    time_filter: str | None = typer.Option(
        None, help="For --sort top: hour|day|week|month|year|all"
    ),
    max_items: int | None = typer.Option(None, help="Cap items collected per target."),
    schedule: str | None = typer.Option(None, help="Cron expression or 5m/15m/hourly/daily."),
    run: bool = typer.Option(False, "--run", help="Execute immediately instead of queueing."),
) -> None:
    """Create an ingestion job."""
    _init()

    async def _run() -> None:
        from app.database.session import session_scope
        from app.services import job_service

        async with session_scope() as session:
            result = await job_service.create_job(
                session,
                subreddits=list(subreddit),
                keywords=list(keyword),
                start_date=_parse_date(start_date),
                end_date=_parse_date(end_date),
                include_comments=include_comments,
                sort_type=sort,
                time_filter=time_filter,
                max_items_per_target=max_items,
                schedule=schedule,
            )
            job_id = result.job.id
            deduped = result.deduplicated
            job_type = result.job.job_type.value

        if deduped:
            console.print(f"[yellow]Identical job already exists:[/] {job_id}")
        else:
            console.print(f"[green]Created[/] {job_type} job [bold]{job_id}[/]")

        if run:
            from app.ingestion.runner import run_job_by_id

            console.print("Running…")
            status = await run_job_by_id(job_id)
            console.print(f"Finished with status [bold]{status.value}[/]")
            await _print_job(job_id)

    asyncio.run(_run())


@job_app.command("status")
def job_status(job_id: str) -> None:
    """Show a job's counters, checkpoints and recent errors."""
    _init()
    asyncio.run(_print_job(uuid.UUID(job_id)))


async def _print_job(job_id: uuid.UUID) -> None:
    from app.database.session import session_scope
    from app.services import job_service

    async with session_scope() as session:
        try:
            detail = await job_service.job_detail(session, job_id)
        except job_service.JobNotFound:
            console.print(f"[red]No such job:[/] {job_id}")
            raise typer.Exit(1) from None

        job = detail["job"]
        table = Table(show_header=False, box=None)
        table.add_row("id", str(job.id))
        table.add_row("type", job.job_type.value)
        table.add_row("status", job.status.value)
        table.add_row("targets", ", ".join(job.subreddits or job.keywords or []) or "—")
        table.add_row("posts fetched", str(job.total_fetched))
        table.add_row("posts inserted", str(job.total_inserted))
        table.add_row("posts updated", str(job.total_updated))
        table.add_row("duplicates", str(job.total_duplicates))
        table.add_row("comments fetched", str(job.comments_fetched))
        table.add_row("errors", str(job.total_errors))
        table.add_row("api requests", str(job.api_requests_count))
        if job.last_error:
            table.add_row("last error", job.last_error[:200])
        console.print(table)

        if detail["checkpoints"]:
            ck = Table(title="Checkpoints")
            for col in ("subreddit", "scope", "last post", "watermark", "items"):
                ck.add_column(col)
            for c in detail["checkpoints"]:
                ck.add_row(
                    c.subreddit, c.scope, c.last_post_id or "—",
                    c.last_created_utc.isoformat() if c.last_created_utc else "—",
                    str(c.items_done),
                )
            console.print(ck)

        notes = job.notes or {}
        for sub, cov in (notes.get("coverage") or {}).items():
            if not cov.get("complete", True):
                console.print(f"[yellow]r/{sub}: {cov.get('explanation', '')}[/]")


@job_app.command("list")
def job_list(limit: int = typer.Option(20)) -> None:
    """List recent jobs."""
    _init()

    async def _run() -> None:
        from app.database.repositories import jobs as job_repo
        from app.database.session import session_scope

        async with session_scope() as session:
            jobs, total = await job_repo.list_jobs(session, None, None, limit, 0)
            table = Table(title=f"Jobs ({total} total)")
            for col in ("id", "type", "status", "targets", "fetched", "inserted", "errors"):
                table.add_column(col)
            for j in jobs:
                table.add_row(
                    str(j.id)[:8], j.job_type.value.replace("SUBREDDIT_", ""), j.status.value,
                    ", ".join(j.subreddits or j.keywords or [])[:30] or "—",
                    str(j.total_fetched), str(j.total_inserted), str(j.total_errors),
                )
            console.print(table)

    asyncio.run(_run())


@job_app.command("cancel")
def job_cancel(job_id: str) -> None:
    """Request cancellation of a job."""
    _init()

    async def _run() -> None:
        from app.database.session import session_scope
        from app.services import job_service

        async with session_scope() as session:
            job = await job_service.cancel_job(session, uuid.UUID(job_id))
            console.print(f"Job {job.id} → [bold]{job.status.value}[/]")

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# sync / export / cleanup
# ---------------------------------------------------------------------------
@app.command("sync")
def sync(
    subreddits: list[str] = typer.Argument(..., help="Subreddit names."),
    include_comments: bool = typer.Option(False, "--include-comments"),
    sort: str = typer.Option("new"),
    max_items: int | None = typer.Option(None),
) -> None:
    """Create and immediately run an incremental sync. Resumes from checkpoints."""
    _init()

    async def _run() -> None:
        from app.database.session import session_scope
        from app.ingestion.runner import run_job_by_id
        from app.services import job_service

        async with session_scope() as session:
            result = await job_service.create_job(
                session,
                subreddits=list(subreddits),
                include_comments=include_comments,
                sort_type=sort,
                max_items_per_target=max_items,
            )
            job_id = result.job.id

        console.print(f"Syncing {', '.join(subreddits)} (job {str(job_id)[:8]})…")
        status = await run_job_by_id(job_id)
        console.print(f"[bold]{status.value}[/]")
        await _print_job(job_id)

    asyncio.run(_run())


@app.command("export")
def export(
    job_id: str | None = typer.Argument(None, help="Omit to export everything."),
    fmt: str = typer.Option("csv", "--format", "-f", help="csv | json | jsonl | parquet"),
    entity: str = typer.Option("posts", help="posts | comments"),
    output: Path | None = typer.Option(None, "--output", "-o"),
    subreddit: str | None = typer.Option(None),
) -> None:
    """Stream an export to a file. Memory stays flat regardless of row count."""
    _init()
    if fmt not in ("csv", "json", "jsonl", "parquet"):
        raise typer.BadParameter("format must be csv, json, jsonl or parquet")
    if entity not in ("posts", "comments"):
        raise typer.BadParameter("entity must be posts or comments")
    # Narrowed above; cast so the Literal-typed export API is satisfied.
    export_format = cast(ExportFormat, fmt)
    export_entity = cast(Entity, entity)

    async def _run() -> None:
        from sqlalchemy import select

        from app.database.models import Comment, Post
        from app.database.session import session_scope
        from app.services import export_service, job_service, query_service

        subs: list[str] = [subreddit] if subreddit else []
        start = end = None
        parsed_job = uuid.UUID(job_id) if job_id else None

        async with session_scope() as session:
            if parsed_job:
                job = await job_service.get_job_or_raise(session, parsed_job)
                subs = list(job.subreddits or [])
                start, end = job.start_date, job.end_date

            if entity == "posts":
                stmt = query_service.PostFilters(
                    subreddits=subs, start_date=start, end_date=end
                ).apply(select(Post)).order_by(Post.created_utc.desc())
            else:
                stmt = query_service.CommentFilters(
                    subreddit=subs[0] if subs else None, start_date=start, end_date=end
                ).apply(select(Comment)).order_by(Comment.created_utc.desc())

            path = output or Path(export_service.export_filename(entity, fmt, parsed_job))
            path.parent.mkdir(parents=True, exist_ok=True)

            written = 0
            with path.open("wb") as handle:
                async for chunk in export_service.stream_export(
                    session, stmt, export_entity, export_format
                ):
                    handle.write(chunk)
                    written += len(chunk)

        console.print(f"[green]Wrote[/] {path} ({written:,} bytes)")

    asyncio.run(_run())


@app.command("cleanup")
def cleanup(dry_run: bool = typer.Option(False, "--dry-run")) -> None:
    """Apply retention policy: prune raw responses, API logs and expired cache."""
    _init()

    async def _run() -> None:
        from app.ingestion.retention import run_cleanup

        result = await run_cleanup(settings, dry_run=dry_run)
        table = Table(title="Cleanup" + (" (dry run)" if dry_run else ""))
        table.add_column("item")
        table.add_column("rows", justify="right")
        for key, value in result.items():
            table.add_row(key.replace("_", " "), str(value))
        console.print(table)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# worker
# ---------------------------------------------------------------------------
@worker_app.command("run")
def worker_run() -> None:
    """Run the worker loop until interrupted (long-running deployments)."""
    _init()

    async def _run() -> None:
        from app.ingestion.worker import Worker

        worker = Worker(settings)
        try:
            await worker.run_forever()
        finally:
            await worker.aclose()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        console.print("Stopped.")


@worker_app.command("run-once")
def worker_run_once(max_jobs: int = typer.Option(1, help="Jobs to drain before exiting.")) -> None:
    """Process pending jobs, then exit.

    This is the cron / GitHub Actions / serverless entry point — the ingestion
    logic is identical to the long-running worker.
    """
    _init()

    async def _run() -> None:
        from app.ingestion.worker import Worker

        worker = Worker(settings)
        try:
            processed = await worker.run_once(max_jobs=max_jobs)
            console.print(f"Processed {processed} job(s).")
        finally:
            await worker.aclose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# db / config
# ---------------------------------------------------------------------------
@db_app.command("upgrade")
def db_upgrade() -> None:
    """Apply Alembic migrations (equivalent to `alembic upgrade head`)."""
    _init()
    from alembic import command
    from alembic.config import Config

    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", settings.sync_database_url)
    command.upgrade(cfg, "head")
    console.print("[green]Migrations applied.[/]")


@db_app.command("check")
def db_check() -> None:
    """Verify database connectivity."""
    _init()

    async def _run() -> None:
        from app.database.session import check_database

        ok = await check_database()
        console.print("[green]Database reachable.[/]" if ok else "[red]Database unreachable.[/]")
        if not ok:
            raise typer.Exit(1)

    asyncio.run(_run())


@app.command("config")
def show_config() -> None:
    """Show effective configuration. Secrets are shown only as set/not set."""
    _init()
    table = Table(title="Configuration")
    table.add_column("setting")
    table.add_column("value")
    redacted = {"reddit_client_secret", "reddit_refresh_token", "api_keys", "database_url"}
    for name, value in settings.model_dump().items():
        if name in redacted:
            # Plain words, not "[set]" — Rich would parse the brackets as markup
            # and render nothing at all.
            value = "configured" if value else "not set"
        table.add_row(name, str(value))
    console.print(table)

    problems = settings.validate_runtime()
    for problem in problems:
        console.print(f"[yellow]![/] {problem}")
    if not problems:
        console.print("[green]Configuration looks complete.[/]")


def main() -> None:
    app()


if __name__ == "__main__":
    main()
