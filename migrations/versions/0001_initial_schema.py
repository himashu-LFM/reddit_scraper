"""Initial schema: content, jobs, checkpoints, raw layer and observability.

Revision ID: 0001
Revises:
Create Date: 2026-08-10
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)

job_type_enum = postgresql.ENUM(
    "SUBREDDIT_INCREMENTAL", "SUBREDDIT_HISTORICAL", "SEARCH", "COMMENT_SYNC", "REFRESH",
    name="job_type",
    create_type=False,
)
job_status_enum = postgresql.ENUM(
    "PENDING", "RUNNING", "PAUSED", "COMPLETED", "FAILED", "CANCELLED",
    name="job_status",
    create_type=False,
)


def upgrade() -> None:
    bind = op.get_bind()
    job_type_enum.create(bind, checkfirst=True)
    job_status_enum.create(bind, checkfirst=True)

    # ---------------------------------------------------------------- jobs
    op.create_table(
        "ingestion_jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_type", job_type_enum, nullable=False),
        sa.Column("status", job_status_enum, nullable=False),
        sa.Column("subreddits", postgresql.ARRAY(sa.String(length=128)), nullable=True),
        sa.Column("keywords", postgresql.ARRAY(sa.String(length=256)), nullable=True),
        sa.Column("start_date", TS, nullable=True),
        sa.Column("end_date", TS, nullable=True),
        sa.Column("include_comments", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("sort_type", sa.String(length=16), nullable=True),
        sa.Column("time_filter", sa.String(length=16), nullable=True),
        sa.Column("max_items_per_target", sa.Integer(), nullable=True),
        sa.Column("idempotency_key", sa.String(length=64), nullable=False),
        sa.Column("schedule_cron", sa.String(length=128), nullable=True),
        sa.Column("run_after", TS, nullable=True),
        sa.Column("total_fetched", sa.Integer(), server_default="0", nullable=False),
        sa.Column("total_inserted", sa.Integer(), server_default="0", nullable=False),
        sa.Column("total_updated", sa.Integer(), server_default="0", nullable=False),
        sa.Column("total_duplicates", sa.Integer(), server_default="0", nullable=False),
        sa.Column("total_errors", sa.Integer(), server_default="0", nullable=False),
        sa.Column("comments_fetched", sa.Integer(), server_default="0", nullable=False),
        sa.Column("comments_inserted", sa.Integer(), server_default="0", nullable=False),
        sa.Column("failed_record_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("failed_request_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("api_requests_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("attempt", sa.Integer(), server_default="0", nullable=False),
        sa.Column("worker_id", sa.String(length=128), nullable=True),
        sa.Column("heartbeat_at", TS, nullable=True),
        sa.Column("cancel_requested", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("started_at", TS, nullable=True),
        sa.Column("completed_at", TS, nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("notes", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("created_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key"),
    )
    # Worker claim query: WHERE status = 'PENDING' ORDER BY created_at.
    op.create_index("ix_jobs_status_created", "ingestion_jobs", ["status", "created_at"])
    op.create_index("ix_jobs_created_at", "ingestion_jobs", ["created_at"])
    # Stale-job reaper. Partial: only RUNNING rows are ever scanned, and there
    # are normally a handful, so a full index would be wasted write cost.
    op.create_index(
        "ix_jobs_heartbeat", "ingestion_jobs", ["heartbeat_at"],
        postgresql_where=sa.text("status = 'RUNNING'"),
    )

    # --------------------------------------------------------------- posts
    op.create_table(
        "posts",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("reddit_id", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=48), nullable=True),
        sa.Column("subreddit", sa.String(length=128), nullable=False),
        sa.Column("subreddit_id", sa.String(length=32), nullable=True),
        sa.Column("author", sa.String(length=128), nullable=True),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("selftext", sa.Text(), nullable=True),
        sa.Column("url", sa.Text(), nullable=True),
        sa.Column("permalink", sa.Text(), nullable=True),
        sa.Column("domain", sa.String(length=256), nullable=True),
        sa.Column("created_utc", TS, nullable=False),
        sa.Column("edited_utc", TS, nullable=True),
        sa.Column("score", sa.Integer(), nullable=True),
        sa.Column("upvote_ratio", sa.Float(), nullable=True),
        sa.Column("num_comments", sa.Integer(), nullable=True),
        sa.Column("is_self", sa.Boolean(), nullable=True),
        sa.Column("is_video", sa.Boolean(), nullable=True),
        sa.Column("is_original_content", sa.Boolean(), nullable=True),
        sa.Column("over_18", sa.Boolean(), nullable=True),
        sa.Column("spoiler", sa.Boolean(), nullable=True),
        sa.Column("stickied", sa.Boolean(), nullable=True),
        sa.Column("locked", sa.Boolean(), nullable=True),
        sa.Column("archived", sa.Boolean(), nullable=True),
        sa.Column("distinguished", sa.String(length=32), nullable=True),
        sa.Column("flair", sa.Text(), nullable=True),
        sa.Column("thumbnail", sa.Text(), nullable=True),
        sa.Column("media", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("post_hint", sa.String(length=64), nullable=True),
        sa.Column("raw_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("deleted", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("removed", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("comments_synced_at", TS, nullable=True),
        sa.Column("comments_synced_count", sa.Integer(), nullable=True),
        sa.Column("purged_at", TS, nullable=True),
        sa.Column("first_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("last_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("char_length(reddit_id) > 0", name="ck_posts_reddit_id_nonempty"),
        sa.PrimaryKeyConstraint("id"),
        # THE deduplication constraint. Everything idempotent depends on it.
        sa.UniqueConstraint("reddit_id"),
    )
    op.create_index("ix_posts_subreddit_created", "posts", ["subreddit", "created_utc"])
    op.create_index("ix_posts_subreddit_score", "posts", ["subreddit", "score"])
    op.create_index("ix_posts_created_utc", "posts", ["created_utc"])
    # Partial: '[deleted]' would otherwise dominate this index with no selectivity.
    op.create_index(
        "ix_posts_author", "posts", ["author"], postgresql_where=sa.text("NOT deleted")
    )
    # Drives COMMENT_SYNC candidate selection.
    op.create_index("ix_posts_comments_sync", "posts", ["comments_synced_at", "num_comments"])

    # ------------------------------------------------------------ comments
    op.create_table(
        "comments",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("reddit_id", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=48), nullable=True),
        sa.Column("post_id", sa.String(length=32), nullable=False),
        sa.Column("parent_id", sa.String(length=48), nullable=True),
        sa.Column("subreddit", sa.String(length=128), nullable=True),
        sa.Column("author", sa.String(length=128), nullable=True),
        sa.Column("body", sa.Text(), nullable=True),
        sa.Column("created_utc", TS, nullable=False),
        sa.Column("edited_utc", TS, nullable=True),
        sa.Column("score", sa.Integer(), nullable=True),
        sa.Column("is_submitter", sa.Boolean(), nullable=True),
        sa.Column("stickied", sa.Boolean(), nullable=True),
        sa.Column("distinguished", sa.String(length=32), nullable=True),
        sa.Column("depth", sa.Integer(), nullable=True),
        sa.Column("permalink", sa.Text(), nullable=True),
        sa.Column("deleted", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("removed", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("raw_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("purged_at", TS, nullable=True),
        sa.Column("first_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("last_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("reddit_id"),
    )
    # No FK to posts.reddit_id on purpose: a comment can arrive before its post
    # (e.g. a search job matches a comment permalink first).
    op.create_index("ix_comments_post_created", "comments", ["post_id", "created_utc"])
    op.create_index("ix_comments_created_utc", "comments", ["created_utc"])
    op.create_index("ix_comments_subreddit_created", "comments", ["subreddit", "created_utc"])
    op.create_index(
        "ix_comments_author", "comments", ["author"], postgresql_where=sa.text("NOT deleted")
    )

    # ---------------------------------------------------------- subreddits
    op.create_table(
        "subreddits",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(length=128), nullable=False),
        sa.Column("reddit_id", sa.String(length=32), nullable=True),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("public_description", sa.Text(), nullable=True),
        sa.Column("subscribers", sa.Integer(), nullable=True),
        sa.Column("created_utc", TS, nullable=True),
        sa.Column("over_18", sa.Boolean(), nullable=True),
        sa.Column("subreddit_type", sa.String(length=32), nullable=True),
        sa.Column("raw_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("metadata_fetched_at", TS, nullable=True),
        sa.Column("first_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("last_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name"),
    )
    op.create_index("ix_subreddits_name", "subreddits", ["name"])

    # ------------------------------------------------------------- authors
    op.create_table(
        "authors",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("username", sa.String(length=128), nullable=False),
        sa.Column("reddit_id", sa.String(length=32), nullable=True),
        sa.Column("post_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("comment_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("first_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("last_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("username"),
    )

    # ------------------------------------------------------ search_matches
    op.create_table(
        "search_matches",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("keyword", sa.String(length=256), nullable=False),
        sa.Column("query", sa.Text(), nullable=False),
        sa.Column("subreddit", sa.String(length=128), nullable=True),
        sa.Column("post_id", sa.String(length=32), nullable=False),
        sa.Column("post_created_utc", TS, nullable=True),
        sa.Column("first_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("last_seen_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["ingestion_jobs.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        # One post can match many keywords; re-running a search must not duplicate.
        sa.UniqueConstraint("keyword", "post_id", name="uq_search_match_keyword_post"),
    )
    op.create_index("ix_search_matches_keyword", "search_matches",
                    ["keyword", "post_created_utc"])

    # ------------------------------------------------ ingestion_checkpoints
    op.create_table(
        "ingestion_checkpoints",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("subreddit", sa.String(length=128), nullable=False),
        sa.Column("scope", sa.String(length=128), server_default="default", nullable=False),
        sa.Column("last_post_id", sa.String(length=32), nullable=True),
        sa.Column("last_created_utc", TS, nullable=True),
        sa.Column("cursor", sa.String(length=64), nullable=True),
        sa.Column("pages_done", sa.Integer(), server_default="0", nullable=False),
        sa.Column("items_done", sa.Integer(), server_default="0", nullable=False),
        sa.Column("exhausted", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("last_successful_request", TS, nullable=True),
        sa.Column("updated_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["ingestion_jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("job_id", "subreddit", "scope",
                            name="uq_checkpoint_job_sub_scope"),
    )
    op.create_index("ix_checkpoints_job_id", "ingestion_checkpoints", ["job_id"])
    # Cross-job resume: a new job inherits the newest position already reached.
    op.create_index("ix_checkpoints_sub_scope", "ingestion_checkpoints",
                    ["subreddit", "scope", "last_created_utc"])

    # ------------------------------------------------------------ raw layer
    op.create_table(
        "raw_reddit_responses",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("endpoint", sa.Text(), nullable=False),
        sa.Column("request_params", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("response_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("received_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["ingestion_jobs.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    # Only received_at: the retention sweeper is this table's sole reader.
    op.create_index("ix_raw_received_at", "raw_reddit_responses", ["received_at"])

    # -------------------------------------------------------- api_requests
    op.create_table(
        "api_requests",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("endpoint", sa.Text(), nullable=False),
        sa.Column("method", sa.String(length=8), server_default="GET", nullable=False),
        sa.Column("started_at", TS, nullable=False),
        sa.Column("completed_at", TS, nullable=True),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("latency_ms", sa.Integer(), nullable=True),
        sa.Column("retry_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("response_size", sa.Integer(), nullable=True),
        sa.Column("error_type", sa.String(length=64), nullable=True),
        sa.Column("rate_limited", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("cached", sa.Boolean(), server_default="false", nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["ingestion_jobs.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_api_requests_started", "api_requests", ["started_at"])
    op.create_index("ix_api_requests_job", "api_requests", ["job_id"])

    # ---------------------------------------------------- ingestion_errors
    op.create_table(
        "ingestion_errors",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("stage", sa.String(length=64), nullable=False),
        sa.Column("error_type", sa.String(length=128), nullable=False),
        sa.Column("message", sa.Text(), nullable=True),
        sa.Column("context", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("created_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["ingestion_jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_errors_job_created", "ingestion_errors", ["job_id", "created_at"])

    # ------------------------------------------------------ response_cache
    op.create_table(
        "response_cache",
        sa.Column("cache_key", sa.String(length=200), nullable=False),
        sa.Column("value", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("expires_at", TS, nullable=False),
        sa.Column("created_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("cache_key"),
    )
    op.create_index("ix_cache_expires", "response_cache", ["expires_at"])

    # --------------------------------------------------------- export_jobs
    op.create_table(
        "export_jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("entity", sa.String(length=16), server_default="posts", nullable=False),
        sa.Column("format", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=16), server_default="PENDING", nullable=False),
        sa.Column("filters", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("file_path", sa.Text(), nullable=True),
        sa.Column("row_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("byte_size", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_at", TS, server_default=sa.text("now()"), nullable=False),
        sa.Column("completed_at", TS, nullable=True),
        sa.ForeignKeyConstraint(["job_id"], ["ingestion_jobs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_export_jobs_status", "export_jobs", ["status", "created_at"])


def downgrade() -> None:
    op.drop_table("export_jobs")
    op.drop_table("response_cache")
    op.drop_table("ingestion_errors")
    op.drop_table("api_requests")
    op.drop_table("raw_reddit_responses")
    op.drop_table("ingestion_checkpoints")
    op.drop_table("search_matches")
    op.drop_table("authors")
    op.drop_table("subreddits")
    op.drop_table("comments")
    op.drop_table("posts")
    op.drop_table("ingestion_jobs")
    bind = op.get_bind()
    job_status_enum.drop(bind, checkfirst=True)
    job_type_enum.drop(bind, checkfirst=True)
