"""Single source of truth for configuration. Nothing else reads os.environ."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- App ---------------------------------------------------------------
    app_env: Literal["development", "staging", "production", "test"] = "development"
    log_level: str = "INFO"
    log_format: Literal["json", "console"] = "json"

    # --- Database ----------------------------------------------------------
    database_url: str = "postgresql+asyncpg://reddit:reddit@localhost:5432/reddit"
    db_pool_size: int = 5
    db_max_overflow: int = 5
    db_echo: bool = False

    # --- Reddit OAuth ------------------------------------------------------
    reddit_client_id: str = ""
    reddit_client_secret: str = ""
    reddit_redirect_uri: str = "http://localhost:8000/auth/reddit/callback"
    reddit_user_agent: str = "web:reddit-data-platform:v1.0.0 (by /u/unset)"
    reddit_grant_type: Literal["client_credentials", "authorization_code"] = "client_credentials"
    reddit_refresh_token: str = ""

    # --- Reddit client tuning ---------------------------------------------
    reddit_max_concurrency: int = Field(default=3, ge=1, le=16)
    reddit_request_timeout: float = Field(default=30.0, gt=0)
    reddit_max_retries: int = Field(default=5, ge=0, le=10)
    reddit_requests_per_minute: float = Field(default=60.0, gt=0)
    reddit_backoff_base: float = 1.0
    reddit_backoff_max: float = 60.0
    reddit_max_connections: int = 10
    reddit_max_keepalive: int = 5
    reddit_circuit_fail_threshold: int = 5
    reddit_circuit_reset_seconds: float = 60.0

    # --- Ingestion ---------------------------------------------------------
    batch_size: int = Field(default=100, ge=1, le=1000)
    page_size: int = Field(default=100, ge=1, le=100)  # Reddit hard-caps listings at 100
    max_pages_per_listing: int = Field(default=10, ge=1)
    comment_fetch_limit: int = Field(default=500, ge=0)
    worker_poll_seconds: float = 5.0
    job_stale_seconds: int = 900
    store_raw_responses: bool = False

    # --- Caching -----------------------------------------------------------
    cache_subreddit_ttl: int = 3600
    cache_search_ttl: int = 900
    post_resync_min_seconds: int = 3600

    # --- Retention ---------------------------------------------------------
    raw_data_retention_days: int | None = 30
    post_retention_days: int | None = None
    comment_retention_days: int | None = None
    api_request_retention_days: int | None = 30

    # --- Scheduler ---------------------------------------------------------
    scheduler_enabled: bool = True
    run_worker_in_api: bool = True
    cleanup_cron_hour: int = 3

    # --- API security ------------------------------------------------------
    api_keys: list[str] = Field(default_factory=list)
    cors_origins: list[str] = Field(default_factory=list)
    api_rate_limit_per_minute: int = 120
    max_page_size: int = Field(default=200, ge=1, le=1000)
    export_sync_max_rows: int = 50_000
    export_dir: str = "./exports"

    # ----------------------------------------------------------------------
    @field_validator("api_keys", "cors_origins", mode="before")
    @classmethod
    def _split_csv(cls, v: object) -> object:
        """Accept `a,b,c` from env as well as a JSON list."""
        if isinstance(v, str):
            s = v.strip()
            if not s:
                return []
            if s.startswith("["):
                return v
            return [item.strip() for item in s.split(",") if item.strip()]
        return v

    @field_validator("raw_data_retention_days", "post_retention_days",
                     "comment_retention_days", "api_request_retention_days", mode="before")
    @classmethod
    def _empty_to_none(cls, v: object) -> object:
        if isinstance(v, str) and not v.strip():
            return None
        return v

    @field_validator("database_url")
    @classmethod
    def _require_async_driver(cls, v: str) -> str:
        """Normalize to the asyncpg driver.

        Managed hosts (Render, Heroku, Supabase) hand out `postgres://` or
        `postgresql://`. Either one silently breaks AsyncEngine much later with a
        confusing error, so convert here rather than at first query.
        """
        for prefix in ("postgresql://", "postgres://"):
            if v.startswith(prefix):
                return "postgresql+asyncpg://" + v[len(prefix) :]
        return v

    # --- Derived -----------------------------------------------------------
    @property
    def auth_enabled(self) -> bool:
        return bool(self.api_keys)

    @property
    def is_production(self) -> bool:
        return self.app_env == "production"

    @property
    def sync_database_url(self) -> str:
        """Alembic runs synchronously."""
        return self.database_url.replace("+asyncpg", "").replace(
            "postgresql://", "postgresql+psycopg://", 1
        )

    def validate_runtime(self) -> list[str]:
        """Problems that should block a production start but not an import."""
        problems: list[str] = []
        if not self.reddit_client_id or not self.reddit_client_secret:
            problems.append("REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET are not set")
        if "/u/unset" in self.reddit_user_agent:
            problems.append("REDDIT_USER_AGENT still contains the placeholder username")
        if self.reddit_grant_type == "authorization_code" and not self.reddit_refresh_token:
            problems.append("REDDIT_GRANT_TYPE=authorization_code requires REDDIT_REFRESH_TOKEN")
        if self.is_production and not self.api_keys:
            problems.append("API_KEYS must be set in production (API auth is otherwise disabled)")
        return problems


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
