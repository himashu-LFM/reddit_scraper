from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from app.core.config import settings
from app.database.models import Base

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# Credentials come from the environment, never from alembic.ini.
database_url = settings.sync_database_url
if not database_url.strip():
    # A missing GitHub secret expands to an empty string rather than being unset,
    # so this lands as "Could not parse SQLAlchemy URL from string ''" ten frames
    # deep in SQLAlchemy. Say what is actually wrong instead.
    raise SystemExit(
        "DATABASE_URL is empty.\n"
        "Alembic reads it from the environment (see app/core/config.py).\n"
        "  * locally: set it in .env or export it\n"
        "  * in CI/CD: the secret is probably missing - GitHub substitutes an\n"
        "    empty string for a secret that does not exist, so check that\n"
        "    DATABASE_URL is defined in the repository's secrets."
    )
config.set_main_option("sqlalchemy.url", database_url)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(
        url=database_url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
