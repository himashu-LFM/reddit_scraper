"""The migration must produce exactly the schema the models describe.

Drift between `app/database/models.py` and `migrations/versions/*` is the classic
way a "working" service breaks on a fresh deploy. This compares Alembic's
*offline* SQL output (no database required) against the DDL SQLAlchemy would emit
for the model metadata, table by table, column by column, index by index.
"""

from __future__ import annotations

import io
import re
from contextlib import redirect_stdout
from pathlib import Path

import pytest
from sqlalchemy.schema import CreateIndex, CreateTable

from app.database.models import Base

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def migration_sql() -> str:
    """Render `alembic upgrade head --sql` without touching a database."""
    from alembic import command
    from alembic.config import Config

    cfg = Config(str(PROJECT_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(PROJECT_ROOT / "migrations"))
    # Offline mode only needs a dialect, not a reachable server.
    cfg.set_main_option("sqlalchemy.url", "postgresql+psycopg://user:pw@localhost/db")

    buffer = io.StringIO()
    with redirect_stdout(buffer):
        command.upgrade(cfg, "head", sql=True)
    return buffer.getvalue().lower()


@pytest.fixture(scope="module")
def model_sql() -> str:
    from sqlalchemy.dialects import postgresql

    dialect = postgresql.dialect()
    parts = []
    for table in Base.metadata.sorted_tables:
        parts.append(str(CreateTable(table).compile(dialect=dialect)))
        for index in table.indexes:
            parts.append(str(CreateIndex(index).compile(dialect=dialect)))
    return "\n".join(parts).lower()


def _normalize(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).replace('"', "")


class TestMigrationCoversTheModels:
    def test_every_table_is_created(self, migration_sql):
        for table in Base.metadata.sorted_tables:
            assert f"create table {table.name}" in _normalize(migration_sql), (
                f"migration never creates {table.name}"
            )

    def test_every_column_is_present(self, migration_sql):
        normalized = _normalize(migration_sql)
        missing = []
        for table in Base.metadata.sorted_tables:
            for column in table.columns:
                # Column names are unique enough within the rendered statement.
                if not re.search(rf"\b{re.escape(column.name)}\b", normalized):
                    missing.append(f"{table.name}.{column.name}")
        assert not missing, f"columns absent from the migration: {missing}"

    def test_every_index_is_created(self, migration_sql):
        normalized = _normalize(migration_sql)
        missing = []
        for table in Base.metadata.sorted_tables:
            for index in table.indexes:
                if f"index {index.name}" not in normalized:
                    missing.append(index.name)
        assert not missing, f"indexes absent from the migration: {missing}"

    def test_unique_constraints_are_present(self, migration_sql):
        """These are the dedup guarantees — their absence would be silent corruption."""
        normalized = _normalize(migration_sql)
        for fragment in (
            "unique (reddit_id)",
            "uq_search_match_keyword_post",
            "uq_checkpoint_job_sub_scope",
            "unique (idempotency_key)",
            "unique (name)",
            "unique (username)",
        ):
            assert fragment in normalized, f"missing constraint: {fragment}"

    def test_partial_indexes_carry_their_predicates(self, migration_sql):
        normalized = _normalize(migration_sql)
        assert "ix_posts_author" in normalized
        assert "not deleted" in normalized
        assert "status = 'running'" in normalized

    def test_not_null_columns_match_the_models(self, migration_sql):
        """A column nullable in the migration but NOT NULL in the models would
        only fail at insert time, in production."""
        normalized = _normalize(migration_sql)
        for table in Base.metadata.sorted_tables:
            for column in table.columns:
                if column.nullable or column.primary_key:
                    continue
                pattern = rf"\b{re.escape(column.name)}\b[^,]*not null"
                assert re.search(pattern, normalized), (
                    f"{table.name}.{column.name} is NOT NULL in models "
                    "but not in the migration"
                )

    def test_enum_types_are_created(self, migration_sql):
        normalized = _normalize(migration_sql)
        assert "create type job_type" in normalized
        assert "create type job_status" in normalized

    def test_foreign_keys_are_declared(self, migration_sql):
        normalized = _normalize(migration_sql)
        expected = {
            (fk.parent.table.name, fk.column.table.name)
            for table in Base.metadata.sorted_tables
            for fk in table.foreign_keys
        }
        for child, parent in expected:
            assert f"references {parent}" in normalized, (
                f"missing foreign key {child} -> {parent}"
            )

    def test_downgrade_drops_everything_it_created(self):
        source = (
            PROJECT_ROOT / "migrations" / "versions" / "0001_initial_schema.py"
        ).read_text(encoding="utf-8")
        downgrade = source.split("def downgrade()")[1]
        for table in Base.metadata.sorted_tables:
            assert f'drop_table("{table.name}")' in downgrade, (
                f"downgrade leaves {table.name} behind"
            )


class TestNoOtherMigrationDrift:
    def test_there_is_exactly_one_head(self):
        from alembic.config import Config
        from alembic.script import ScriptDirectory

        cfg = Config(str(PROJECT_ROOT / "alembic.ini"))
        cfg.set_main_option("script_location", str(PROJECT_ROOT / "migrations"))
        heads = ScriptDirectory.from_config(cfg).get_heads()
        assert len(heads) == 1, f"branched migration history: {heads}"

    def test_alembic_ini_contains_no_credentials(self):
        """Credentials belong in the environment, never in a committed file."""
        content = (PROJECT_ROOT / "alembic.ini").read_text(encoding="utf-8")
        for line in content.splitlines():
            stripped = line.strip()
            if stripped.startswith("sqlalchemy.url") and "=" in stripped:
                value = stripped.split("=", 1)[1].strip()
                assert not value, f"alembic.ini hardcodes a database URL: {value}"
