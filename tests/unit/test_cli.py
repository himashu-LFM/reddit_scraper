"""CLI smoke tests.

These exist because two real defects shipped past the rest of the suite: a
typer/click version clash that broke every `--help`, and Rich parsing the
redaction placeholder `[set]` as markup so secrets rendered as empty cells.
Both are invisible to unit tests of the underlying functions.
"""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from app.cli import app

runner = CliRunner()


class TestHelpRenders:
    """A version clash between typer and click breaks help output only at runtime."""

    @pytest.mark.parametrize(
        "argv",
        [
            ["--help"],
            ["job", "--help"],
            ["job", "create", "--help"],
            ["job", "status", "--help"],
            ["job", "list", "--help"],
            ["job", "cancel", "--help"],
            ["sync", "--help"],
            ["export", "--help"],
            ["cleanup", "--help"],
            ["config", "--help"],
            ["worker", "--help"],
            ["worker", "run", "--help"],
            ["worker", "run-once", "--help"],
            ["db", "--help"],
            ["db", "upgrade", "--help"],
            ["db", "check", "--help"],
        ],
    )
    def test_help_exits_cleanly(self, argv):
        result = runner.invoke(app, argv)
        assert result.exit_code == 0, result.output
        assert result.exception is None

    def test_top_level_help_lists_every_command_group(self):
        output = runner.invoke(app, ["--help"]).output
        for command in ("sync", "export", "cleanup", "config", "job", "worker", "db"):
            assert command in output

    def test_documented_options_are_present(self):
        output = runner.invoke(app, ["job", "create", "--help"]).output
        for option in ("--subreddit", "--keyword", "--include-comments", "--schedule",
                       "--start-date", "--max-items", "--run"):
            assert option in output


class TestConfigCommand:
    def test_runs_and_masks_secrets(self, monkeypatch):
        monkeypatch.setenv("REDDIT_CLIENT_ID", "visible-id")
        monkeypatch.setenv("REDDIT_CLIENT_SECRET", "TOP-SECRET-VALUE")

        result = runner.invoke(app, ["config"])
        assert result.exit_code == 0
        assert "TOP-SECRET-VALUE" not in result.output

    def test_masked_values_actually_render(self, monkeypatch):
        """Rich treats [square brackets] as style markup and swallows them."""
        monkeypatch.setenv("REDDIT_CLIENT_SECRET", "something")
        output = runner.invoke(app, ["config"]).output
        assert "configured" in output or "not set" in output
        assert "[set]" not in output

    def test_reports_configuration_problems(self, monkeypatch):
        """`config` is the operator's pre-flight check — it must name what's wrong.

        Settings are cached at import, so patch the live object rather than the
        environment.
        """
        from app.core.config import settings as live_settings

        monkeypatch.setattr(
            live_settings, "reddit_user_agent",
            "web:reddit-data-platform:v1.0.0 (by /u/unset)",
        )
        output = runner.invoke(app, ["config"]).output
        assert "USER_AGENT" in output

    def test_reports_a_clean_configuration(self, monkeypatch):
        from app.core.config import settings as live_settings

        monkeypatch.setattr(live_settings, "reddit_user_agent", "web:app:v1 (by /u/real)")
        monkeypatch.setattr(live_settings, "reddit_client_id", "id")
        monkeypatch.setattr(live_settings, "reddit_client_secret", "secret")
        assert "looks complete" in runner.invoke(app, ["config"]).output


class TestArgumentValidation:
    """Bad input must fail fast, before any database or network work."""

    def test_export_rejects_an_unknown_format(self):
        result = runner.invoke(app, ["export", "--format", "xml"])
        assert result.exit_code != 0
        assert "csv" in result.output.lower()

    def test_export_rejects_an_unknown_entity(self):
        result = runner.invoke(app, ["export", "--entity", "banana"])
        assert result.exit_code != 0

    def test_job_create_rejects_a_malformed_date(self):
        result = runner.invoke(
            app, ["job", "create", "--subreddit", "technology", "--start-date", "yesterday"]
        )
        assert result.exit_code != 0

    def test_unknown_command_is_an_error(self):
        assert runner.invoke(app, ["nonexistent-command"]).exit_code != 0
