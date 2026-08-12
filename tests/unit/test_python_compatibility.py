"""Guards against version-dependent breakage.

Motivating bug: `IngestionContext.settings` used `field(default=<Settings instance>)`.
Python 3.10 accepted it (it only rejected list/dict/set defaults); 3.11+ rejects any
default whose type is unhashable, and pydantic v2 models are unhashable. The result
was an import-time crash on 3.11+ — including the 3.12 image the Dockerfile builds —
that a 3.10 dev machine could not reproduce.

These tests enforce the rule directly, so they fail on every version.
"""

from __future__ import annotations

import dataclasses
import importlib
import pkgutil
import sys
from pathlib import Path

import pytest

import app

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _all_app_modules() -> list[str]:
    names = []
    for info in pkgutil.walk_packages(app.__path__, prefix="app."):
        names.append(info.name)
    return sorted(names)


@pytest.fixture(scope="module")
def imported_modules() -> list:
    modules = []
    for name in _all_app_modules():
        modules.append(importlib.import_module(name))
    return modules


def test_every_module_imports(imported_modules):
    """A failure here is an import-time crash — the whole service is down."""
    assert len(imported_modules) > 20


def test_no_dataclass_field_uses_an_unhashable_default(imported_modules):
    """The exact rule Python 3.11+ enforces, checked on any version."""
    offenders = []
    for module in imported_modules:
        for attr_name in dir(module):
            obj = getattr(module, attr_name, None)
            if not dataclasses.is_dataclass(obj) or not isinstance(obj, type):
                continue
            # Only inspect classes this module defines, so we don't re-report imports.
            if getattr(obj, "__module__", None) != module.__name__:
                continue
            for field in dataclasses.fields(obj):
                default = field.default
                if default is dataclasses.MISSING:
                    continue
                if type(default).__hash__ is None:
                    offenders.append(
                        f"{module.__name__}.{obj.__name__}.{field.name} "
                        f"(default of unhashable type {type(default).__name__}) "
                        "— use default_factory"
                    )
    assert not offenders, "dataclass defaults rejected by Python 3.11+:\n  " + "\n  ".join(
        offenders
    )


def test_dataclass_instances_can_actually_be_constructed(imported_modules):
    """Defaults that are shared mutable state are a bug even when hashable."""
    from app.ingestion.pipeline import IngestionContext, JobStats

    first, second = JobStats(), JobStats()
    first.fetched = 99
    assert second.fetched == 0, "JobStats instances share mutable state"

    # The field that regressed: it must resolve without raising.
    settings_field = next(
        f for f in dataclasses.fields(IngestionContext) if f.name == "settings"
    )
    assert settings_field.default is dataclasses.MISSING
    assert settings_field.default_factory is not dataclasses.MISSING
    assert settings_field.default_factory() is not None


def test_runtime_python_is_supported():
    """requires-python says >=3.10; anything older fails in confusing ways."""
    assert sys.version_info >= (3, 10), f"unsupported Python {sys.version}"


def test_dockerfile_python_matches_the_declared_floor():
    """The image must not run a version the project does not claim to support."""
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")
    versions = {
        line.split("python:")[1].split("-")[0]
        for line in dockerfile.splitlines()
        if line.startswith("FROM python:")
    }
    assert versions, "Dockerfile does not pin a Python version"
    for version in versions:
        major, minor = (int(part) for part in version.split(".")[:2])
        assert (major, minor) >= (3, 10), f"Dockerfile uses unsupported Python {version}"
