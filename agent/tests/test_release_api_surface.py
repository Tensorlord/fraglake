"""Tests for the changed-but-unbumped api-surface gate.

The fingerprint is pure AST over ``{path: source}`` trees, so these tests
are hermetic: synthetic packages prove what is and is not a surface change,
and one real-repo test proves the gate is green at HEAD (the change this
branch makes IS acknowledged by a VERSION_BASE bump).
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from scripts.release import api_surface_gate, release_lib

AGENT_ROOT = Path(__file__).resolve().parents[1]

BASE_TREE = {
    "pkg/models.py": (
        "from pydantic import BaseModel\n"
        "\n"
        "\n"
        "class Query(BaseModel):\n"
        "    metric_id: str\n"
        "    limit: int = 100\n"
        "\n"
        "\n"
        "def compile(query: Query, *, strict: bool = False) -> str:\n"
        "    return 'sql'\n"
    ),
    "pkg/_private.py": "SECRET = 'not-surface'\n",
}


def _fp(files: dict[str, str], *, models_only: bool = False) -> str:
    return api_surface_gate.fingerprint_tree(files, models_only=models_only)


def test_body_only_change_leaves_fingerprint_untouched() -> None:
    changed = {
        **BASE_TREE,
        "pkg/models.py": BASE_TREE["pkg/models.py"].replace("return 'sql'", "return 'other-sql'"),
    }
    assert changed["pkg/models.py"] != BASE_TREE["pkg/models.py"]
    assert _fp(changed) == _fp(BASE_TREE)


def test_docstring_and_comment_changes_leave_fingerprint_untouched() -> None:
    changed = {
        **BASE_TREE,
        "pkg/models.py": '"""New module docstring."""\n# a comment\n' + BASE_TREE["pkg/models.py"],
    }
    assert _fp(changed) == _fp(BASE_TREE)


def test_new_function_parameter_is_a_surface_change() -> None:
    changed = {
        **BASE_TREE,
        "pkg/models.py": BASE_TREE["pkg/models.py"].replace(
            "strict: bool = False", "strict: bool = False, dialect: str = 'trino'"
        ),
    }
    assert _fp(changed) != _fp(BASE_TREE)


def test_new_pydantic_field_is_a_surface_change_in_both_modes() -> None:
    changed = {
        **BASE_TREE,
        "pkg/models.py": BASE_TREE["pkg/models.py"].replace(
            "    limit: int = 100\n", "    limit: int = 100\n    window: str | None = None\n"
        ),
    }
    assert _fp(changed) != _fp(BASE_TREE)
    assert _fp(changed, models_only=True) != _fp(BASE_TREE, models_only=True)


def test_field_description_text_is_not_a_schema_change() -> None:
    """A Field(...) help-text tweak must NOT force a schema-epoch bump."""
    source = (
        "from pydantic import BaseModel, Field\n"
        "\n"
        "\n"
        "class M(BaseModel):\n"
        "    x: int = Field(default=0, description='old')\n"
    )
    base = {"pkg/m.py": source}
    changed = {"pkg/m.py": source.replace("'old'", "'new'")}
    assert _fp(changed, models_only=True) == _fp(base, models_only=True)


def test_field_becoming_required_is_a_schema_change() -> None:
    base = {"pkg/m.py": "from pydantic import BaseModel\n\n\nclass M(BaseModel):\n    x: int = 0\n"}
    changed = {"pkg/m.py": base["pkg/m.py"].replace("    x: int = 0\n", "    x: int\n")}
    assert _fp(changed, models_only=True) != _fp(base, models_only=True)


def test_private_modules_and_names_are_excluded() -> None:
    changed = {
        **BASE_TREE,
        "pkg/_private.py": "SECRET = 'changed'\nOTHER = 1\n",
        "pkg/_version.py": 'VERSION_BASE = "9.9"\n',
    }
    assert _fp(changed) == _fp(BASE_TREE)


def test_models_only_mode_ignores_function_changes() -> None:
    """L2 mode: code-API changes are PATCH-level; only the schema is gated."""
    changed = {
        **BASE_TREE,
        "pkg/models.py": BASE_TREE["pkg/models.py"].replace(
            "strict: bool = False", "strict: bool = False, dialect: str = 'trino'"
        ),
    }
    assert _fp(changed, models_only=True) == _fp(BASE_TREE, models_only=True)


def test_new_public_module_is_a_surface_change() -> None:
    changed = {**BASE_TREE, "pkg/newbie.py": "def helper() -> int:\n    return 1\n"}
    assert _fp(changed) != _fp(BASE_TREE)
    diff = api_surface_gate.diff_entries(BASE_TREE, changed)
    assert any("newbie.py" in line and "helper" in line for line in diff)


def test_module_constant_value_change_is_not_a_surface_change() -> None:
    base = {"pkg/c.py": "THRESHOLD = 10\n"}
    changed = {"pkg/c.py": "THRESHOLD = 20\n"}
    assert _fp(changed) == _fp(base)
    annotated = {"pkg/c.py": "THRESHOLD: int = 10\n"}
    assert _fp(annotated) != _fp(base)  # gaining a public annotation IS surface


def test_diff_entries_reports_added_and_removed() -> None:
    changed = {
        **BASE_TREE,
        "pkg/models.py": BASE_TREE["pkg/models.py"].replace(
            "def compile(", "def compile_v2("
        ),
    }
    diff = api_surface_gate.diff_entries(BASE_TREE, changed)
    assert any(line.startswith("  - ") and "compile(" in line for line in diff)
    assert any(line.startswith("  + ") and "compile_v2(" in line for line in diff)


def test_gate_is_green_at_head() -> None:
    """The committed tree acknowledges every surface change it makes (AC4 green leg).

    This branch changes L4's public surface (the new registry_expectation
    module) AND bumps its VERSION_BASE, so the gate must pass; the CI
    negative control is: revert the bump and the gate fails.
    """
    failures = api_surface_gate.run_gate(AGENT_ROOT, "HEAD")
    assert failures == [], "\n".join(failures)


def test_distribution_absent_at_base_ref_is_skipped_not_a_crash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The PR that introduces a distribution (cs-platform-common) has no
    sources and no _version.py for it at the base ref: the gate treats it as new
    instead of failing with CalledProcessError (exit 128).
    """
    real_sources_at = api_surface_gate._Git.sources_at

    def sources_without_common(
        self: api_surface_gate._Git, ref: str, repo_rel: str
    ) -> dict[str, str]:
        if repo_rel.startswith("common/"):
            return {}
        return real_sources_at(self, ref, repo_rel)

    real_base_version_at = api_surface_gate._base_version_at

    def base_version_without_common(
        git: api_surface_gate._Git, agent_root: Path, ref: str, spec: release_lib.PackageSpec
    ) -> str:
        if spec.dist == "cs-platform-common":
            raise subprocess.CalledProcessError(128, ["git", "show"])
        return real_base_version_at(git, agent_root, ref, spec)

    monkeypatch.setattr(api_surface_gate._Git, "sources_at", sources_without_common)
    monkeypatch.setattr(api_surface_gate, "_base_version_at", base_version_without_common)

    assert api_surface_gate.run_gate(AGENT_ROOT, "HEAD") == []
