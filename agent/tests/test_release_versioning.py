"""Tests for the Phase 9 release versioning machinery.

Covers: the REGISTRY_VERSION -> MINOR derivation (L2's MINOR *is* the schema
epoch), hand-maintained VERSION_BASE parsing, PATCH injection (env JSON and
git counts), pyproject version/pin rendering, build-info stamping, and the
committed-state parity check that mirrors the CI lockfile gate.
"""

from __future__ import annotations

import ast
import importlib
import importlib.metadata
import json
import re
import subprocess
import tomllib
from pathlib import Path

import pytest
from scripts.release import release_lib

AGENT_ROOT = Path(__file__).resolve().parents[1]

SYNTHETIC_VERSIONS = {
    "cs-platform-common": "0.1.5",
    "cs2-metric-contracts": "0.1.10",
    "cs2-semantic-registry": "0.3.20",
    "cs2-metric-compiler": "0.1.30",
    "cs2-analytics-agent": "0.2.40",
}


def _version_tuple(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


# ---------------------------------------------------------------------------
# Base-version derivation
# ---------------------------------------------------------------------------


def test_parse_registry_epoch_synthetic() -> None:
    assert release_lib.parse_registry_epoch('REGISTRY_VERSION = "2026.07.v3"\n') == 3
    assert release_lib.parse_registry_epoch('REGISTRY_VERSION = "2027.01.v12"\n') == 12


def test_parse_registry_epoch_fail_closed_on_missing_or_duplicate() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        release_lib.parse_registry_epoch("REGISTRY_VERSION = 'unquoted'\n")
    with pytest.raises(ValueError, match="exactly one"):
        release_lib.parse_registry_epoch(
            'REGISTRY_VERSION = "2026.07.v3"\nREGISTRY_VERSION = "2026.07.v3"\n'
        )


def test_l2_minor_is_the_schema_epoch() -> None:
    """AC2 setup: L2's MINOR is DERIVED from REGISTRY_VERSION, never re-typed."""
    catalog_source = (AGENT_ROOT / release_lib.REGISTRY_CATALOG_REL).read_text(encoding="utf-8")
    epoch = release_lib.parse_registry_epoch(catalog_source)
    spec = release_lib.PACKAGE_BY_DIST["cs2-semantic-registry"]
    base = release_lib.compute_base_version(AGENT_ROOT, spec)
    assert base == f"0.{epoch}"
    # And the derivation is mechanical: a different epoch yields a different MINOR.
    bumped = catalog_source.replace(
        f'.v{epoch}"', f'.v{epoch + 1}"', 1
    )
    assert release_lib.registry_epoch_base(bumped) == f"0.{epoch + 1}"


def test_parse_version_base_synthetic() -> None:
    assert release_lib.parse_version_base('VERSION_BASE = "1.4"\n') == "1.4"
    with pytest.raises(ValueError, match="exactly one"):
        release_lib.parse_version_base("# no base here\n")


def test_constant_strategy_packages_carry_version_base_files() -> None:
    for spec in release_lib.PACKAGES:
        if spec.base_strategy == release_lib.STRATEGY_REGISTRY_EPOCH:
            continue
        version_py = AGENT_ROOT / spec.rel_src / spec.import_name / "_version.py"
        assert version_py.is_file(), f"{spec.dist}: missing {version_py}"
        base = release_lib.parse_version_base(version_py.read_text(encoding="utf-8"))
        assert re.fullmatch(r"\d+\.\d+", base), f"{spec.dist}: malformed base {base!r}"


# ---------------------------------------------------------------------------
# Patch injection + full versions
# ---------------------------------------------------------------------------


def test_compute_versions_with_injected_patches() -> None:
    patches = {spec.dist: i + 1 for i, spec in enumerate(release_lib.PACKAGES)}
    versions = release_lib.compute_versions(AGENT_ROOT, patches_json=json.dumps(patches))
    bases = release_lib.compute_base_versions(AGENT_ROOT)
    for dist, version in versions.items():
        assert version == f"{bases[dist]}.{patches[dist]}"


def test_patch_monotonic_across_consecutive_counts() -> None:
    """AC1: a larger commit count yields a strictly larger version."""
    first = release_lib.compute_versions(
        AGENT_ROOT, patches_json=json.dumps({s.dist: 5 for s in release_lib.PACKAGES})
    )
    second = release_lib.compute_versions(
        AGENT_ROOT, patches_json=json.dumps({s.dist: 6 for s in release_lib.PACKAGES})
    )
    for dist in first:
        assert _version_tuple(second[dist]) > _version_tuple(first[dist])


def test_compute_patches_env_json(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = {spec.dist: i + 2 for i, spec in enumerate(release_lib.PACKAGES)}
    monkeypatch.setenv(release_lib.PATCHES_ENV_VAR, json.dumps(payload))
    assert release_lib.compute_patches(AGENT_ROOT) == payload


def test_compute_patches_env_fail_closed_on_incomplete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(release_lib.PATCHES_ENV_VAR, json.dumps({"cs2-metric-contracts": 1}))
    with pytest.raises(ValueError, match="missing or invalid"):
        release_lib.compute_patches(AGENT_ROOT)
    monkeypatch.setenv(
        release_lib.PATCHES_ENV_VAR,
        json.dumps({spec.dist: "seven" for spec in release_lib.PACKAGES}),
    )
    with pytest.raises(ValueError, match="missing or invalid"):
        release_lib.compute_patches(AGENT_ROOT)


def test_compute_patches_empty_env_falls_through_to_git(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(release_lib.PATCHES_ENV_VAR, "")
    called: list[str] = []
    original = release_lib.compute_patch_from_git

    def _spy(agent_root: Path, spec: release_lib.PackageSpec) -> int:
        called.append(spec.dist)
        return original(agent_root, spec)

    monkeypatch.setattr(release_lib, "compute_patch_from_git", _spy)
    patches = release_lib.compute_patches(AGENT_ROOT)
    assert sorted(called) == sorted(release_lib.PACKAGE_BY_DIST)
    assert all(isinstance(v, int) and v > 0 for v in patches.values())


def test_resolve_build_sha_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(release_lib.BUILD_SHA_ENV_VAR, "env-sha-abc")
    assert release_lib.resolve_build_sha(AGENT_ROOT) == "env-sha-abc"


def test_resolve_build_sha_from_git_is_a_real_commit() -> None:
    sha = release_lib.resolve_build_sha(AGENT_ROOT)
    assert re.fullmatch(r"[0-9a-f]{40}", sha), f"expected a full commit sha, got {sha!r}"


# ---------------------------------------------------------------------------
# pyproject rendering
# ---------------------------------------------------------------------------


def test_render_pyproject_rewrites_version_and_pins_for_every_package() -> None:
    for spec in release_lib.PACKAGES:
        original = (AGENT_ROOT / spec.rel_pyproject).read_text(encoding="utf-8")
        rendered = release_lib.render_pyproject(original, spec, SYNTHETIC_VERSIONS)
        parsed = tomllib.loads(rendered)
        assert parsed["project"]["version"] == SYNTHETIC_VERSIONS[spec.dist]
        dependencies: list[str] = parsed["project"]["dependencies"]
        for dep in spec.first_party_deps:
            assert f"{dep}=={SYNTHETIC_VERSIONS[dep]}" in dependencies
        # Idempotent: rendering the rendered text again changes nothing.
        assert release_lib.render_pyproject(rendered, spec, SYNTHETIC_VERSIONS) == rendered


def test_render_pyproject_fail_closed_when_pin_missing() -> None:
    spec = release_lib.PACKAGE_BY_DIST["cs2-analytics-agent"]
    original = (AGENT_ROOT / spec.rel_pyproject).read_text(encoding="utf-8")
    tampered = re.sub(r'\s*"cs2-metric-compiler==[^"]+",\n', "\n", original, count=1)
    assert tampered != original, "test setup: expected a cs2-metric-compiler pin line"
    with pytest.raises(ValueError, match="cs2-metric-compiler"):
        release_lib.render_pyproject(tampered, spec, SYNTHETIC_VERSIONS)


def test_render_build_info_is_parseable_and_carries_stamp() -> None:
    content = release_lib.render_build_info("0.3.17", "cafe" * 10)
    tree = ast.parse(content)
    assignments = {
        node.targets[0].id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and isinstance(node.value, ast.Constant)
    }
    assert assignments["__version__"] == "0.3.17"
    assert assignments["__build_sha__"] == "cafe" * 10


# ---------------------------------------------------------------------------
# Line-ending pin
# ---------------------------------------------------------------------------


def test_generator_owned_committed_files_are_pinned_eol_lf() -> None:
    """Every COMMITTED file the generator rewrites must be eol=lf.

    The generator writes LF deterministically. Without a ``text eol=lf``
    gitattributes pin, a Windows checkout with ``core.autocrlf=true``
    materializes these files as CRLF, and every ``--write`` run leaves them
    flagged as modified in ``git status`` (git's smudge/clean round-trip
    mismatch) even though the normalized content is unchanged -- a phantom
    diff. Ask git's own attribute engine, so the test tracks the effective
    rule wherever it lives. ``_build_info.py`` is gitignored (stamped per
    build, never committed) and needs no rule.
    """
    committed_paths = [spec.rel_pyproject for spec in release_lib.PACKAGES]
    committed_paths.append(release_lib.REGISTRY_EXPECTATION_REL)
    completed = subprocess.run(
        ["git", "-C", str(AGENT_ROOT), "check-attr", "eol", "--", *committed_paths],
        capture_output=True,
        text=True,
        check=True,
    )
    eol_by_path: dict[str, str] = {}
    for line in completed.stdout.splitlines():
        path, sep, value = line.rpartition(": eol: ")
        assert sep, f"unexpected git check-attr output line: {line!r}"
        eol_by_path[path] = value
    missing = [p for p in committed_paths if eol_by_path.get(p) != "lf"]
    assert not missing, (
        "generator-owned committed files without an effective eol=lf pin "
        "(Windows autocrlf=true phantom-modified tree) -- add a "
        "`text eol=lf` rule in .gitattributes for: " + ", ".join(missing)
    )


# ---------------------------------------------------------------------------
# Committed-state parity (the CI lockfile gate, in pytest form)
# ---------------------------------------------------------------------------


def test_committed_release_state_is_current() -> None:
    """AC6: committed versions/pins/expectation == generator output at HEAD."""
    tree = release_lib.render_generated_tree(AGENT_ROOT)
    assert release_lib.check_generated_tree(tree, AGENT_ROOT) == []


def test_check_generated_tree_detects_pin_drift(tmp_path: Path) -> None:
    """AC6 negative leg: a hand-edited pin (not regenerated) is flagged."""
    tree = release_lib.render_generated_tree(AGENT_ROOT)
    for rel, content in tree.pyprojects.items():
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    expectation_target = tmp_path / release_lib.REGISTRY_EXPECTATION_REL
    expectation_target.parent.mkdir(parents=True, exist_ok=True)
    expectation_target.write_text(tree.registry_expectation, encoding="utf-8")
    assert release_lib.check_generated_tree(tree, tmp_path) == []

    agent_pyproject = tmp_path / "pyproject.toml"
    drifted = agent_pyproject.read_text(encoding="utf-8").replace(
        f'cs2-semantic-registry=={tree.versions["cs2-semantic-registry"]}',
        'cs2-semantic-registry==0.0.1',
        1,
    )
    assert drifted != agent_pyproject.read_text(encoding="utf-8")
    agent_pyproject.write_text(drifted, encoding="utf-8")
    drift = release_lib.check_generated_tree(tree, tmp_path)
    assert any("pyproject.toml" in line for line in drift)


def test_installed_distributions_match_computed_versions() -> None:
    """The editable-installed distributions (CI/dev) carry the computed versions."""
    computed = release_lib.compute_versions(AGENT_ROOT)
    for spec in release_lib.PACKAGES:
        installed = importlib.metadata.version(spec.dist)
        assert installed == computed[spec.dist], (
            f"{spec.dist}: installed {installed} != computed {computed[spec.dist]} "
            "-- re-run `python -m scripts.release.generate_release --write` and reinstall"
        )
        module = importlib.import_module(spec.import_name)
        assert module.__version__ == installed


def test_l2_installed_minor_equals_schema_epoch() -> None:
    """AC2 invariant at the installed-distribution level."""
    catalog_source = (AGENT_ROOT / release_lib.REGISTRY_CATALOG_REL).read_text(encoding="utf-8")
    epoch = release_lib.parse_registry_epoch(catalog_source)
    installed = importlib.metadata.version("cs2-semantic-registry")
    assert int(installed.split(".")[1]) == epoch
