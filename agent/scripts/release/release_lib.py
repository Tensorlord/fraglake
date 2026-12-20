"""Core library for the cs2 five-distribution release pipeline (Phase 9).

Single source of truth for:

- the per-distribution version scheme (MAJOR.MINOR hand-maintained and
  MEANINGFUL, PATCH auto-assigned from the commit count of the distribution's
  shipped source tree),
- the mechanical derivation of cs2-semantic-registry's MINOR from
  ``REGISTRY_VERSION`` (the schema epoch -- MINOR *is* the epoch, so a
  MetricDefinition/SemanticModel FIELD change that bumps REGISTRY_VERSION
  bumps MINOR, while a pure content change to ``data/registry/**`` leaves
  MINOR alone and costs only PATCH),
- the regeneration of every inter-distribution ``==`` pin (L2->L1, L3->L1/L2,
  L4->L1/L2/L3) from the computed versions -- the "lockfile" the CI gate
  checks with ``--check``,
- the generated ``_build_info.py`` stamp (version + commit sha) baked into
  every wheel, and L4's committed ``_registry_expectation.py`` tripwire.

Everything here is stdlib-only: the module also runs inside the
``Dockerfile.agent`` builder stage, where no third-party packages (and no
``.git``) are available -- versions and the sha arrive via the
``CS2_RELEASE_PATCHES`` / ``CS2_AGENT_BUILD_SHA`` environment variables there.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import tomllib
from dataclasses import dataclass
from pathlib import Path

# ---------------------------------------------------------------------------
# Package registry
# ---------------------------------------------------------------------------

#: Base-version strategies.
#: - ``constant``: MAJOR.MINOR is hand-maintained in
#:   ``<src>/<import_name>/_version.py`` as ``VERSION_BASE = "M.m"`` and is
#:   bumped deliberately when the distribution's public API changes.
#: - ``registry-epoch``: MAJOR.MINOR is DERIVED from the L2 schema epoch in
#:   ``cs2_semantic_registry.catalog.REGISTRY_VERSION`` (``YYYY.MM.vN`` ->
#:   ``0.N``). Never hand-maintained anywhere -- re-typing the epoch would
#:   drift; the derivation keeps MINOR literally equal to the schema epoch.
STRATEGY_CONSTANT = "constant"
STRATEGY_REGISTRY_EPOCH = "registry-epoch"

#: Env var carrying pre-computed per-distribution patch numbers as JSON
#: ``{"<dist>": <int>, ...}`` for environments without ``.git`` (the
#: ``Dockerfile.agent`` builder stage). Every dist in ``PACKAGES`` must be present.
PATCHES_ENV_VAR = "CS2_RELEASE_PATCHES"

#: Env var carrying the commit sha to stamp into ``_build_info.py`` when
#: ``.git`` is unavailable. Same variable the runtime already honours
#: (``logging_config.resolve_build_sha``), so one build stamp covers both.
BUILD_SHA_ENV_VAR = "CS2_AGENT_BUILD_SHA"

_UNKNOWN_SHA = "unknown"


@dataclass(frozen=True)
class PackageSpec:
    """One first-party distribution's release-relevant layout."""

    dist: str  # PEP 508 distribution name (cs2-metric-contracts, ...)
    import_name: str  # top-level import package (cs2_metric_contracts, ...)
    rel_pyproject: str  # pyproject.toml path relative to the agent/ root
    rel_src: str  # shipped source tree relative to the agent/ root (counted path)
    base_strategy: str  # STRATEGY_CONSTANT | STRATEGY_REGISTRY_EPOCH
    # First-party distributions this one exact-pins in its pyproject
    # (as dist names). The generator rewrites those pins.
    first_party_deps: tuple[str, ...]


#: The five distributions, lowest layer first. ``cs-platform-common`` (L0)
#: lives OUTSIDE ``agent/`` (repo-root ``common/``, shared with
#: silver, gold, ml and pipeline): its paths are ``..``-relative to
#: the agent root, which is also ``/common`` next to ``/build`` in the
#: ``Dockerfile.agent`` builder stage (named build context ``common``).
#: ``rel_src`` is deliberately the shipped source tree ONLY (``src/``), not the
#: whole package directory: the generator rewrites each package's own
#: ``pyproject.toml`` (version line and sibling pins), and counting that file
#: would make every regeneration invalidate itself in an infinite loop.
#: Metadata-only changes (dependency edits with no code change) therefore do
#: NOT move PATCH -- they require a deliberate VERSION_BASE bump, which the
#: api-surface gate cannot see but the publish no-clobber gate can.
PACKAGES: tuple[PackageSpec, ...] = (
    PackageSpec(
        dist="cs-platform-common",
        import_name="cs_platform_common",
        rel_pyproject="../common/pyproject.toml",
        rel_src="../common/src",
        base_strategy=STRATEGY_CONSTANT,
        first_party_deps=(),
    ),
    PackageSpec(
        dist="cs2-metric-contracts",
        import_name="cs2_metric_contracts",
        rel_pyproject="packages/cs2-metric-contracts/pyproject.toml",
        rel_src="packages/cs2-metric-contracts/src",
        base_strategy=STRATEGY_CONSTANT,
        first_party_deps=(),
    ),
    PackageSpec(
        dist="cs2-semantic-registry",
        import_name="cs2_semantic_registry",
        rel_pyproject="packages/cs2-semantic-registry/pyproject.toml",
        rel_src="packages/cs2-semantic-registry/src",
        base_strategy=STRATEGY_REGISTRY_EPOCH,
        first_party_deps=("cs2-metric-contracts",),
    ),
    PackageSpec(
        dist="cs2-metric-compiler",
        import_name="cs2_metric_compiler",
        rel_pyproject="packages/cs2-metric-compiler/pyproject.toml",
        rel_src="packages/cs2-metric-compiler/src",
        base_strategy=STRATEGY_CONSTANT,
        first_party_deps=("cs2-metric-contracts", "cs2-semantic-registry"),
    ),
    PackageSpec(
        dist="cs2-analytics-agent",
        import_name="cs2_analytics_agent",
        rel_pyproject="pyproject.toml",
        rel_src="src",
        base_strategy=STRATEGY_CONSTANT,
        first_party_deps=(
            "cs-platform-common",
            "cs2-metric-contracts",
            "cs2-semantic-registry",
            "cs2-metric-compiler",
        ),
    ),
)

PACKAGE_BY_DIST: dict[str, PackageSpec] = {spec.dist: spec for spec in PACKAGES}

#: L2 catalog module, relative to the agent/ root. REGISTRY_VERSION is parsed
#: out of the source text (never imported) so the generator also works in the
#: Docker builder stage where the package is not installed.
REGISTRY_CATALOG_REL = (
    "packages/cs2-semantic-registry/src/cs2_semantic_registry/catalog.py"
)

#: L2's shipped registry lock, relative to the agent/ root. L4's committed
#: ``_registry_expectation.py`` is generated from this file.
REGISTRY_LOCK_REL = (
    "packages/cs2-semantic-registry/src/cs2_semantic_registry/"
    "data/registry/registry.lock.json"
)

#: L4's committed, GENERATED registry expectation (R9-b tripwire), relative
#: to the agent/ root. Committed on purpose: it must express "the L2 this L4
#: was released against" at commit time so that a container assembled from a
#: mismatched wheel set trips the boot assertion. Gitignored-and-regenerated
#: would trivially match whatever L2 got installed and could never fire.
REGISTRY_EXPECTATION_REL = "src/cs2_analytics_agent/_registry_expectation.py"

_REGISTRY_VERSION_RE = re.compile(
    r'^REGISTRY_VERSION = "(?P<date>\d{4})\.(?P<month>\d{2})\.v(?P<epoch>\d+)"\s*$',
    re.MULTILINE,
)
_VERSION_BASE_RE = re.compile(r'^VERSION_BASE = "(?P<base>\d+\.\d+)"\s*$', re.MULTILINE)
_PYPROJECT_VERSION_RE = re.compile(r'^version = "[^"]*"\s*$', re.MULTILINE)
_BASE_VERSION_RE = re.compile(r"^\d+\.\d+$")


# ---------------------------------------------------------------------------
# Base-version computation (MAJOR.MINOR)
# ---------------------------------------------------------------------------


def parse_registry_epoch(catalog_source: str) -> int:
    """Extract the schema epoch N from catalog source holding ``REGISTRY_VERSION``.

    Fail-closed: exactly one well-formed ``REGISTRY_VERSION = "YYYY.MM.vN"``
    assignment must be present, mirroring the authoring contract in
    ``catalog.py``.
    """
    matches = _REGISTRY_VERSION_RE.findall(catalog_source)
    if len(matches) != 1:
        msg = (
            f"{REGISTRY_CATALOG_REL}: expected exactly one "
            'REGISTRY_VERSION = "YYYY.MM.vN" assignment, '
            f"found {len(matches)}"
        )
        raise ValueError(msg)
    return int(matches[0][2])


def registry_epoch_base(catalog_source: str) -> str:
    """Map the L2 schema epoch to its MAJOR.MINOR base (epoch N -> ``0.N``).

    MAJOR stays 0 while the schema is pre-stability; MINOR *is* the epoch, so
    a MetricDefinition/SemanticModel FIELD change (which must bump
    REGISTRY_VERSION -- enforced by the api-surface gate) moves MINOR, and a
    pure content change to ``data/registry/**`` never does.
    """
    return f"0.{parse_registry_epoch(catalog_source)}"


def parse_version_base(version_module_source: str) -> str:
    """Extract the hand-maintained ``VERSION_BASE = "M.m"`` from a ``_version.py``."""
    matches = _VERSION_BASE_RE.findall(version_module_source)
    if len(matches) != 1:
        msg = (
            'expected exactly one VERSION_BASE = "M.m" assignment, '
            f"found {len(matches)}"
        )
        raise ValueError(msg)
    return str(matches[0])


def compute_base_version(agent_root: Path, spec: PackageSpec) -> str:
    """Compute a distribution's MAJOR.MINOR from its declared strategy."""
    if spec.base_strategy == STRATEGY_REGISTRY_EPOCH:
        catalog_source = (agent_root / REGISTRY_CATALOG_REL).read_text(encoding="utf-8")
        return registry_epoch_base(catalog_source)
    if spec.base_strategy == STRATEGY_CONSTANT:
        version_py = agent_root / spec.rel_src / spec.import_name / "_version.py"
        return parse_version_base(version_py.read_text(encoding="utf-8"))
    msg = f"{spec.dist}: unknown base strategy {spec.base_strategy!r}"
    raise ValueError(msg)


def compute_base_versions(agent_root: Path) -> dict[str, str]:
    """MAJOR.MINOR for every distribution, keyed by dist name."""
    return {spec.dist: compute_base_version(agent_root, spec) for spec in PACKAGES}


# ---------------------------------------------------------------------------
# Patch computation (auto-assigned from commit counts)
# ---------------------------------------------------------------------------


def _git_toplevel(agent_root: Path) -> Path:
    """Resolve the git worktree root that contains ``agent_root``."""
    completed = subprocess.run(
        ["git", "-C", str(agent_root), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        check=True,
    )
    return Path(completed.stdout.strip())


def _repo_relative(agent_root: Path, rel: str) -> str:
    """``agent_root``-relative path -> git-toplevel-relative path (forward slashes)."""
    toplevel = _git_toplevel(agent_root)
    return (agent_root / rel).resolve().relative_to(toplevel.resolve()).as_posix()


def compute_patch_from_git(agent_root: Path, spec: PackageSpec) -> int:
    """PATCH = ``git rev-list --count HEAD -- <shipped src tree>``.

    Counted over the distribution's shipped source tree only (see PACKAGES
    docstring). Monotonic along an append-only (merge-commit) lineage: a
    commit that touches the tree can only add to the count.
    """
    repo_rel = _repo_relative(agent_root, spec.rel_src)
    toplevel = _git_toplevel(agent_root)
    try:
        completed = subprocess.run(
            ["git", "-C", str(toplevel), "rev-list", "--count", "HEAD", "--", repo_rel],
            capture_output=True,
            text=True,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        msg = (
            f"{spec.dist}: cannot compute PATCH from git ({exc}). In an "
            f"environment without .git (e.g. the Dockerfile.agent builder "
            f"stage), pass {PATCHES_ENV_VAR} with a count for every "
            "distribution -- never let PATCH silently default to 0."
        )
        raise RuntimeError(msg) from exc
    return int(completed.stdout.strip())


def compute_patches(
    agent_root: Path,
    *,
    patches_json: str | None = None,
) -> dict[str, int]:
    """PATCH for every distribution.

    Source order: explicit ``patches_json`` argument, then the
    ``CS2_RELEASE_PATCHES`` env var (the Docker builder-stage path), then git
    commit counts. Fail-closed when an explicit source is incomplete or git
    is unavailable: a silently-zero PATCH would publish a colliding version.
    """
    raw = patches_json if patches_json is not None else os.environ.get(PATCHES_ENV_VAR)
    if raw is not None and not raw.strip():
        raw = None  # empty string == unset (Docker ARG default), fall through to git
    if raw is not None:
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            msg = (
                f"{PATCHES_ENV_VAR}: expected a JSON object of dist -> int, "
                f"got {type(parsed).__name__}"
            )
            raise ValueError(msg)
        patches: dict[str, int] = {}
        for spec in PACKAGES:
            value = parsed.get(spec.dist)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                msg = (
                    f"{PATCHES_ENV_VAR}: missing or invalid patch count for "
                    f"{spec.dist!r} (need a non-negative int for every one of "
                    f"{sorted(PACKAGE_BY_DIST)})"
                )
                raise ValueError(msg)
            patches[spec.dist] = value
        return patches
    return {spec.dist: compute_patch_from_git(agent_root, spec) for spec in PACKAGES}


# ---------------------------------------------------------------------------
# Full versions + build sha
# ---------------------------------------------------------------------------


def compute_versions(
    agent_root: Path,
    *,
    patches_json: str | None = None,
) -> dict[str, str]:
    """Full ``MAJOR.MINOR.PATCH`` for every distribution, keyed by dist name."""
    bases = compute_base_versions(agent_root)
    patches = compute_patches(agent_root, patches_json=patches_json)
    return {spec.dist: f"{bases[spec.dist]}.{patches[spec.dist]}" for spec in PACKAGES}


def resolve_build_sha(agent_root: Path) -> str:
    """Commit sha to stamp into wheels: env override, else ``git rev-parse HEAD``.

    Fail-closed to the ``unknown`` sentinel only when NEITHER source exists
    (matching the runtime's ``resolve_build_sha`` contract); the release gate
    refuses to publish a wheel stamped ``unknown`` (see build scripts).
    """
    env_value = os.environ.get(BUILD_SHA_ENV_VAR)
    if env_value:
        return env_value.strip()
    try:
        completed = subprocess.run(
            ["git", "-C", str(agent_root), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return _UNKNOWN_SHA
    return completed.stdout.strip() or _UNKNOWN_SHA


# ---------------------------------------------------------------------------
# pyproject rendering (version lines + inter-distribution pins)
# ---------------------------------------------------------------------------


def render_pyproject(original: str, spec: PackageSpec, versions: dict[str, str]) -> str:
    """Return ``original`` pyproject text with the version line and first-party
    ``==`` pins rewritten to ``versions``.

    Text-level rewrite (so comments and formatting survive) with exact-match
    cardinality checks, then a full tomllib round-trip validation: the
    rendered file must parse, carry the computed version, and pin every
    first-party dep exactly. Fail-closed on any ambiguity.
    """
    rendered, count = _PYPROJECT_VERSION_RE.subn(f'version = "{versions[spec.dist]}"', original)
    if count != 1:
        msg = f"{spec.rel_pyproject}: expected exactly one project version line, found {count}"
        raise ValueError(msg)
    for dep in spec.first_party_deps:
        pin_re = re.compile(rf'"{re.escape(dep)}==[^"]+"')
        rendered, count = pin_re.subn(f'"{dep}=={versions[dep]}"', rendered)
        if count != 1:
            msg = (
                f"{spec.rel_pyproject}: expected exactly one pin on {dep!r}, found {count}"
            )
            raise ValueError(msg)
    parsed = tomllib.loads(rendered)
    project = parsed["project"]
    if project["version"] != versions[spec.dist]:
        msg = (
            f"{spec.rel_pyproject}: rendered version {project['version']!r} "
            f"!= computed {versions[spec.dist]!r}"
        )
        raise ValueError(msg)
    dependencies: list[str] = project.get("dependencies", [])
    for dep in spec.first_party_deps:
        expected_pin = f"{dep}=={versions[dep]}"
        if expected_pin not in dependencies:
            msg = f"{spec.rel_pyproject}: rendered dependencies missing {expected_pin!r}"
            raise ValueError(msg)
    return rendered


# ---------------------------------------------------------------------------
# Generated files
# ---------------------------------------------------------------------------

_BUILD_INFO_HEADER = (
    '"""GENERATED by `python -m scripts.release.generate_release --write`.\n\n'
    "Build stamp baked into the wheel: the exact distribution version and the\n"
    "commit the wheel was built from. Gitignored -- regenerated at every\n"
    "release build (CI publish job, Dockerfile.agent builder stage). Absent in\n"
    "a bare source checkout; runtime fallbacks treat that as 'not stamped'.\n"
    '"""\n'
)


def render_build_info(version: str, sha: str) -> str:
    """Content of a distribution's gitignored ``<import_name>/_build_info.py``."""
    return (
        f"{_BUILD_INFO_HEADER}\n"
        f'__version__ = "{version}"\n'
        f'__build_sha__ = "{sha}"\n'
    )


_EXPECTATION_HEADER = (
    '"""GENERATED by `python -m scripts.release.generate_release --write`.\n\n'
    "L4's committed expectation of the L2 registry it was released against.\n"
    "Derived from the cs2-semantic-registry wheel's shipped\n"
    "``data/registry/registry.lock.json``. Do NOT hand-edit: regenerate after\n"
    "any intentional catalog change (the same change that requires\n"
    "`cs2-agent registry pin --write`). ``registry_expectation.py`` compares\n"
    "these values against the INSTALLED L2 at boot, on every governed\n"
    "surface; a container assembled from a mismatched L2 wheel fails at boot,\n"
    "not at first query.\n"
    '"""\n'
)


def render_registry_expectation(lock_payload: dict[str, object]) -> str:
    """Content of L4's committed ``_registry_expectation.py`` from an L2 lock."""
    registry_version = lock_payload["registry_version"]
    checksum = lock_payload["checksum"]
    if not isinstance(registry_version, str) or not isinstance(checksum, str):
        msg = "registry.lock.json: 'registry_version' and 'checksum' must be strings"
        raise ValueError(msg)
    return (
        f"{_EXPECTATION_HEADER}\n"
        f'EXPECTED_REGISTRY_VERSION = "{registry_version}"\n'
        f'EXPECTED_REGISTRY_LOCK_CHECKSUM = "{checksum}"\n'
    )


def load_registry_lock_payload(agent_root: Path) -> dict[str, object]:
    """Read L2's shipped registry.lock.json (the expectation's source of truth)."""
    payload = json.loads((agent_root / REGISTRY_LOCK_REL).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        msg = f"{REGISTRY_LOCK_REL}: expected a JSON object, got {type(payload).__name__}"
        raise ValueError(msg)
    return payload


def read_committed_versions(agent_root: Path) -> dict[str, str]:
    """The distributions' versions as committed in their pyprojects.

    The committed pyproject IS the release state (CI's ``--check`` gate keeps
    it equal to the computed version at HEAD), which makes it the source of
    truth in environments without ``.git`` -- the Dockerfile.agent builder
    stage stamps wheels from this, never from a recomputation that would
    need the commit history.
    """
    versions: dict[str, str] = {}
    for spec in PACKAGES:
        parsed = tomllib.loads((agent_root / spec.rel_pyproject).read_text(encoding="utf-8"))
        version = parsed["project"]["version"]
        if not isinstance(version, str) or not version:
            msg = f"{spec.rel_pyproject}: project.version must be a non-empty string"
            raise ValueError(msg)
        versions[spec.dist] = version
    return versions


# ---------------------------------------------------------------------------
# Whole-tree generation (write + check)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GeneratedTree:
    """Everything the generator owns, rendered in memory."""

    versions: dict[str, str]
    build_sha: str
    pyprojects: dict[str, str]  # agent-root-relative pyproject path -> new content
    registry_expectation: str  # new content of REGISTRY_EXPECTATION_REL
    build_infos: dict[str, str]  # agent-root-relative _build_info.py path -> content


def render_generated_tree(
    agent_root: Path,
    *,
    patches_json: str | None = None,
    build_sha: str | None = None,
) -> GeneratedTree:
    """Render every generated artifact for the current tree, in memory."""
    versions = compute_versions(agent_root, patches_json=patches_json)
    sha = build_sha if build_sha is not None else resolve_build_sha(agent_root)
    pyprojects: dict[str, str] = {}
    for spec in PACKAGES:
        original = (agent_root / spec.rel_pyproject).read_text(encoding="utf-8")
        pyprojects[spec.rel_pyproject] = render_pyproject(original, spec, versions)
    build_infos = {
        f"{spec.rel_src}/{spec.import_name}/_build_info.py": render_build_info(
            versions[spec.dist], sha
        )
        for spec in PACKAGES
    }
    expectation = render_registry_expectation(load_registry_lock_payload(agent_root))
    return GeneratedTree(
        versions=versions,
        build_sha=sha,
        pyprojects=pyprojects,
        registry_expectation=expectation,
        build_infos=build_infos,
    )


def write_generated_tree(tree: GeneratedTree, agent_root: Path) -> list[str]:
    """Persist a rendered tree. Returns the agent-root-relative paths written."""
    written: list[str] = []
    for rel, content in tree.pyprojects.items():
        (agent_root / rel).write_text(content, encoding="utf-8", newline="\n")
        written.append(rel)
    (agent_root / REGISTRY_EXPECTATION_REL).write_text(
        tree.registry_expectation, encoding="utf-8", newline="\n"
    )
    written.append(REGISTRY_EXPECTATION_REL)
    for rel, content in tree.build_infos.items():
        (agent_root / rel).write_text(content, encoding="utf-8", newline="\n")
        written.append(rel)
    return written


def check_generated_tree(tree: GeneratedTree, agent_root: Path) -> list[str]:
    """Compare a rendered tree against the committed state.

    Returns a list of human-readable drift descriptions (empty = in sync).
    Only COMMITTED artifacts are compared (pyproject version/pin lines and
    L4's registry expectation); ``_build_info.py`` is gitignored and skipped
    by design -- it is stamped at build time, never committed.
    """
    drift: list[str] = []
    for rel, expected in tree.pyprojects.items():
        actual = (agent_root / rel).read_text(encoding="utf-8")
        if actual != expected:
            drift.append(
                f"{rel}: committed version/pins differ from generated "
                f"(expected versions {tree.versions})"
            )
    actual_expectation = (agent_root / REGISTRY_EXPECTATION_REL).read_text(encoding="utf-8")
    if actual_expectation != tree.registry_expectation:
        drift.append(
            f"{REGISTRY_EXPECTATION_REL}: L4's committed registry expectation "
            "differs from L2's current registry.lock.json -- regenerate after "
            "the intentional catalog change"
        )
    return drift
