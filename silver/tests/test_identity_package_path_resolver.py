"""T0.4 - shared-identity package path resolver guard (Phase-0 net for plan 2.5).

Guards ``silver.pipeline.identity_resolution.ensure_shared_identity_package_path``
after 2.5 REMOVED the hardcoded ``C:\\path\\to\\workspace`` fallback that used
to live at identity_resolution.py:86. This pins the resolver's remaining
contracts:

* it resolves via the ``CS_IDENTITY_PACKAGE_PATH`` env var (default env name) when
  that path holds a ``cs_data_pipeline`` package;
* it honours a caller-supplied *custom* env-var name (the config carries
  ``identity_resolution.shared_package_path_env``);
* it resolves via the ``__file__`` parent-walk when the env var is unset;
* it no longer resolves via any hardcoded ``C:\\path\\to\\cs-platform\\pipeline``
  fallback - even when the filesystem is rigged so that path (and only that
  path) "exists", resolution now returns ``None`` cleanly. Previously this
  same test positively resolved via the hardcoded literal; flipping its
  assertion to ``None`` is the designed before/after signal;
* parent-walk resolution is unaffected by the removal - there is no longer an
  ordering to pin against a deleted candidate;
* it returns ``None`` gracefully (and leaves ``sys.path`` untouched) when
  nothing exists.

Re-grep note (2026-07-08): the real symbol still lives at
``identity_resolution.py:73`` with signature
``ensure_shared_identity_package_path(shared_package_path_env: str = "CS_IDENTITY_PACKAGE_PATH") -> Optional[str]``.
The parameter is the *name* of an env var, not a path; resolution requires the
candidate directory to both exist and contain a ``cs_data_pipeline`` subdir.

Pure unit test - no services, no network. Filesystem effects are confined to
pytest's ``tmp_path`` and monkeypatched ``Path.exists``. Deterministic.
"""

import sys
from pathlib import Path

import pytest

from silver.pipeline import identity_resolution as ir
from silver.pipeline.identity_resolution import ensure_shared_identity_package_path

DEFAULT_ENV = "CS_IDENTITY_PACKAGE_PATH"
HARDCODED_FALLBACK = Path(r"C:\path\to\cs-platform\pipeline")


@pytest.fixture()
def restore_sys_path():
    """Snapshot and restore sys.path so a resolved insert does not leak."""
    snapshot = list(sys.path)
    try:
        yield
    finally:
        sys.path[:] = snapshot


def _make_pkg_root(tmp_path: Path) -> Path:
    """Create a directory that looks like a shared-resolver package root."""
    root = tmp_path / "shared_pkg_root"
    (root / "cs_data_pipeline").mkdir(parents=True)
    return root


def test_resolves_via_default_env_var(tmp_path, monkeypatch, restore_sys_path):
    """CS_IDENTITY_PACKAGE_PATH pointing at a valid package root resolves + is on sys.path."""
    root = _make_pkg_root(tmp_path)
    monkeypatch.setenv(DEFAULT_ENV, str(root))

    result = ensure_shared_identity_package_path()

    assert result == str(root.resolve())
    # The env candidate is first in the candidate list, so it wins and is
    # inserted at the front of sys.path.
    assert sys.path[0] == result


def test_resolves_via_custom_env_name(tmp_path, monkeypatch, restore_sys_path):
    """A caller-supplied env-var name (config.shared_package_path_env) is honoured."""
    custom_env = "CS_TEST_IDENTITY_PKG_PATH"
    root = _make_pkg_root(tmp_path)
    # Ensure the default name is unset so only the custom name can resolve.
    monkeypatch.delenv(DEFAULT_ENV, raising=False)
    monkeypatch.setenv(custom_env, str(root))

    result = ensure_shared_identity_package_path(custom_env)

    assert result == str(root.resolve())
    assert sys.path[0] == result


def test_resolves_via_parent_walk_when_env_unset(monkeypatch, restore_sys_path):
    """With the env var unset, resolution falls through to the __file__ parent-walk.

    ``Path.exists`` is patched to report existence for exactly one parent-walk
    candidate (and its ``cs_data_pipeline`` subdir), so the test does not depend
    on any real directory and never touches the hardcoded C:\\ fallback.
    """
    monkeypatch.delenv(DEFAULT_ENV, raising=False)

    module_file = Path(ir.__file__).resolve()
    # A parent-walk candidate is built as ``<parent>/CS_data_pipeline`` for each
    # parent of the module file. ``parents[2]`` is the worktree/repo root
    # (silver/pipeline -> silver -> root); chosen deliberately as a stable,
    # non-C:\ candidate. (Mildly brittle if the module is relocated deeper or
    # shallower in the tree; any in-range parent index works here since only the
    # marked candidate resolves.) Mark only it (and its cs_data_pipeline subdir).
    target = module_file.parents[2] / "CS_data_pipeline"
    target_sub = target / "cs_data_pipeline"

    def fake_exists(self: Path) -> bool:
        return self == target or self == target_sub

    # ir.Path is pathlib.Path; patching the class method covers every candidate.
    monkeypatch.setattr(ir.Path, "exists", fake_exists)

    result = ensure_shared_identity_package_path()

    assert result == str(target.resolve())
    assert sys.path[0] == result
    # It must have resolved via the parent-walk, NOT the hardcoded C:\ fallback.
    assert result != str(HARDCODED_FALLBACK.resolve())


@pytest.mark.parametrize("root_name", ["pipeline", "CS_data_pipeline"])
def test_parent_walk_finds_the_package_root_beside_silver(
    root_name, tmp_path, monkeypatch, restore_sys_path
):
    """A checkout names the package root ``pipeline``; a lake run mounts it as ``CS_data_pipeline``.

    ``silver/pipeline`` carries the first name too but holds no package, so it is passed over.
    """
    monkeypatch.delenv(DEFAULT_ENV, raising=False)
    module_dir = tmp_path / "silver" / "pipeline"
    module_dir.mkdir(parents=True)
    package_root = tmp_path / root_name
    (package_root / "cs_data_pipeline").mkdir(parents=True)
    monkeypatch.setattr(ir, "__file__", str(module_dir / "identity_resolution.py"))

    result = ensure_shared_identity_package_path()

    assert result == str(package_root.resolve())
    assert sys.path[0] == result


def test_returns_none_when_nothing_exists(monkeypatch, restore_sys_path):
    """Env unset + no candidate exists (incl. the C:\\ fallback) -> None, sys.path intact."""
    monkeypatch.delenv(DEFAULT_ENV, raising=False)
    # Nothing on disk resolves: every candidate.exists() check reports absent,
    # which models task 2.5's world where the hardcoded C:\ fallback is gone.
    monkeypatch.setattr(ir.Path, "exists", lambda self: False)

    before = list(sys.path)
    result = ensure_shared_identity_package_path()

    assert result is None
    # Graceful: no path was inserted.
    assert sys.path == before


def test_resolves_via_hardcoded_D_fallback_when_only_candidate(
    tmp_path, monkeypatch, restore_sys_path
):
    """Post-removal signal: the hardcoded C:\\ fallback is gone from the candidate list.

    Before 2.5, this test asserted the resolver POSITIVELY resolved
    via the hardcoded ``C:\\path\\to\\cs-platform\\pipeline`` fallback that used to
    live at identity_resolution.py:86. That literal has now been deleted from
    the candidate list outright, so this test flips to the after-signal: even
    when the filesystem is rigged so the C:\\ path (and its cs_data_pipeline
    subdir) "exists", the resolver must NOT resolve via it - it returns None,
    proving the candidate is truly gone from the code (not just absent on
    disk).

    Isolation note: this worktree lives UNDER ``C:\\path\\to\\workspace``, so the normal
    ``__file__`` parent-walk would itself regenerate ``C:\\path\\to\\cs-platform\\pipeline``
    (parent == ``C:\\path\\to\\workspace``) and confound the signal. To isolate the
    (now-removed) hardcoded-append candidate specifically, ``__file__`` is
    repointed to a synthetic path OUTSIDE ``C:\\path\\to\\workspace`` so the parent-walk
    cannot itself produce the C:\\ path.
    """
    monkeypatch.delenv(DEFAULT_ENV, raising=False)

    # Synthetic module location outside C:\path\to\workspace (tmp_path is under the OS
    # temp dir). The function reads the module-global ``__file__``.
    synthetic_file = tmp_path / "silver" / "pipeline" / "identity_resolution.py"
    monkeypatch.setattr(ir, "__file__", str(synthetic_file))

    # Guard the isolation premise: the synthetic parent-walk must NOT produce the
    # C:\ fallback path, otherwise this test would not discriminate the branch.
    synthetic_parent_walk = [
        p / "CS_data_pipeline" for p in synthetic_file.resolve().parents
    ]
    assert HARDCODED_FALLBACK not in synthetic_parent_walk

    fallback = HARDCODED_FALLBACK
    fallback_sub = fallback / "cs_data_pipeline"

    def fake_exists(self: Path) -> bool:
        # Rig the filesystem so the (now-removed) hardcoded C:\ fallback would
        # "exist" if it were still a candidate; env is unset and every
        # parent-walk candidate is absent.
        return self == fallback or self == fallback_sub

    monkeypatch.setattr(ir.Path, "exists", fake_exists)

    before = list(sys.path)
    result = ensure_shared_identity_package_path()

    # The C:\ fallback is no longer a candidate at all, so even though
    # Path.exists is faked to report it present, resolution fails cleanly.
    assert result is None
    assert sys.path == before


def test_parent_walk_wins_over_D_fallback_when_both_present(
    monkeypatch, restore_sys_path
):
    """Parent-walk resolves correctly now that the C:\\ fallback candidate is gone.

    Before 2.5, this test faked BOTH a genuine parent-walk candidate
    and the hardcoded C:\\ fallback into existing, to pin candidate ordering
    (env -> parent-walk -> C:\\ fallback) and prove parent-walk won because it
    preceded the appended C:\\ candidate. Since the C:\\ literal has now been
    deleted from the candidate list outright, there is no longer an ordering to
    discriminate against - the C:\\ path is simply never considered, whether or
    not it "exists" on disk. This test is minimally adjusted to only pin that
    the parent-walk candidate itself still resolves correctly; the moot C:\\
    comparison is removed.
    """
    monkeypatch.delenv(DEFAULT_ENV, raising=False)

    module_file = Path(ir.__file__).resolve()
    # A parent-walk candidate (the worktree root).
    pw_target = module_file.parents[2] / "CS_data_pipeline"

    existing = {pw_target, pw_target / "cs_data_pipeline"}

    def fake_exists(self: Path) -> bool:
        return self in existing

    monkeypatch.setattr(ir.Path, "exists", fake_exists)

    result = ensure_shared_identity_package_path()

    assert result == str(pw_target.resolve())
    assert sys.path[0] == result
