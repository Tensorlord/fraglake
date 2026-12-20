"""Static checks for .github/workflows/agent-release.yml.

The workflow only runs on a tag push, so nothing else would notice it rotting:
it once named scripts that no longer existed and built without the ``common``
named build context that Dockerfile.agent needs. These checks keep every
repo path it runs resolvable and its build context complete, and execute the
step that resolves the image version so a renamed function or entry point
cannot rot unseen.
"""

from __future__ import annotations

import re
import shlex
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml
from scripts.release import generate_release, release_lib

AGENT_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = AGENT_ROOT.parent
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "agent-release.yml"

pytestmark = pytest.mark.skipif(
    not WORKFLOW.is_file(), reason="workflow file is outside this checkout"
)


def _workflow() -> dict[str, object]:
    loaded = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def _steps() -> list[dict[str, object]]:
    jobs = _workflow()["jobs"]
    assert isinstance(jobs, dict)
    steps: list[dict[str, object]] = []
    for job in jobs.values():
        steps.extend(job["steps"])
    return steps


def test_trigger_is_tag_only_without_a_paths_filter() -> None:
    # PyYAML parses the bare key `on` as boolean True.
    triggers = _workflow()[True]  # type: ignore[index]
    assert triggers == {"push": {"tags": ["agent-v*"]}}


def test_every_script_the_run_steps_name_exists() -> None:
    """Each `python -m scripts.x.y`, `python scripts/...` and `bash scripts/...` resolves.

    The workflow runs from ``agent/`` (``defaults.run.working-directory``).
    """
    defaults = _workflow()["defaults"]
    assert defaults == {"run": {"working-directory": "agent"}}
    referenced: list[Path] = []
    for step in _steps():
        run = step.get("run")
        if not isinstance(run, str):
            continue
        for module in re.findall(r"python -m (scripts(?:\.\w+)+)", run):
            referenced.append(AGENT_ROOT / (module.replace(".", "/") + ".py"))
        for token in shlex.split(run.replace("\\\n", " "), comments=True):
            if re.match(r"^(\.\./)?scripts/[\w./-]+$", token):
                referenced.append(AGENT_ROOT / token)
    assert referenced, "expected the workflow to run at least one repo script"
    missing = [str(p.relative_to(REPO_ROOT)) for p in referenced if not p.is_file()]
    assert not missing, f"agent-release.yml names scripts that do not exist: {missing}"


def test_image_build_supplies_the_named_common_context_and_existing_paths() -> None:
    builds = [
        step
        for step in _steps()
        if str(step.get("uses", "")).startswith("docker/build-push-action@")
    ]
    assert len(builds) == 1
    with_ = builds[0]["with"]
    assert isinstance(with_, dict)
    # Dockerfile.agent does `COPY --from=common . /common`.
    assert "COPY --from=common . /common" in (
        REPO_ROOT / with_["file"]
    ).read_text(encoding="utf-8")
    assert with_["build-contexts"].split() == ["common=./common"]
    assert (REPO_ROOT / "common" / "pyproject.toml").is_file()
    assert (REPO_ROOT / with_["context"]).is_dir()
    # Only args the Dockerfile declares (an unknown build-arg is silently dropped).
    dockerfile = (REPO_ROOT / with_["file"]).read_text(encoding="utf-8")
    for arg in re.findall(r"^(\w+)=", with_["build-args"], flags=re.MULTILINE):
        assert f"ARG {arg}" in dockerfile, arg


def _step(name_prefix: str) -> dict[str, object]:
    matches = [s for s in _steps() if str(s.get("name", "")).startswith(name_prefix)]
    assert len(matches) == 1, name_prefix
    return matches[0]


def test_no_run_step_hides_a_repo_import_in_an_inline_python_command() -> None:
    """`python -c "from scripts..."` is invisible to the path check above.

    Repo code must be reached through `python -m scripts....`, which the path
    check and the execution test below cover.
    """
    for step in _steps():
        run = step.get("run")
        if isinstance(run, str):
            assert not re.search(r"python\s+-c\b[^\n]*\bscripts\b", run), step.get("name")


def test_resolve_version_step_prints_the_committed_agent_version() -> None:
    """Run the workflow step's own command; compare with agent/pyproject.toml."""
    run = _step("Resolve version")["run"]
    assert isinstance(run, str)
    commands = re.findall(r"\$\(python (-m scripts[^)]*)\)", run)
    assert len(commands) == 1, run
    result = subprocess.run(
        [sys.executable, *shlex.split(commands[0])],
        cwd=AGENT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    pyproject = tomllib.loads((AGENT_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["name"] == "cs2-analytics-agent"
    assert result.stdout == pyproject["project"]["version"] + "\n"


@pytest.mark.parametrize("spec", release_lib.PACKAGES, ids=lambda spec: spec.dist)
def test_print_committed_version_matches_each_distribution_pyproject(
    spec: release_lib.PackageSpec, capsys: pytest.CaptureFixture[str]
) -> None:
    assert generate_release.main(["--print-committed-version", spec.dist]) == 0
    expected = tomllib.loads((AGENT_ROOT / spec.rel_pyproject).read_text(encoding="utf-8"))
    assert capsys.readouterr().out == expected["project"]["version"] + "\n"


def test_print_committed_version_rejects_an_unknown_distribution(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc:
        generate_release.main(["--print-committed-version", "not-a-distribution"])
    assert exc.value.code == 2
    assert "invalid choice" in capsys.readouterr().err
