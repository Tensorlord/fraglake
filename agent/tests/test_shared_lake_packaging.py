"""Static checks for how the agent ships and configures the shared lake package.

``cs-platform-common`` lives outside ``agent/``; the image, CI and compose reach it through
explicit seams. Each check pins one seam and names the failure it prevents. Expected variable
names come from the package's own contract constants, not from a copy in this file.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from cs_platform_common.lake_access import REQUIRED_VARS

AGENT_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = AGENT_ROOT.parent
DOCKERFILE = AGENT_ROOT / "deploy" / "Dockerfile.agent"
COMPOSE = AGENT_ROOT / "deploy" / "docker-compose.yml"
AGENT_CI = REPO_ROOT / ".github" / "workflows" / "agent-ci.yml"
BUILD_WHEELS = AGENT_ROOT / "scripts" / "release" / "build_wheels.sh"


def _services() -> dict[str, dict[str, object]]:
    compose = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))
    services: dict[str, dict[str, object]] = compose["services"]
    return services


@pytest.mark.parametrize("service", ["agent", "agent-duckdb"])
def test_compose_services_pass_common_as_named_build_context(service: str) -> None:
    """Without the named context the image build cannot reach the repo-root common/."""
    build = _services()[service]["build"]
    assert isinstance(build, dict)
    assert build["additional_contexts"] == {"common": "../../common"}
    assert (COMPOSE.parent / "../../common/pyproject.toml").resolve().is_file()


def test_dockerfile_builds_and_installs_the_common_wheel() -> None:
    text = DOCKERFILE.read_text(encoding="utf-8")
    # /common is where release_lib resolves ../common from the /build workdir.
    assert "COPY --from=common . /common" in text
    assert re.search(r"pip wheel --no-deps -w /wheels\s+\\\s+/common\s+\\", text)
    assert "/wheels/cs_platform_common-*.whl" in text


def test_build_wheels_script_builds_and_requires_common() -> None:
    text = BUILD_WHEELS.read_text(encoding="utf-8")
    assert "../common" in text
    assert "--require cs-platform-common" in text


def test_agent_duckdb_service_takes_the_five_contract_variables_without_defaults() -> None:
    """Every OVH_S3_* variable is passed with a required (`:?`) interpolation: no default
    for a credential, endpoint, bucket or region, and the retired names are gone."""
    environment = _services()["agent-duckdb"]["environment"]
    assert isinstance(environment, dict)
    for name in REQUIRED_VARS:
        value = environment[name]
        assert isinstance(value, str)
        assert value.startswith("${" + name + ":?"), f"{name} must be a required interpolation"
    assert not [key for key in environment if "MINIO" in key.upper()]


def test_trino_profile_service_needs_no_lake_variables() -> None:
    environment = _services()["agent"]["environment"]
    assert isinstance(environment, dict)
    assert not set(REQUIRED_VARS) & set(environment)


def test_env_example_lists_the_five_contract_names_and_no_retired_name() -> None:
    text = (AGENT_ROOT / "deploy" / ".env.example").read_text(encoding="utf-8")
    assigned = set(re.findall(r"^([A-Z0-9_]+)=", text, flags=re.MULTILINE))
    assert set(REQUIRED_VARS) <= assigned
    assert not [name for name in assigned if "MINIO" in name]


def test_agent_ci_installs_common_first_and_triggers_on_it() -> None:
    if not AGENT_CI.is_file():
        pytest.skip("workflow file is outside this checkout")
    text = AGENT_CI.read_text(encoding="utf-8")
    install = next(
        line for line in text.splitlines() if line.strip().startswith("python -m pip install -e ")
    )
    assert install.split()[4:7] == ["-e", "../common", "-e"], install
    # Both the pull_request and the push path lists carry common/**.
    assert text.count('- "common/**"') == 2
    assert "../common/src" in text  # PYTHONPATH of steps that bypass the installs
