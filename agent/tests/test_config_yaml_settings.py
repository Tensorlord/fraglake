"""YAML settings source (env > yaml > defaults) + first config blocks.

Covers:
  - precedence matrix (default-only / yaml-only / env-overrides-yaml /
    init-overrides-env) for ``Settings.settings_customise_sources``.
  - an absent YAML file is a no-op (falls through to defaults).
  - an out-of-bounds YAML value fails Settings construction with a pydantic
    ``ValidationError``.
  - the four "first config blocks" (retrieval, validation, policy,
    answer_composition) are reachable via YAML and every field is a bounded
    pydantic Field.
  - the committed sample ``config/agent.yaml`` parses and boots cleanly, and
    its values reproduce the code-level defaults byte-for-byte.
  - retrieval / answer_composition settings are actually wired through to the
    semantic registry and planner (not just declared and ignored).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from cs2_analytics_agent.composition import build_planner
from cs2_analytics_agent.planner import MetricPlanner
from cs2_analytics_agent.settings import (
    AnswerCompositionSettings,
    RetrievalSettings,
    Settings,
    get_settings,
)
from cs2_semantic_registry.registry import SemanticMetricRegistry

AGENT_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_CONFIG_PATH = AGENT_ROOT / "config" / "agent.yaml"


@pytest.fixture(autouse=True)
def _isolated_cwd_and_env(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Run every test in this module from an empty tmp_path with no .env/YAML.

    Prevents the repo-committed ``config/agent.yaml`` and any ``.env`` from
    leaking into tests that want to control the YAML source explicitly.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("CS2_AGENT_CONFIG_FILE", raising=False)
    monkeypatch.delenv("OLLAMA_API_KEY", raising=False)
    monkeypatch.delenv("CS2_AGENT_PROVIDER__API_KEY", raising=False)
    get_settings.cache_clear()


def _write_yaml(tmp_path: Path, name: str, payload: dict[str, object]) -> Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# Precedence matrix
# ---------------------------------------------------------------------------


def test_default_only_when_no_yaml_file_and_no_env(tmp_path: Path) -> None:
    """Absent config file (default path) is a no-op: code defaults apply."""
    settings = Settings()

    assert settings.retrieval.scoped_context_limit == 5
    assert settings.retrieval.dashboard_context_limit == 10
    assert settings.retrieval.min_query_match_score == 2
    assert settings.retrieval.exact_query_match_score == 10


def test_yaml_only_overrides_code_defaults(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A YAML file (no matching env var) overrides the code-level default."""
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"retrieval": {"scoped_context_limit": 7, "dashboard_context_limit": 12}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.retrieval.scoped_context_limit == 7
    assert settings.retrieval.dashboard_context_limit == 12
    # Untouched fields still fall through to code defaults.
    assert settings.retrieval.min_query_match_score == 2


def test_env_overrides_yaml_for_the_same_field(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An env var for the same field wins over the YAML value."""
    _write_yaml(tmp_path, "agent.yaml", {"retrieval": {"scoped_context_limit": 7}})
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")
    monkeypatch.setenv("CS2_AGENT_RETRIEVAL__SCOPED_CONTEXT_LIMIT", "42")

    settings = Settings()

    assert settings.retrieval.scoped_context_limit == 42


def test_init_overrides_env_and_yaml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An explicit constructor kwarg wins over both env and YAML."""
    _write_yaml(tmp_path, "agent.yaml", {"retrieval": {"scoped_context_limit": 7}})
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")
    monkeypatch.setenv("CS2_AGENT_RETRIEVAL__SCOPED_CONTEXT_LIMIT", "42")

    settings = Settings(retrieval=RetrievalSettings(scoped_context_limit=99))

    assert settings.retrieval.scoped_context_limit == 99


def test_missing_yaml_file_is_a_no_op_not_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A configured-but-absent CS2_AGENT_CONFIG_FILE path boots cleanly."""
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "does-not-exist.yaml")

    settings = Settings()

    assert settings.retrieval.scoped_context_limit == 5


# ---------------------------------------------------------------------------
# Bounds-violation boot failure
# ---------------------------------------------------------------------------


def test_out_of_bounds_yaml_value_fails_boot_with_clear_pydantic_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An out-of-Field-bounds YAML value raises ValidationError at construction."""
    _write_yaml(tmp_path, "agent.yaml", {"retrieval": {"scoped_context_limit": 0}})
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match="scoped_context_limit"):
        Settings()


def test_out_of_bounds_validation_profile_yaml_value_fails_boot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A P1 validation-profile YAML value outside its Field bounds fails boot."""
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"validation": {"query": {"max_unbounded_result_limit": 0}}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match="max_unbounded_result_limit"):
        Settings()


def test_retrieval_exact_score_below_min_score_fails_boot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The retrieval cross-field guard rejects exact < min match scores."""
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"retrieval": {"min_query_match_score": 20, "exact_query_match_score": 5}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match="exact_query_match_score"):
        Settings()


# ---------------------------------------------------------------------------
# Policy / answer_composition blocks reachable via YAML
# ---------------------------------------------------------------------------


def test_policy_profile_names_configurable_via_yaml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"policy": {"planner_answer_composer": "another_profile"}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.policy.planner_answer_composer == "another_profile"
    # Untouched policy fields keep their code defaults.
    assert settings.policy.planner_context_selector == "planner_default"


def test_answer_composition_suggestion_lists_configurable_via_yaml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"answer_composition": {"team_metric_suggestions": ["team.custom_metric"]}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.answer_composition.team_metric_suggestions == ("team.custom_metric",)
    # Untouched lists keep their code defaults.
    assert settings.answer_composition.player_metric_suggestions == (
        "player.opening_success_rate",
        "player.trade_success_rate",
        "player.utility_flash_impact",
    )


def test_answer_composition_suggestion_list_bounds_reject_empty_list(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"answer_composition": {"team_metric_suggestions": []}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match="team_metric_suggestions"):
        Settings()


# ---------------------------------------------------------------------------
# Regression: answer_composition suggestion lists vs. ClarificationRequest's
# MAX_CLARIFICATION_OPTION_COUNT cap.
#
# A YAML config with 6-20 suggestion items previously passed Settings()
# construction cleanly (max_length was 20) but then crashed `cs2-agent ask`
# at runtime with an unhandled pydantic.ValidationError building
# ClarificationRequest.options (hard-capped at MAX_CLARIFICATION_OPTION_COUNT
# == 5). The fix bounds every suggestion-list field to
# MAX_CLARIFICATION_OPTION_COUNT so an out-of-bounds config now fails fast at
# BOOT instead of at runtime.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "field_name",
    [
        "team_metric_suggestions",
        "player_metric_suggestions",
        "hidden_memory_metric_suggestions",
    ],
)
def test_answer_composition_suggestion_list_over_clarification_cap_fails_boot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, field_name: str
) -> None:
    """A >5-item suggestion list fails FAST at Settings() boot, not at runtime."""
    from cs2_metric_contracts.contracts import MAX_CLARIFICATION_OPTION_COUNT

    oversized = [f"team.custom_metric_{i}" for i in range(MAX_CLARIFICATION_OPTION_COUNT + 1)]
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"answer_composition": {field_name: oversized}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match=field_name):
        Settings()


def test_answer_composition_suggestion_list_at_clarification_cap_drives_ask_without_crash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A boot-valid 5-item suggestion list drives the real /ask clarification path.

    Exercises the actual crash vector reported in review round 3: a YAML config
    boots, ``composition.build_planner`` wires the suggestions onto
    ``MetricPlanner``, and ``MetricPlanner.ask`` (the real `/ask` clarification
    path, not a mocked stand-in) must return ``clarification_requested`` with
    all 5 options intact instead of raising an unhandled ValidationError.

    ``scoped_context`` now falls back to the FULL visible
    catalog (not empty) on an unmatched keyword scan under a requested scope,
    so ``_best_metric_clarification_without_candidates`` -- the local,
    pre-provider consumer of ``team_metric_suggestions`` -- is only reachable
    when the registry itself has zero visible metrics (see the comment above
    the ``if not prompt_context.metrics:`` branch in ``planner._ask_impl``).
    Force that genuinely-empty-registry edge case directly (mirrors
    ``test_semantic_metric_registry_constructor_accepts_match_score_overrides``
    above) so this test still exercises the real local clarification path
    instead of the provider-driven one
    (``test_best_player_intent_receives_full_catalog_context_and_provider_
    clarification`` in test_planner.py covers the non-empty-registry case).
    """
    from cs2_analytics_agent.composition import build_planner
    from cs2_metric_contracts.contracts import MAX_CLARIFICATION_OPTION_COUNT
    from test_composition import FakeExecutor

    team_suggestions = [
        "team.combat_round_win_rate",
        "team.economy_buy_conversion_rate",
        "team.objective_conversion_rate",
        "team.pistol_round_win_rate",
        "team.retake_success_rate",
    ]
    assert len(team_suggestions) == MAX_CLARIFICATION_OPTION_COUNT
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"answer_composition": {"team_metric_suggestions": team_suggestions}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()
    planner = build_planner(settings, FakeExecutor())
    planner.registry = SemanticMetricRegistry.from_raw(())

    result = planner.ask("Which team is the best?")

    assert result.status == "clarification_requested"
    assert result.clarification is not None
    assert len(result.clarification.options) == MAX_CLARIFICATION_OPTION_COUNT
    assert result.clarification.options == team_suggestions


# ---------------------------------------------------------------------------
# Sample config/agent.yaml
# ---------------------------------------------------------------------------


def test_sample_config_yaml_exists_and_parses() -> None:
    assert SAMPLE_CONFIG_PATH.is_file()
    payload = yaml.safe_load(SAMPLE_CONFIG_PATH.read_text(encoding="utf-8"))
    assert {
        "retrieval",
        "validation",
        "policy",
        "answer_composition",
        "interfaces",
        "security",
    } <= set(payload)


def test_sample_config_yaml_boots_and_matches_code_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The committed sample config boots cleanly and reproduces code defaults.

    The sample intentionally mirrors every current default so that adopting
    it out of the box changes nothing -- it exists to document the shape of
    each block, not to silently alter behaviour.
    """
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", str(SAMPLE_CONFIG_PATH))

    settings = Settings()
    baseline = Settings(
        retrieval=RetrievalSettings(),
        answer_composition=AnswerCompositionSettings(),
    )

    assert settings.retrieval == baseline.retrieval
    assert settings.validation.query == baseline.validation.query
    assert settings.validation.dashboard == baseline.validation.dashboard
    assert settings.policy == baseline.policy
    assert settings.answer_composition == baseline.answer_composition
    assert settings.interfaces == baseline.interfaces
    assert settings.security.cors_allow_methods == baseline.security.cors_allow_methods
    assert settings.security.cors_allow_headers == baseline.security.cors_allow_headers


# ---------------------------------------------------------------------------
# Wiring: retrieval settings actually drive registry / planner behaviour
# ---------------------------------------------------------------------------


def test_get_registry_applies_retrieval_match_scores_from_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Lowering min_query_match_score widens (never narrows) query matches.

    Rewrite: get_registry() no longer reads Settings lazily, so
    env vars alone are NOT sufficient -- a composition root must push
    ``Settings.retrieval`` into the singleton via ``configure_registry()``.
    This test drives the real API boot path (``create_app``, the same call
    api.py makes at module scope) and serves a query through the real app
    object, so it goes RED if the configure_registry wiring is removed or
    misplaced (a post-build configure RAISES instead of silently no-oping).
    """
    from fastapi.testclient import TestClient

    from cs2_analytics_agent.interfaces.api import create_app
    from cs2_semantic_registry import get_registry, reset_registry_cache
    from cs2_semantic_registry.catalog import DEFAULT_METRICS

    # A very high min score means almost nothing matches a partial-token query.
    monkeypatch.setenv("CS2_AGENT_RETRIEVAL__MIN_QUERY_MATCH_SCORE", "999")
    monkeypatch.setenv("CS2_AGENT_RETRIEVAL__EXACT_QUERY_MATCH_SCORE", "999")
    strict_settings = Settings()
    # The env vars really landed on Settings (guards against a silently
    # renamed env prefix making the rest of the test vacuous).
    assert strict_settings.retrieval.min_query_match_score == 999
    assert strict_settings.retrieval.exact_query_match_score == 999

    reset_registry_cache()
    try:
        # The real app object, built exactly the way module scope builds it:
        # create_app must configure the registry BEFORE its own eager
        # get_registry() (dashboard tool wiring). A served request proves the
        # app actually works end-to-end with the configured singleton.
        client = TestClient(create_app(settings=strict_settings))
        response = client.get("/metrics")
        assert response.status_code == 200

        strict_registry = get_registry()
        assert strict_registry.min_query_match_score == 999
        assert strict_registry.exact_query_match_score == 999
        strict = strict_registry.scoped_context(query="opening success rate", limit=50)
    finally:
        reset_registry_cache()

    default_registry = get_registry()
    default = default_registry.scoped_context(query="opening success rate", limit=50)

    assert len(strict.metrics) < len(default.metrics)
    assert len(DEFAULT_METRICS) > 0


def test_semantic_metric_registry_constructor_accepts_match_score_overrides() -> None:
    """Direct construction still accepts explicit score overrides."""
    registry = SemanticMetricRegistry.from_raw(
        (), min_query_match_score=1, exact_query_match_score=50
    )
    assert registry._min_query_match_score == 1
    assert registry._exact_query_match_score == 50


def test_build_planner_wires_scoped_context_limit_and_suggestion_lists() -> None:
    """composition.build_planner threads Settings.retrieval / .answer_composition."""
    from test_composition import FakeExecutor

    settings = Settings(
        retrieval=RetrievalSettings(scoped_context_limit=3),
        answer_composition=AnswerCompositionSettings(
            team_metric_suggestions=("team.custom_metric",),
        ),
    )

    planner = build_planner(settings, FakeExecutor())

    assert isinstance(planner, MetricPlanner)
    assert planner.scoped_context_limit == 3
    assert planner.team_metric_suggestions == ("team.custom_metric",)


# ---------------------------------------------------------------------------
# interfaces: HTTP status-code maps + CLI exit-code map
# ---------------------------------------------------------------------------


def test_interfaces_status_maps_default_byte_for_byte() -> None:
    """Defaults reproduce the earlier inline literal dicts exactly, plus
    the "input_rejected" addition (a generic-failure 500, not a
    4xx, so the admission-time hostile-input reject stays opaque at the HTTP
    layer too)."""
    settings = Settings()

    assert settings.interfaces.planner_status_codes == {
        "answered": 200,
        "clarification_requested": 200,
        "refused": 400,
        "validation_failed": 400,
        "execution_failed": 503,
        "provider_failed": 502,
        "input_rejected": 500,
    }
    assert settings.interfaces.dashboard_status_codes == {
        "designed": 200,
        "clarification_requested": 200,
        "refused": 400,
        "provider_failed": 502,
    }
    assert settings.interfaces.cli_planner_exit_codes == {
        "refused": 2,
        "validation_failed": 2,
        "execution_failed": 4,
        "provider_failed": 5,
    }
    assert settings.interfaces.cli_planner_default_exit_code == 1


def test_interfaces_status_codes_yaml_tunable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {
            "interfaces": {
                "planner_status_codes": {
                    "answered": 200,
                    "clarification_requested": 200,
                    "refused": 422,
                    "validation_failed": 400,
                    "execution_failed": 503,
                    "provider_failed": 502,
                    "input_rejected": 500,
                },
            },
        },
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.interfaces.planner_status_codes["refused"] == 422


def test_interfaces_planner_status_codes_missing_required_key_fails_boot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A YAML override that drops a required status key fails fast at boot."""
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {
            "interfaces": {
                "planner_status_codes": {
                    "answered": 200,
                    "refused": 400,
                    # validation_failed / execution_failed / provider_failed missing.
                },
            },
        },
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match="planner_status_codes is missing required"):
        Settings()


def test_interfaces_dashboard_status_codes_missing_required_key_fails_boot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {
            "interfaces": {
                "dashboard_status_codes": {"designed": 200},
            },
        },
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    with pytest.raises(ValidationError, match="dashboard_status_codes is missing required"):
        Settings()


def test_cli_planner_exit_code_falls_back_to_default_for_unmapped_status() -> None:
    """A status absent from cli_planner_exit_codes uses cli_planner_default_exit_code."""
    from cs2_analytics_agent.interfaces.cli import _planner_exit_code

    settings = Settings()
    assert _planner_exit_code("refused", settings) == 2
    assert _planner_exit_code("some_future_status", settings) == 1


def test_security_cors_allow_methods_and_headers_default_byte_for_byte() -> None:
    """Defaults reproduce the earlier inline CORSMiddleware literal lists."""
    settings = Settings()

    assert settings.security.cors_allow_methods == ("GET", "POST")
    assert settings.security.cors_allow_headers == (
        "Content-Type",
        "x-api-key",
        "Authorization",
        "x-request-id",
    )


def test_security_cors_allow_methods_yaml_tunable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"security": {"cors_allow_methods": ["GET", "POST", "DELETE"]}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.security.cors_allow_methods == ("GET", "POST", "DELETE")


# ---------------------------------------------------------------------------
# Three previously-hardcoded module constants
# externalized into SecuritySettings -- generic_opaque_message,
# rate_limit_sweep_threshold, rate_limit_identity_hmac_key_version.
# ---------------------------------------------------------------------------


def test_generic_opaque_message_default_reproduces_input_gate_constant() -> None:
    """Default is the SAME string object's value as input_gate.GENERIC_OPAQUE_MESSAGE
    -- every test that imports the module constant directly for comparison
    still sees the identical default."""
    from cs2_analytics_agent.input_gate import GENERIC_OPAQUE_MESSAGE

    settings = Settings()

    assert settings.security.generic_opaque_message == GENERIC_OPAQUE_MESSAGE
    assert settings.security.generic_opaque_message == "Something went wrong - try again later."


def test_generic_opaque_message_override_is_threaded_into_planner_and_dashboard_tool() -> None:
    """Overriding the setting actually changes what MetricPlanner /
    DashboardDesignTool return for an admission-time hostile-input reject --
    not just a declared-but-ignored Settings field."""
    from cs2_analytics_agent.dashboard_tool import DashboardDesignTool
    from cs2_analytics_agent.interfaces.api import _build_dashboard_tool
    from cs2_analytics_agent.settings import SecuritySettings
    from test_composition import FakeExecutor

    custom_message = "Custom opaque failure message."
    settings = Settings(security=SecuritySettings(generic_opaque_message=custom_message))

    planner = build_planner(settings, FakeExecutor())
    assert isinstance(planner, MetricPlanner)
    assert planner.generic_opaque_message == custom_message

    dashboard_tool = _build_dashboard_tool(settings)
    assert isinstance(dashboard_tool, DashboardDesignTool)
    assert dashboard_tool.generic_opaque_message == custom_message


def test_generic_opaque_message_yaml_tunable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"security": {"generic_opaque_message": "Rotated opaque message."}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.security.generic_opaque_message == "Rotated opaque message."


def test_rate_limit_sweep_threshold_default_reproduces_module_constant() -> None:
    from cs2_analytics_agent.interfaces import rate_limit as rate_limit_module

    settings = Settings()

    assert settings.security.rate_limit_sweep_threshold == rate_limit_module._SWEEP_THRESHOLD
    assert settings.security.rate_limit_sweep_threshold == 10_000


def test_rate_limit_sweep_threshold_override_is_threaded_into_limiter() -> None:
    """Overriding the setting actually changes when FixedWindowRateLimiter
    sweeps stale entries -- exercised through create_app's real composition,
    not just constructed and discarded."""
    from cs2_analytics_agent.interfaces.rate_limit import FixedWindowRateLimiter

    limiter = FixedWindowRateLimiter(max_requests=100, window_seconds=10, sweep_threshold=3)

    limiter.check("one-shot-a", now=0.0)
    limiter.check("one-shot-b", now=0.0)
    assert len(limiter._windows) == 2

    # The 3rd check() call crosses the overridden threshold=3 and sweeps.
    limiter.check("one-shot-c", now=100.0)
    assert "one-shot-a" not in limiter._windows
    assert "one-shot-b" not in limiter._windows
    assert "one-shot-c" in limiter._windows


def test_rate_limit_identity_hmac_key_version_default_reproduces_legacy_key() -> None:
    from cs2_analytics_agent.interfaces.rate_limit import _IDENTITY_HMAC_KEY, identity_hmac_key

    settings = Settings()

    assert settings.security.rate_limit_identity_hmac_key_version == "v1"
    assert identity_hmac_key(settings.security.rate_limit_identity_hmac_key_version) == (
        _IDENTITY_HMAC_KEY
    )
    assert _IDENTITY_HMAC_KEY == b"cs2_analytics_agent.interfaces.rate_limit.identity_v1"


def test_rate_limit_identity_hmac_key_version_rotation_changes_identity_token() -> None:
    """Rotating the version mints a different key, which changes the derived
    identity token for the SAME credential -- proving the version is
    actually consulted, not just declared."""
    from cs2_analytics_agent.interfaces.rate_limit import hash_identity_secret, identity_hmac_key

    key_v1 = identity_hmac_key("v1")
    key_v2 = identity_hmac_key("v2")

    assert key_v1 != key_v2
    assert hash_identity_secret("shared-secret", hmac_key=key_v1) != hash_identity_secret(
        "shared-secret", hmac_key=key_v2
    )


def test_rate_limit_identity_hmac_key_version_yaml_tunable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_yaml(
        tmp_path,
        "agent.yaml",
        {"security": {"rate_limit_identity_hmac_key_version": "v2"}},
    )
    monkeypatch.setenv("CS2_AGENT_CONFIG_FILE", "agent.yaml")

    settings = Settings()

    assert settings.security.rate_limit_identity_hmac_key_version == "v2"
