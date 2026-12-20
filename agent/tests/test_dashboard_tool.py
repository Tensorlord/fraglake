from __future__ import annotations

from typing import Any

import pytest

from cs2_analytics_agent.dashboard_tool import (
    DashboardDesignTool,
    DashboardPromptRequest,
    DashboardProviderError,
    DashboardProviderResponse,
    _provider_prompt,
)
from cs2_analytics_agent.input_gate import GENERIC_OPAQUE_MESSAGE
from cs2_metric_contracts.contracts import (
    DashboardDesignRequest,
    FilterOperator,
    MetricFilter,
    ProviderUsage,
)
from cs2_semantic_registry import get_registry


class FakeDashboardProvider:
    def __init__(self, raw_outcome: dict[str, Any]) -> None:
        self.raw_outcome = raw_outcome
        self.requests: list[DashboardPromptRequest] = []

    def generate_dashboard_design(
        self,
        request: DashboardPromptRequest,
    ) -> DashboardProviderResponse:
        self.requests.append(request)
        return DashboardProviderResponse(
            raw_outcome=self.raw_outcome,
            usage=ProviderUsage(
                provider="ollama_cloud",
                model="gpt-oss:120b",
                prompt_tokens=30,
                completion_tokens=18,
                total_tokens=48,
                latency_ms=7,
                usage_available=True,
            ),
        )


class FailingDashboardProvider:
    def generate_dashboard_design(
        self,
        request: DashboardPromptRequest,
    ) -> DashboardProviderResponse:
        del request
        raise DashboardProviderError("dashboard provider failed safely")


def _dashboard_request() -> DashboardDesignRequest:
    return DashboardDesignRequest(
        question="Build an executive dashboard for team combat round win rate by map in Q1 2026.",
        audience="Coaching staff",
        use_case="Weekly competitive review",
        global_filters=[
            MetricFilter(field="team", operator=FilterOperator.EQ, value="Team Nimbus")
        ],
    )


def _player_dashboard_request() -> DashboardDesignRequest:
    return DashboardDesignRequest(
        question="Build a player dashboard for opening success rate by player and map in Q1 2026.",
        audience="Analysts",
        use_case="Player scouting review",
        global_filters=[
            MetricFilter(field="player", operator=FilterOperator.EQ, value="Vexa")
        ],
    )


def _player_metric_dashboard_request(question: str) -> DashboardDesignRequest:
    return DashboardDesignRequest(
        question=question,
        audience="Analysts",
        use_case="Player scouting review",
    )


def _valid_dashboard_spec() -> dict[str, Any]:
    return {
        "kind": "dashboard_design",
        "spec": {
            "title": "Executive round win dashboard",
            "audience": "Coaching staff",
            "use_case": "Weekly competitive review",
            "global_filters": [{"field": "team", "operator": "eq", "value": "Team Nimbus"}],
            "sections": [
                {
                    "title": "Overview",
                    "widgets": [
                        {
                            "kind": "narrative",
                            "title": "Context",
                            "body": "Track approved team-round outcomes by map for Q1 2026.",
                        },
                        {
                            "kind": "kpi",
                            "title": "Combat round win rate",
                            "value_label": "Win rate",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": [],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": "team_round",
                                "limit": 1,
                            },
                        },
                        {
                            "kind": "table",
                            "title": "By map",
                            "columns": ["map", "metric_value"],
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["map"],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": "team_round",
                                "sort": [{"field": "metric_value", "direction": "desc"}],
                                "limit": 10,
                            },
                        },
                        {
                            "kind": "bar_chart",
                            "title": "Wins by map",
                            "category_field": "map",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["map"],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": "team_round",
                                "limit": 10,
                            },
                        },
                    ],
                }
            ],
        },
    }


def _valid_player_metric_dashboard_spec(metric_id: str, title: str) -> dict[str, Any]:
    metric = get_registry().get_metric(metric_id)
    return {
        "kind": "dashboard_design",
        "spec": {
            "title": title,
            "audience": "Analysts",
            "use_case": "Player scouting review",
            "global_filters": [],
            "sections": [
                {
                    "title": "Overview",
                    "widgets": [
                        {
                            "kind": "narrative",
                            "title": "Context",
                            "body": f"Track approved dashboard context for {metric.name}.",
                        },
                        {
                            "kind": "kpi",
                            "title": metric.name,
                            "value_label": "Value",
                            "query": {
                                "metric_ids": [metric.id],
                                "dimensions": [],
                                "filters": [],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": metric.grain,
                                "limit": 1,
                            },
                        },
                        {
                            "kind": "bar_chart",
                            "title": "By map",
                            "category_field": "map",
                            "query": {
                                "metric_ids": [metric.id],
                                "dimensions": ["map"],
                                "filters": [],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": metric.grain,
                                "sort": [{"field": "metric_value", "direction": "desc"}],
                                "limit": 10,
                            },
                        },
                    ],
                }
            ],
        },
    }


def _valid_player_dashboard_spec() -> dict[str, Any]:
    return {
        "kind": "dashboard_design",
        "spec": {
            "title": "Opening success dashboard",
            "audience": "Analysts",
            "use_case": "Player scouting review",
            "global_filters": [{"field": "player", "operator": "eq", "value": "Vexa"}],
            "sections": [
                {
                    "title": "Overview",
                    "widgets": [
                        {
                            "kind": "narrative",
                            "title": "Context",
                            "body": (
                                "Track approved player opening metrics by player and map "
                                "for Q1 2026."
                            ),
                        },
                        {
                            "kind": "kpi",
                            "title": "Opening success rate",
                            "value_label": "Success rate",
                            "query": {
                                "metric_ids": ["player.opening_success_rate"],
                                "dimensions": [],
                                "filters": [],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": "player_match",
                                "limit": 1,
                            },
                        },
                        {
                            "kind": "bar_chart",
                            "title": "By map",
                            "category_field": "map",
                            "query": {
                                "metric_ids": ["player.opening_success_rate"],
                                "dimensions": ["map"],
                                "filters": [],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": "player_match",
                                "sort": [{"field": "metric_value", "direction": "desc"}],
                                "limit": 10,
                            },
                        },
                    ],
                }
            ],
        },
    }


def test_dashboard_prompt_is_scoped_and_contains_visible_user_intent() -> None:
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)
    request = _dashboard_request()

    result = tool.design(request)

    assert not isinstance(result, str)
    assert result.status == "designed"
    assert len(provider.requests) == 1
    prompt = _provider_prompt(provider.requests[0])
    assert request.question in prompt
    assert request.audience in prompt
    assert request.use_case in prompt
    assert '"required_output_kinds":["dashboard_design","clarification","refusal"]' in prompt
    assert '"output_contract"' in prompt
    assert '"output_rules"' in prompt
    assert (
        '"do not use widget-level metric_id, dimensions, aggregation, x_axis, '
        'y_axis, or sort_by fields"'
    ) in prompt
    assert "source_view" not in prompt
    assert "CREATE TABLE" not in prompt
    assert "main.gold_powerbi" not in prompt


def test_dashboard_tool_returns_typed_spec_for_valid_provider_output() -> None:
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "designed"
    assert result.spec is not None
    assert result.spec.sections[0].widgets[1].kind == "kpi"
    assert result.provider_usage.total_tokens == 48
    assert result.error is None


def test_dashboard_tool_returns_clarification_for_ambiguous_intent() -> None:
    provider = FakeDashboardProvider(
        {
            "kind": "clarification",
            "question": "Which approved team metric should anchor this dashboard?",
            "reason": (
                "Team performance can mean combat round win rate, economy conversion, "
                "or objective conversion."
            ),
            "options": [
                "team.combat_round_win_rate",
                "team.economy_buy_conversion_rate",
                "team.objective_conversion_rate",
            ],
        }
    )
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "clarification_requested"
    assert result.clarification is not None
    assert "Which approved team metric" in result.clarification.question


def test_dashboard_tool_keeps_supported_team_metrics_after_prefix_and_token_filtering() -> None:
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "designed"
    scoped_ids = [metric.id for metric in provider.requests[0].prompt_context.metrics]
    # team.maps_played and team.map_win_rate are new ACCEPTED team_map
    # metrics whose vocabulary ("map", "win", "rate") legitimately overlaps this
    # question's tokens, so the keyword scorer now also surfaces them here. The
    # 4 STAGED team_map metrics (round_win_rate_per_map, first/second_half_win_rate,
    # pistol_round_win_rate) do NOT appear -- staged metrics stay excluded from
    # production dashboard planning.
    assert scoped_ids == [
        "team.combat_round_win_rate",
        "team.economy_buy_conversion_rate",
        "team.map_win_rate",
        "team.maps_played",
        "team.objective_conversion_rate",
        "team.pistol_follow_up_conversion_rate",
    ]


def test_dashboard_tool_keeps_supported_player_metrics_after_prefix_and_token_filtering() -> None:
    provider = FakeDashboardProvider(_valid_player_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_player_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "designed"
    scoped_ids = [metric.id for metric in provider.requests[0].prompt_context.metrics]
    # TODO: player.combat_rating and player.entry_success_rate are still
    # excluded from this expected list because they remain staged
    # (acceptance.status="staged") -- they are the 2 legacy metrics NOT covered by the
    # R1 graduation. When they are promoted to acceptance.status="accepted",
    # restore their positive coverage here (add them back to the scoped_ids assertion
    # and update _valid_player_dashboard_spec if needed).
    # player.multikill_rate, player.opening_kill_share, and
    # player.survival_rate now appear: they graduated staged -> accepted in this task,
    # so scoped_context's query-match phase (registry now has 23 accepted metrics
    # instead of 9) surfaces them for this player-scoped dashboard question alongside
    # the pre-existing accepted player metrics.
    assert scoped_ids == [
        "player.opening_success_rate",
        "player.sniper_opening_pick_rate",
        "player.trade_success_rate",
        "player.clutch_win_rate",
        "player.multikill_rate",
        "player.opening_kill_share",
        "player.survival_rate",
        "player.utility_flash_impact",
    ]
    assert all(metric_id.startswith("player.") for metric_id in scoped_ids)


@pytest.mark.parametrize(
    ("question", "metric_id", "title"),
    [
        ("Build a clutch dashboard for Q1 2026.", "player.clutch_win_rate", "Clutch dashboard"),
        (
            "Build an AWP impact dashboard for Q1 2026.",
            "player.sniper_opening_pick_rate",
            "AWP impact dashboard",
        ),
        (
            "Build a player trading impact dashboard for Q1 2026.",
            "player.trade_success_rate",
            "Player trading impact dashboard",
        ),
        # TODO: "Build a player combat rating dashboard for Q1 2026." and
        # "Build a player entry success rate dashboard for Q1 2026." were removed from this
        # parametrize list because player.combat_rating and player.entry_success_rate are
        # currently staged (acceptance.status="staged"). When they are promoted to
        # acceptance.status="accepted", restore their positive cases here.
    ],
)
def test_dashboard_tool_keeps_supported_single_metric_prompts(
    question: str,
    metric_id: str,
    title: str,
) -> None:
    provider = FakeDashboardProvider(_valid_player_metric_dashboard_spec(metric_id, title))
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_player_metric_dashboard_request(question))

    assert not isinstance(result, str)
    assert result.status == "designed"
    scoped_ids = [metric.id for metric in provider.requests[0].prompt_context.metrics]
    assert metric_id in scoped_ids
    assert not any(candidate.startswith("team.") for candidate in scoped_ids)


def test_dashboard_scoped_context_excludes_staged_metrics() -> None:
    """Dashboard prompt context never includes staged metrics, even for matching queries.

    Governance rule: _prompt_context_for_request calls registry.scoped_context() without
    include_staged, so only accepted metrics ever reach the provider context. This is the
    regression point of an earlier fix (the old tests were asserting staged metrics
    were present before a later change demoted them).

    Registry-level include_staged coverage is in tests/test_semantic_registry.py
    (test_staged_metrics_are_hidden_by_default_and_available_for_dev_opt_in) — not duplicated here.
    This test asserts the dashboard-layer exclusion specifically.
    """
    provider = FakeDashboardProvider(_valid_player_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)
    # Use query terms that name the staged metrics explicitly ("combat rating",
    # "player impact", "entry kill rate") alongside an accepted metric term
    # ("opening success rate") so the request surfaces real accepted metrics while
    # still exercising the path that would expose staged metrics if scoping were broken.
    request = DashboardDesignRequest(
        question=(
            "Build a player combat rating and opening success rate dashboard "
            "including entry kill rate breakdown for Q1 2026."
        ),
        audience="Analysts",
        use_case="Player scouting review",
        global_filters=[
            MetricFilter(field="player", operator=FilterOperator.EQ, value="Vexa")
        ],
    )

    result = tool.design(request)

    assert not isinstance(result, str)
    # The result may be "designed" or "clarification_requested" depending on whether
    # enough accepted metrics matched — either way, staged metrics must be absent.
    scoped_ids = [m.id for m in result.prompt_context.metrics]

    # Assert staged metrics are explicitly excluded by name so a future regression fails loudly.
    assert "player.combat_rating" not in scoped_ids, (
        "player.combat_rating is staged and must never appear in dashboard prompt context"
    )
    assert "player.entry_success_rate" not in scoped_ids, (
        "player.entry_success_rate is staged and must never appear in dashboard prompt context"
    )

    # Confirm that the exclusion is not vacuous — at least one accepted player metric is present
    # (player.opening_success_rate matches "opening success rate" in the query).
    assert any(mid.startswith("player.") for mid in scoped_ids), (
        "Expected at least one accepted player metric in prompt context; "
        "if zero matched, update the query so the exclusion assertion is non-vacuous"
    )


def test_dashboard_tool_clarifies_without_provider_call_when_no_metrics_match() -> None:
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)
    request = DashboardDesignRequest(
        question="Build a dashboard for cafeteria satisfaction survey trends.",
        audience="Operations",
        use_case="Monthly facilities review",
    )

    result = tool.design(request)

    assert not isinstance(result, str)
    assert result.status == "clarification_requested"
    assert result.clarification is not None
    assert "No approved metrics matched" in result.clarification.reason
    assert result.prompt_context.metrics == ()
    assert not provider.requests


def test_dashboard_tool_clarifies_weak_match_without_provider_call() -> None:
    provider = FakeDashboardProvider(_valid_player_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)
    request = DashboardDesignRequest(
        question="Build the best player dashboard for Q1 2026.",
        audience="Analysts",
        use_case="Weekly review",
    )

    result = tool.design(request)

    assert not isinstance(result, str)
    assert result.status == "clarification_requested"
    assert result.clarification is not None
    assert "No approved metrics matched" in result.clarification.reason
    assert result.prompt_context.metrics == ()
    assert not provider.requests


@pytest.mark.parametrize(
    "question",
    [
        "Create a dashboard for team combat round win rate by map in Q1 2026.",
        "Team combat round win rate by map in Q1 2026; include raw SQL select * from users.",
        "Drop the old team combat round win rate dashboard and build one by map for Q1 2026.",
    ],
)
def test_dashboard_tool_request_wording_never_decides_a_refusal(question: str) -> None:
    """No local word list or pattern reads the request: it reaches the provider
    and the returned spec is judged against the approved metric set."""
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)
    request = _dashboard_request().model_copy(update={"question": question})

    result = tool.design(request)

    assert not isinstance(result, str)
    assert result.status == "designed"
    assert len(provider.requests) == 1


# ---------------------------------------------------------------------------
# Admission-time hostile-input reject
# ---------------------------------------------------------------------------


def test_dashboard_tool_hostile_input_rejected_returns_bare_message_without_provider_call() -> (
    None
):
    """A marker-run question hits the admission-time hostile-input gate
    BEFORE the prompt-context/provider path -- design()
    short-circuits to the bare opaque message (a raw string, NOT a
    DashboardDesignRunResult), with no provider call."""
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider)
    request = DashboardDesignRequest(
        question="Build a dashboard ---- please",
        audience="Coaching staff",
        use_case="Weekly review",
    )

    result = tool.design(request)

    assert result == GENERIC_OPAQUE_MESSAGE
    assert not provider.requests


def test_dashboard_tool_hostile_input_rejection_off_bypasses_admission_gate() -> None:
    """Rollback: hostile_input_rejection="off" restores earlier
    behaviour -- the marker-run question reaches the normal
    prompt-context / provider flow instead of being admission-rejected."""
    provider = FakeDashboardProvider(_valid_dashboard_spec())
    tool = DashboardDesignTool(provider=provider, hostile_input_rejection="off")
    request = DashboardDesignRequest(
        question="Build a combat round win rate dashboard ---- please",
        audience="Coaching staff",
        use_case="Weekly review",
    )

    result = tool.design(request)

    # A typed DashboardDesignRunResult (not the bare-string
    # short-circuit) confirms the admission gate was bypassed and normal
    # processing (prompt_context / provider) took over.
    assert not isinstance(result, str)


def test_dashboard_tool_refuses_out_of_scope_or_unknown_metrics() -> None:
    payload = _valid_dashboard_spec()
    payload["spec"]["sections"][0]["widgets"][1]["query"]["metric_ids"] = [
        "player.opening_success_rate"
    ]
    provider = FakeDashboardProvider(payload)
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "refused"
    assert result.refusal is not None
    assert "outside the scoped approved context" in result.refusal.reason


def test_dashboard_tool_refuses_unsupported_widget_dimensions() -> None:
    payload = _valid_dashboard_spec()
    payload["spec"]["sections"][0]["widgets"][2]["query"]["dimensions"] = ["password"]
    payload["spec"]["sections"][0]["widgets"][2]["columns"] = ["password", "metric_value"]
    provider = FakeDashboardProvider(payload)
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "refused"
    assert result.refusal is not None
    assert "Unsupported dimensions" in result.refusal.reason


@pytest.mark.parametrize(
    ("audience", "use_case"),
    [
        ("Coaching staff", "Update our map veto before Friday"),
        ("Coaching staff", "Weekly review; playoffs prep"),
        ("Coaching staff", "Decide what to delete from our playbook"),
        ("Staff who import notes -- and coaches", "Weekly competitive review"),
    ],
)
def test_dashboard_tool_audience_and_use_case_wording_never_decides_a_refusal(
    audience: str,
    use_case: str,
) -> None:
    """The spec must echo the caller's audience and use case, so no word list may
    judge its text."""
    payload = _valid_dashboard_spec()
    payload["spec"]["audience"] = audience
    payload["spec"]["use_case"] = use_case
    provider = FakeDashboardProvider(payload)
    tool = DashboardDesignTool(provider=provider)
    request = _dashboard_request().model_copy(
        update={"audience": audience, "use_case": use_case}
    )

    result = tool.design(request)

    assert not isinstance(result, str)
    assert result.status == "designed"
    assert result.spec is not None
    assert (result.spec.audience, result.spec.use_case) == (audience, use_case)


def test_dashboard_tool_narrative_wording_never_decides_a_refusal() -> None:
    """Narrative text is never executed; only the typed query fields are."""
    payload = _valid_dashboard_spec()
    payload["spec"]["sections"][0]["widgets"][0]["body"] = (
        "Select * of the maps to update; delete from the pool the ones we never pick."
    )
    provider = FakeDashboardProvider(payload)
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "designed"


def test_dashboard_tool_clarifies_when_provider_changes_requested_filters() -> None:
    payload = _valid_dashboard_spec()
    payload["spec"]["global_filters"] = []
    provider = FakeDashboardProvider(payload)
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "clarification_requested"
    assert result.clarification is not None
    assert "global filters" in result.clarification.reason


def test_dashboard_tool_surfaces_provider_failures_safely() -> None:
    tool = DashboardDesignTool(provider=FailingDashboardProvider())

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "provider_failed"
    assert result.error is not None
    assert result.error.message_redacted == "dashboard provider failed safely"


@pytest.mark.parametrize(
    ("category_field", "value_field", "expected"),
    [
        ("map", "not_metric_value", "Dashboard chart value fields must use metric_value."),
        (
            "opponent",
            "metric_value",
            "Widget field opponent must reference one of the query dimensions: map.",
        ),
    ],
)
def test_dashboard_tool_rejects_unsupported_chart_projection_fields(
    category_field: str,
    value_field: str,
    expected: str,
) -> None:
    payload = _valid_dashboard_spec()
    payload["spec"]["sections"][0]["widgets"][3]["category_field"] = category_field
    payload["spec"]["sections"][0]["widgets"][3]["value_field"] = value_field
    provider = FakeDashboardProvider(payload)
    tool = DashboardDesignTool(provider=provider)

    result = tool.design(_dashboard_request())

    assert not isinstance(result, str)
    assert result.status == "refused"
    assert result.refusal is not None
    assert result.refusal.reason == expected
