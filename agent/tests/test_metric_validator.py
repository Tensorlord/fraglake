from datetime import date

import pytest

from cs2_metric_compiler.validator import (
    MetricQueryValidator,
    MetricValidationError,
    MetricValidationPolicy,
)
from cs2_metric_contracts.contracts import (
    AnalyticalIntent,
    Dimension,
    ErrorKind,
    FilterOperator,
    MetricFilter,
    MetricQuery,
    SafetyClassification,
    SortSpec,
    TimeWindow,
)
from cs2_semantic_registry import get_registry
from cs2_semantic_registry.catalog import DEFAULT_METRICS
from cs2_semantic_registry.registry import SemanticMetricRegistry


def _query(**overrides: object) -> MetricQuery:
    registry = get_registry()
    payload = {
        "metric_ids": ["player.opening_success_rate"],
        "metric_versions": {"player.opening_success_rate": "1"},
        "dimensions": [Dimension(name="player"), Dimension(name="team")],
        "filters": [],
        "time_window": TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        "grain": "player_match",
        "limit": 100,
        "registry_checksum": registry.checksum,
        # This helper models a query that came through the governed planner
        # path, which classifies SAFE explicitly. Tests that want a bypass/unsafe
        # query override this. (The contract default is now fail-closed UNCLASSIFIED.)
        "safety_classification": SafetyClassification.SAFE_METRIC_QUERY,
    }
    payload.update(overrides)
    return MetricQuery.model_validate(payload)


def _compatible_multi_metric_registry() -> SemanticMetricRegistry:
    base_metric = dict(DEFAULT_METRICS[1])
    sibling_metric = dict(base_metric)
    sibling_metric["id"] = "player.opening_attempt_rate"
    sibling_metric["name"] = "Opening attempt rate"
    sibling_metric["formula_template"] = {
        "template_id": "player_opening_attempt_rate",
        "version": "1",
        "description": "Opening opportunities per round.",
    }
    sibling_metric["synonyms"] = ("opening attempts",)
    return SemanticMetricRegistry.from_raw((base_metric, sibling_metric))


def _compatible_multi_metric_query(
    registry: SemanticMetricRegistry,
    *,
    sort_field: str,
) -> MetricQuery:
    return MetricQuery(
        metric_ids=["player.opening_success_rate", "player.opening_attempt_rate"],
        metric_versions={
            "player.opening_success_rate": "1",
            "player.opening_attempt_rate": "1",
        },
        dimensions=[Dimension(name="player")],
        filters=[],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        sort=[SortSpec(field=sort_field)],
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


def test_validator_accepts_registry_backed_metric_query() -> None:
    result = MetricQueryValidator().validate(_query())

    assert result.metric_ids == ("player.opening_success_rate",)
    assert result.dimensions == ("player", "team")
    assert result.metrics[0].source_view == "main.evidence_views.v_player_opening_metrics"


def test_validator_rejects_staged_metrics_by_default_and_allows_dev_opt_in() -> None:
    staged_query = _query(metric_ids=["player.combat_rating"], metric_versions={})

    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(staged_query)

    assert exc_info.value.error.kind is ErrorKind.UNSUPPORTED_METRIC
    assert (
        exc_info.value.error.message_redacted
        == "Metric is staged and unavailable for production planning: player.combat_rating"
    )

    result = MetricQueryValidator(include_staged_metrics=True).validate(staged_query)

    assert result.metric_ids == ("player.combat_rating",)
    assert result.metrics[0].acceptance.status == "staged"


def test_validator_rejects_unknown_metric() -> None:
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(_query(metric_ids=["player.fake_metric"]))

    assert exc_info.value.error.kind is ErrorKind.UNSUPPORTED_METRIC


def test_validator_rejects_unsupported_dimension() -> None:
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(
            _query(dimensions=[Dimension(name="player"), Dimension(name="weapon_skin")])
        )

    assert exc_info.value.error.kind is ErrorKind.UNSUPPORTED_DIMENSION


def test_validator_rejects_unsupported_filters() -> None:
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(
            _query(
                filters=[
                    MetricFilter(field="weapon_skin", operator=FilterOperator.EQ, value="red")
                ]
            )
        )

    assert exc_info.value.error.kind is ErrorKind.VALIDATION


def test_validator_rejects_unsafe_classification_and_raw_sql_fragments() -> None:
    with pytest.raises(MetricValidationError) as unsafe_exc:
        MetricQueryValidator().validate(
            _query(safety_classification=SafetyClassification.UNSAFE)
        )
    assert unsafe_exc.value.error.kind is ErrorKind.UNSAFE_REQUEST

    with pytest.raises(MetricValidationError) as sql_exc:
        MetricQueryValidator().validate(_query(metric_ids=["select * from matches"]))
    assert sql_exc.value.error.kind is ErrorKind.UNSAFE_REQUEST


def test_bypass_constructed_metric_query_is_not_safe_by_default() -> None:
    """NEGATIVE CONTROL: a MetricQuery minted OUTSIDE the governed planner
    path (direct model construction, no validator upgrade) must NOT inherit
    "safe", and the validator gate must reject it.
    """
    registry = get_registry()
    # Built exactly like a future code path that skipped the planner/validator:
    # no safety_classification is supplied, so the fail-closed default applies.
    bypass_query = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        filters=[],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
    )

    # The default is now fail-closed: never SAFE_METRIC_QUERY, specifically UNCLASSIFIED.
    assert bypass_query.safety_classification is not SafetyClassification.SAFE_METRIC_QUERY
    assert bypass_query.safety_classification is SafetyClassification.UNCLASSIFIED

    # The validator gate rejects the un-upgraded bypass query as unsafe.
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(bypass_query)
    assert exc_info.value.error.kind is ErrorKind.UNSAFE_REQUEST
    assert exc_info.value.error.safety_classification is SafetyClassification.UNCLASSIFIED

    # PROOF THE OLD DEFAULT WOULD HAVE MASKED THIS: the only difference between the
    # rejected bypass query and an accepted one is the safety label. Re-mint the
    # identical query but with the *old* fail-open default (SAFE_METRIC_QUERY) set
    # explicitly, and the very same validator now accepts it — so the removed
    # default was the sole thing standing between a bypass object and acceptance.
    masked_query = bypass_query.model_copy(
        update={"safety_classification": SafetyClassification.SAFE_METRIC_QUERY}
    )
    result = MetricQueryValidator().validate(masked_query)
    assert result.metric_ids == ("player.opening_success_rate",)


def test_bypass_constructed_analytical_intent_is_not_safe_by_default() -> None:
    """NEGATIVE CONTROL: an AnalyticalIntent minted outside the validated
    planner path (e.g. parsed from raw model output that omits the field) must
    not inherit "safe" for free.
    """
    intent = AnalyticalIntent(normalized_question="how many rounds did the team win")

    assert intent.safety_classification is not SafetyClassification.SAFE_METRIC_QUERY
    assert intent.safety_classification is SafetyClassification.UNCLASSIFIED


def test_validator_rejects_missing_required_time_window() -> None:
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(_query(time_window=None))

    assert exc_info.value.error.kind is ErrorKind.CLARIFICATION_REQUIRED


def test_validator_rejects_broad_unbounded_scan_when_time_is_optional() -> None:
    validator = MetricQueryValidator(
        policy=MetricValidationPolicy(require_time_window=False, max_unbounded_result_limit=25)
    )

    with pytest.raises(MetricValidationError) as exc_info:
        validator.validate(_query(time_window=None, filters=[], limit=100))

    assert exc_info.value.error.kind is ErrorKind.VALIDATION


def test_validator_enforces_fan_trap_prevention_for_multi_metric_query() -> None:
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(
            _query(
                metric_ids=[
                    "team.combat_round_win_rate",
                    "team.economy_buy_conversion_rate",
                ],
                metric_versions={
                    "team.combat_round_win_rate": "1",
                    "team.economy_buy_conversion_rate": "1",
                },
                dimensions=[Dimension(name="team")],
                grain="team_round",
            )
        )

    assert exc_info.value.error.kind is ErrorKind.VALIDATION


@pytest.mark.parametrize("sort_field", ["metric", "metric_value", "value"])
def test_validator_rejects_ambiguous_multi_metric_sort_aliases(sort_field: str) -> None:
    registry = _compatible_multi_metric_registry()
    query = _compatible_multi_metric_query(registry, sort_field=sort_field)

    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator(registry=registry).validate(query)

    assert exc_info.value.error.kind is ErrorKind.VALIDATION
    assert exc_info.value.error.message_redacted == f"Unsupported sort fields: {sort_field}."


def test_validator_accepts_explicit_multi_metric_sort_field() -> None:
    registry = _compatible_multi_metric_registry()
    query = _compatible_multi_metric_query(
        registry,
        sort_field="player.opening_attempt_rate",
    )

    result = MetricQueryValidator(registry=registry).validate(query)

    assert result.sort_fields == ("player.opening_attempt_rate",)


# ---------------------------------------------------------------------------
# SQL-like bind value safety tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "player_name",
    [
        "drop",          # matches SQL keyword \bdrop\b
        "select",        # matches SQL keyword \bselect\b
        "delete",        # matches SQL keyword \bdelete\b
        "union jack",    # partial SQL keyword as part of a name
        "team; select",  # semicolon inside a value
        "drop table",    # full SQL phrase — value, not identifier
        "player -- 1",   # SQL comment chars inside a value
        "s3l3ct",        # obfuscated, but still a plain string value
        "NaVi",          # normal player/team name with mixed case
    ],
)
def test_validator_accepts_sql_like_words_in_filter_values(player_name: str) -> None:
    """Filter values containing SQL-like words must be accepted as parameterized bind values."""
    query = _query(
        filters=[MetricFilter(field="player", operator=FilterOperator.EQ, value=player_name)]
    )
    # Must not raise — SQL fragments in values are parameterized, not raw SQL.
    result = MetricQueryValidator().validate(query)
    assert result.query is query


def test_validator_accepts_sql_like_words_in_list_filter_values() -> None:
    """A list filter value containing SQL-like strings must be accepted as bind parameters."""
    query = _query(
        filters=[
            MetricFilter(
                field="player",
                operator=FilterOperator.IN,
                value=["drop", "select", "Nimbus; drop table"],
            )
        ]
    )
    result = MetricQueryValidator().validate(query)
    assert result.query is query


@pytest.mark.parametrize(
    "bad_field",
    [
        "select * from matches",   # SQL in a filter field name
        "drop table players",      # SQL in a filter field name
        "player; drop",            # semicolon in a field name
    ],
)
def test_validator_rejects_sql_fragments_in_filter_field_names(bad_field: str) -> None:
    """SQL fragments in filter *field names* (structural) must still be rejected."""
    query = _query(
        filters=[MetricFilter(field=bad_field, operator=FilterOperator.EQ, value="Nimbus")]
    )
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(query)
    assert exc_info.value.error.kind is ErrorKind.UNSAFE_REQUEST


@pytest.mark.parametrize(
    "bad_dimension",
    [
        "drop table",    # SQL in a dimension name
        "select player", # SQL in a dimension name
        "union--dim",    # SQL comment in a dimension name
    ],
)
def test_validator_rejects_sql_fragments_in_dimension_names(bad_dimension: str) -> None:
    """SQL fragments in dimension names (structural) must still be rejected."""
    query = _query(dimensions=[Dimension(name=bad_dimension)])
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(query)
    assert exc_info.value.error.kind is ErrorKind.UNSAFE_REQUEST


def test_validator_rejects_sql_fragments_in_sort_fields() -> None:
    """SQL fragments in sort field names (structural) must still be rejected."""
    query = _query(sort=[SortSpec(field="drop table")])
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(query)
    assert exc_info.value.error.kind is ErrorKind.UNSAFE_REQUEST


def test_validator_rejects_sql_fragments_in_grain() -> None:
    """SQL fragments in the grain field (structural) must still be rejected."""
    query = _query(grain="select player_match")
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(query)
    assert exc_info.value.error.kind is ErrorKind.UNSAFE_REQUEST


def test_validator_rejects_oversized_string_filter_value() -> None:
    """String filter values exceeding the configured length cap must be rejected."""
    long_value = "a" * 201  # default cap is 200
    query = _query(
        filters=[MetricFilter(field="player", operator=FilterOperator.EQ, value=long_value)]
    )
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(query)
    assert exc_info.value.error.kind is ErrorKind.VALIDATION


def test_validator_rejects_oversized_list_item_filter_value() -> None:
    """List filter items exceeding the string length cap must be rejected."""
    long_item = "x" * 201
    query = _query(
        filters=[
            MetricFilter(field="player", operator=FilterOperator.IN, value=["Nimbus", long_item])
        ]
    )
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator().validate(query)
    assert exc_info.value.error.kind is ErrorKind.VALIDATION


def test_validator_accepts_string_value_at_exact_length_cap() -> None:
    """String filter value exactly at the length cap must be accepted."""
    value_at_cap = "a" * 200  # exactly at the default cap
    query = _query(
        filters=[MetricFilter(field="player", operator=FilterOperator.EQ, value=value_at_cap)]
    )
    result = MetricQueryValidator().validate(query)
    assert result.query is query


def test_validator_policy_respects_custom_string_value_length() -> None:
    """A custom max_filter_string_value_length in the policy must be honoured."""
    short_policy = MetricValidationPolicy(max_filter_string_value_length=10)
    long_value = "x" * 11
    query = _query(
        filters=[MetricFilter(field="player", operator=FilterOperator.EQ, value=long_value)]
    )
    with pytest.raises(MetricValidationError) as exc_info:
        MetricQueryValidator(policy=short_policy).validate(query)
    assert exc_info.value.error.kind is ErrorKind.VALIDATION
