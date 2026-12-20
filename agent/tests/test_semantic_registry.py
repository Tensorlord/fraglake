import pytest
from pydantic import ValidationError

from cs2_metric_contracts.contracts import ErrorKind
from cs2_semantic_registry.catalog import (
    DEFAULT_METRICS,
    DEFAULT_SEMANTIC_MODELS,
)
from cs2_semantic_registry.registry import (
    APPROVED_SOURCE_PREFIXES,
    Measure,
    MetricComposition,
    SemanticMetricRegistry,
    StagedMetricError,
    UnknownMeasureError,
    UnknownMetricError,
    UnknownSemanticModelError,
    UnsupportedDimensionError,
    get_registry,
    parse_derived_measure_refs,
)

REQUIRED_FAMILIES = {
    "player_combat",
    "opening",
    "entrying",
    "trading",
    "clutching",
    "sniping",
    "utility",
    "pistol_follow_up",
    "team_combat",
    "economy",
    "objective",
    # The Phase-1a composed player_round metrics ship under this family.
    "player_round_combat",
}

# The 13 staged composed metrics authored over the `player_round`
# semantic model (all family `player_round_combat`).
PLAYER_ROUND_COMBAT_METRIC_IDS = (
    "player.kd_ratio",
    "player.kda_ratio",
    "player.kast",
    "player.adr",
    "player.damage_per_kill",
    "player.opening_kill_share",
    "player.multikill_rate",
    "player.survival_rate",
    "player.kills",
    "player.deaths",
    "player.assists",
    "player.kd_diff",
    "player.damage_taken_per_round",
)


def test_default_registry_loads_required_families_and_metadata() -> None:
    registry = get_registry()

    assert registry.metadata.metric_count >= len(REQUIRED_FAMILIES)
    assert registry.metadata.accepted_metric_count + registry.metadata.staged_metric_count == (
        registry.metadata.metric_count
    )
    assert REQUIRED_FAMILIES.issubset(set(registry.metadata.families))
    assert registry.metadata.checksum
    assert registry.metadata.invalidation_key == (
        f"{registry.metadata.version}:{registry.metadata.checksum}"
    )

    for metric in registry.scoped_context(limit=50).metrics:
        assert metric.description
        assert metric.formula_template.template_id
        assert metric.source_view.startswith(APPROVED_SOURCE_PREFIXES)
        assert metric.allowed_dimensions
        assert metric.grain
        assert metric.caveats
        assert metric.examples


def test_approved_source_prefixes_accept_main_agent_and_reject_bogus_schema() -> None:
    """`main.agent.` joins evidence_views/gold_powerbi in
    APPROVED_SOURCE_PREFIXES, so a metric sourced from the new agent-marts
    namespace validates, while an arbitrary unapproved schema prefix is still
    rejected by the same field_validator."""
    approved = dict(DEFAULT_METRICS[0])
    approved["id"] = "player.approved_agent_prefix_probe"
    approved["name"] = "Approved agent prefix probe"
    approved["synonyms"] = ()
    approved["source_view"] = "main.agent.agent_player_round"
    registry = SemanticMetricRegistry.from_raw(
        (*DEFAULT_METRICS, approved), raw_semantic_models=DEFAULT_SEMANTIC_MODELS
    )
    probe = registry.get_metric("player.approved_agent_prefix_probe", include_staged=True)
    assert probe.source_view == "main.agent.agent_player_round"
    assert probe.source_view.startswith(APPROVED_SOURCE_PREFIXES)

    bogus = dict(DEFAULT_METRICS[0])
    bogus["id"] = "player.bogus_prefix_probe"
    bogus["name"] = "Bogus prefix probe"
    bogus["synonyms"] = ()
    bogus["source_view"] = "main.not_a_real_schema.some_view"
    with pytest.raises(ValidationError, match="approved evidence or gold PowerBI surfaces"):
        SemanticMetricRegistry.from_raw(
            (*DEFAULT_METRICS, bogus), raw_semantic_models=DEFAULT_SEMANTIC_MODELS
        )


def test_duplicate_metric_names_are_rejected() -> None:
    duplicate = dict(DEFAULT_METRICS[0])
    duplicate["id"] = "player.duplicate_combat_rating"

    with pytest.raises(ValueError, match="duplicate metric lookup key"):
        SemanticMetricRegistry.from_raw((*DEFAULT_METRICS, duplicate))


def test_lookup_supports_exact_names_synonyms_and_family_discovery() -> None:
    registry = get_registry()

    exact = registry.get_metric("Opening success rate")
    synonym = registry.get_metric("first kill success")
    family = registry.discover_family("opening")

    assert exact.id == "player.opening_success_rate"
    assert synonym.id == exact.id
    assert [metric.id for metric in family] == ["player.opening_success_rate"]


def test_staged_metrics_are_hidden_by_default_and_available_for_dev_opt_in() -> None:
    registry = get_registry()

    hidden_default = {metric.id for metric in registry.list_metrics()}
    visible_with_opt_in = {metric.id for metric in registry.list_metrics(include_staged=True)}
    staged_metric = registry.get_metric("player.combat_rating")
    # fallback_to_all=False isolates this assertion to "staged metrics
    # stay hidden by default" -- with fallback enabled the empty (staged-only)
    # scan would legitimately fall back to the full accepted catalog instead of
    # staying empty (see test_scoped_context_falls_back_to_full_catalog_on_no_matched_candidates).
    staged_context = registry.scoped_context(
        query="Explain combat rating", limit=3, fallback_to_all=False
    )
    opt_in_context = registry.scoped_context(
        query="Explain combat rating",
        limit=3,
        include_staged=True,
    )

    assert staged_metric.acceptance.status == "staged"
    assert staged_metric.acceptance.summary
    assert "player.combat_rating" not in hidden_default
    assert "player.entry_success_rate" not in hidden_default
    assert {
        "player.combat_rating",
        "player.entry_success_rate",
    } <= visible_with_opt_in
    assert staged_context.metrics == ()
    assert opt_in_context.metrics[0].id == "player.combat_rating"

    with pytest.raises(StagedMetricError):
        registry.get_metric("player.combat_rating", include_staged=False)


def test_scoped_context_falls_back_to_full_catalog_on_no_matched_candidates() -> None:
    """An empty keyword scan on a requested scope must never surface as
    zero candidates -- fallback_to_all (default True) now applies there too and
    bypasses `limit` entirely, handing the caller the full visible catalog."""
    registry = get_registry()
    accepted_metric_count = len(registry.list_metrics(include_staged=False))

    prompts = (
        "Rank players by skin value index in March 2026.",
        "Which stocks had the best revenue growth in 2026?",
        "Who is the best basketball player in 2026?",
        "Who scored the most goals in Premier League 2026?",
    )

    for prompt in prompts:
        # limit=1 proves the fallback path bypasses the candidate limit: a
        # bounded default path would cap at 1, the fallback returns the whole
        # accepted catalog instead.
        context = registry.scoped_context(query=prompt, limit=1)

        assert len(context.metrics) == accepted_metric_count
        assert context.context_hash


def test_scoped_context_no_matched_candidates_fails_closed_when_fallback_disabled() -> None:
    registry = get_registry()

    prompts = (
        "Rank players by skin value index in March 2026.",
        "Which stocks had the best revenue growth in 2026?",
        "Who is the best basketball player in 2026?",
        "Who scored the most goals in Premier League 2026?",
    )

    for prompt in prompts:
        context = registry.scoped_context(query=prompt, fallback_to_all=False)

        assert context.metrics == ()
        assert context.families == ()
        assert context.context_hash


def test_scoped_context_preserves_legitimate_match_paths() -> None:
    registry = get_registry()
    opening_metric = registry.get_metric("opening success rate")

    exact_name = registry.scoped_context(query=f"Explain {opening_metric.name}", limit=1)
    synonym = registry.scoped_context(query=f"Explain {opening_metric.synonyms[0]}", limit=1)
    family = registry.scoped_context(families=["opening"], limit=1)
    description = registry.scoped_context(query=opening_metric.description, limit=1)
    example = registry.scoped_context(query=opening_metric.examples[0].question, limit=1)

    assert exact_name.metrics[0].id == opening_metric.id
    assert synonym.metrics[0].id == opening_metric.id
    assert family.metrics[0].id == opening_metric.id
    assert description.metrics[0].id == opening_metric.id
    assert example.metrics[0].id == opening_metric.id


def test_unknown_metric_produces_typed_error() -> None:
    registry = get_registry()

    with pytest.raises(UnknownMetricError) as exc_info:
        registry.get_metric("dragon control score")

    assert exc_info.value.error.kind is ErrorKind.UNSUPPORTED_METRIC


def test_unsupported_dimensions_produce_typed_error() -> None:
    registry = get_registry()

    with pytest.raises(UnsupportedDimensionError) as exc_info:
        registry.require_dimensions("utility flash impact", ["player", "weapon_skin"])

    assert exc_info.value.error.kind is ErrorKind.UNSUPPORTED_DIMENSION
    assert exc_info.value.dimensions == ("weapon_skin",)


def test_caveats_are_exposed_in_metric_and_scoped_context() -> None:
    registry = get_registry()

    metric = registry.get_metric("clutch win rate")
    context = registry.scoped_context(query="Explain clutch win rate", limit=3)

    assert metric.caveats
    assert context.metrics[0].id == "player.clutch_win_rate"
    assert context.metrics[0].caveats == metric.caveats
    assert context.context_hash


def test_scoped_context_can_match_utility_flash_impact_probe() -> None:
    registry = get_registry()

    context = registry.scoped_context(query="Explain utility flash impact", limit=1)

    assert context.metrics[0].id == "player.utility_flash_impact"
    assert context.families == ("utility",)


def test_objective_metric_registry_contract_covers_round_team_semantics_and_examples() -> None:
    registry = get_registry()

    metric = registry.get_metric("retake conversion")
    examples_by_question = {example.question: example for example in metric.examples}

    assert metric.id == "team.objective_conversion_rate"
    assert "plant attempts" in metric.description
    assert "defuse attempts" in metric.description
    assert "retake opportunities" in metric.description
    assert metric.allowed_dimensions == (
        "team",
        "opponent",
        "map",
        "side",
        "site",
        "objective_type",
        "match",
        "date",
    )
    assert metric.allowed_filters == (
        "date",
        "map",
        "team",
        "opponent",
        "side",
        "site",
        "objective_type",
        "min_objective_opportunities",
    )
    assert any("successful plant" in caveat for caveat in metric.caveats)
    assert any("round-team context" in caveat for caveat in metric.caveats)
    assert examples_by_question[
        "Which teams converted retake opportunities best on Inferno B?"
    ].dimensions == ("team", "map", "site", "objective_type")
    assert examples_by_question[
        "Which teams converted retake opportunities best on Inferno B?"
    ].filters == (
        "map = Inferno",
        "site = B",
        "objective_type = retake",
        "min_objective_opportunities >= 10",
    )
    assert examples_by_question[
        "Compare plant conversion for teams on T side against Spirit."
    ].dimensions == ("team", "opponent", "side")
    assert examples_by_question[
        "Compare plant conversion for teams on T side against Spirit."
    ].filters == (
        "objective_type = plant",
        "side = T",
        "opponent = Spirit",
        "min_objective_opportunities >= 10",
    )


def test_scoped_context_can_fail_closed_without_fallback_to_all_metrics() -> None:
    registry = get_registry()

    context = registry.scoped_context(
        query="cafeteria satisfaction survey trends",
        limit=5,
        fallback_to_all=False,
    )

    assert context.metrics == ()
    assert context.families == ()


# ===========================================================================
# Semantic model / measure / composition schema + gates
#
# All new machinery is proven with IN-TEST fixtures (a minimal player_round-like
# model + composed metrics), never with production DEFAULT_METRICS / models
# (which stay empty in Phase-1a).  Each malformed composition has its own
# dedicated test asserting on the SPECIFIC gate message so a PASS proves the
# intended gate fired, not an incidental import/typo error.
# ===========================================================================


def _player_round_model(
    model_id: str = "player_round",
    *,
    extra_measures: tuple[dict[str, object], ...] = (),
) -> dict[str, object]:
    """A minimal player_round-like semantic model dict for gate tests."""
    base_measures: tuple[dict[str, object], ...] = (
        {"id": "kills", "name": "Kills", "agg": "sum", "expr": "kills", "additive": True},
        {"id": "deaths", "name": "Deaths", "agg": "sum", "expr": "deaths", "additive": True},
        {"id": "assists", "name": "Assists", "agg": "sum", "expr": "assists", "additive": True},
        {
            "id": "damage_dealt",
            "name": "Damage dealt",
            "agg": "sum",
            "expr": "damage_dealt",
            "additive": True,
        },
        {
            "id": "opening_kills",
            "name": "Opening kills",
            "agg": "sum",
            "expr": "opening_kill",
            "additive": True,
        },
        {"id": "rounds", "name": "Rounds", "agg": "count", "expr": "1", "additive": True},
    )
    return {
        "id": model_id,
        "source_view": "main.evidence_views.v_player_round_combat",
        "grain": ("match_key", "map_partition", "round_num", "player_steam_id"),
        "dimensions": {
            "player": "player_name",
            "team": "team_name",
            "side": "player_side",
            "date": "match_date",
            "map": "map_name",
        },
        "allowed_filters": ("date", "map", "team", "player", "side", "min_rounds"),
        "measures": base_measures + extra_measures,
    }


def _composed_metric(
    metric_id: str,
    *,
    composition: dict[str, object],
    allowed_dimensions: tuple[str, ...] = ("player", "team"),
) -> dict[str, object]:
    """A fully valid composed MetricDefinition dict with the given composition."""
    leaf = metric_id.split(".")[-1]
    return {
        "id": metric_id,
        "name": metric_id,
        "version": "1",
        "family": "player_round_combat",
        "description": f"Composed metric {metric_id} for registry gate tests.",
        "formula_template": {
            "template_id": f"player_{leaf}",
            "version": "1",
            "description": "Composed metric stub template.",
        },
        "acceptance": {
            "status": "staged",
            "summary": f"Staged composed metric {metric_id} for tests.",
            "evidence": (f"In-test fixture for {metric_id}.",),
        },
        "source_view": "main.evidence_views.v_player_round_combat",
        "allowed_dimensions": allowed_dimensions,
        "allowed_filters": ("date", "map", "team", "player"),
        "grain": "player_round",
        "caveats": (f"Composed test metric {metric_id}.",),
        "examples": (
            {"question": f"What is {metric_id}?", "dimensions": ("player",), "filters": ()},
        ),
        "synonyms": (),
        "composition": composition,
    }


def test_valid_compositions_validate_and_are_retrievable() -> None:
    model = _player_round_model()
    simple = _composed_metric(
        "player.kills",
        composition={
            "metric_type": "simple",
            "semantic_model": "player_round",
            "measure": "kills",
        },
    )
    ratio = _composed_metric(
        "player.kd_ratio",
        composition={
            "metric_type": "ratio",
            "semantic_model": "player_round",
            "numerator": "kills",
            "denominator": "deaths",
        },
    )
    derived = _composed_metric(
        "player.kd_diff",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "kills - deaths",
        },
    )
    derived_nullif = _composed_metric(
        "player.kd_ratio_safe",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "kills / NULLIF(deaths, 0)",
        },
    )

    registry = SemanticMetricRegistry.from_raw(
        (simple, ratio, derived, derived_nullif), raw_semantic_models=(model,)
    )

    # Model + measure indexing / getters (M3).
    assert registry.semantic_model_count == 1
    assert registry.get_semantic_model("player_round").id == "player_round"
    assert registry.list_semantic_models()[0].source_view == (
        "main.evidence_views.v_player_round_combat"
    )
    assert registry.get_measure("kills").agg == "sum"
    assert registry.get_measure("rounds").expr == "1"
    assert tuple(m.id for m in registry.measures_for_model("player_round"))[-1] == "rounds"

    # Composed metrics validate + are retrievable with composition intact.
    assert registry.metadata.metric_count == 4
    ratio_metric = registry.get_metric("player.kd_ratio")
    assert ratio_metric.composition is not None
    assert ratio_metric.composition.metric_type == "ratio"
    assert ratio_metric.composition.numerator == "kills"
    assert ratio_metric.composition.denominator == "deaths"
    diff_metric = registry.get_metric("player.kd_diff")
    assert diff_metric.composition is not None
    assert diff_metric.composition.expression == "kills - deaths"
    # formula_template stays REQUIRED on composed metrics (C4).
    assert registry.get_metric("player.kills").formula_template.template_id == "player_kills"


def test_default_registry_ships_player_round_model_and_composed_metrics() -> None:
    """Composed metrics and their R1 graduation (formerly the empty-registry guard).

    Phase-1a authored the FIRST real semantic-layer content: the ``player_round``
    model + 13 composed metrics under family ``player_round_combat``. The count
    change (11 -> 24 metrics, 0 -> 1 model) was the INTENDED outcome of that task;
    the accepted count was unchanged at first because every new metric shipped
    STAGED. Phase-1b then added a 14th composed metric,
    ``player.avg_flash_duration`` (24 -> 25 metrics), also staged. The R1
    graduation later flipped all 14 player_round_combat metrics staged ->
    accepted under the R1 gate (mocked eval/golden coverage + dual-dialect
    compiled-SQL parity), so the metric_count stays 25 but the accepted/staged
    split moves from 9/16 to 23/2 (the 2 remaining staged are legacy metrics on
    other views: player.combat_rating and player.entry_success_rate). A later change
    then added a SECOND semantic model (``team_map``, over the new
    ``agent_team_map`` outcome mart) + 6 new team.* metrics (2 accepted:
    team.maps_played, team.map_win_rate; 4 staged: team.round_win_rate_per_map,
    team.first_half_win_rate, team.second_half_win_rate,
    team.pistol_round_win_rate), so metric_count rises 25 -> 31 and the
    accepted/staged split moves from 23/2 to 25/6.
    """
    registry = get_registry()

    # Two semantic models now ship and are retrievable.
    assert registry.semantic_model_count == 2
    assert registry.list_semantic_models()[0].id == "player_round"
    model = registry.get_semantic_model("player_round")
    assert model.source_view == "main.agent.agent_player_round"
    assert model.grain == ("match_key", "map_partition", "round_num", "player_steam_id")
    # buy_type is intentionally absent (C8 MNAR exclusion).
    assert "buy_type" not in model.dimensions
    # The round-count measure is the COUNT(*) primitive.
    assert registry.get_measure("rounds").agg == "count"
    assert registry.get_measure("rounds").expr == "1"

    # The second semantic model: team_map, over the agent_team_map
    # outcome mart.
    team_map_model = registry.get_semantic_model("team_map")
    assert team_map_model.source_view == "main.agent.agent_team_map"
    assert team_map_model.grain == ("match_key", "map_partition", "team_identity_key")
    assert registry.get_measure("maps_decided").agg == "sum"

    # 11 legacy + 13 Phase-1a composed + 1 Phase-1b flash = 25 metrics. The R1
    # graduation moved all 14 player_round_combat metrics to accepted, so accepted rises
    # from 9 -> 23 and staged drops from 16 -> 2 (the 2 remaining staged legacy
    # metrics are player.combat_rating and player.entry_success_rate). The team_map
    # model added 6 team_map metrics (2 accepted, 4 staged) -> 25 -> 31 metrics, 23/2
    # -> 25/6 accepted/staged. The opponent-tier bridge added 1 new staged metric
    # (team.map_win_rate_vs_tier) -> 31 -> 32 metrics, 25/7 accepted/staged.
    # In parallel on main, the ordered-window primitive added 1 staged metric
    # (player.form_last_5) and the dispersion primitive added 3 more
    # (player.adr_consistency / player.kd_volatility / player.adr_cv); accepted was
    # unaffected by both. The integration merge is the union of these two disjoint
    # additions -> 36 metrics, 25 accepted / 11 staged.
    assert registry.metadata.metric_count == len(DEFAULT_METRICS) == 36
    assert registry.metadata.accepted_metric_count == 25
    assert registry.metadata.staged_metric_count == 11
    assert "player_round_combat" in registry.metadata.families
    assert "team_map_outcome" in registry.metadata.families

    # The two additive flash-duration measures are indexed on the
    # player_round model, and player.avg_flash_duration composes them as a ratio.
    assert registry.get_measure("enemy_flashes").agg == "sum"
    assert registry.get_measure("enemy_flashes").additive is True
    assert registry.get_measure("enemy_flash_duration_seconds").agg == "sum"
    assert registry.get_measure("enemy_flash_duration_seconds").additive is True
    # avg_flash_duration graduated staged -> accepted under the R1 gate.
    flash = registry.get_metric("player.avg_flash_duration")
    assert flash.family == "player_round_combat"
    assert flash.grain == "player_round"
    assert flash.acceptance.status == "accepted"
    assert flash.composition is not None
    assert flash.composition.metric_type == "ratio"
    assert (flash.composition.numerator, flash.composition.denominator) == (
        "enemy_flash_duration_seconds",
        "enemy_flashes",
    )

    # Every composed metric is present, ACCEPTED (visible without
    # include_staged=True), and carries a real composition over the player_round
    # model with the shared player_* template prefix.
    for metric_id in PLAYER_ROUND_COMBAT_METRIC_IDS:
        metric = registry.get_metric(metric_id)
        assert metric.family == "player_round_combat"
        assert metric.grain == "player_round"
        assert metric.source_view == "main.agent.agent_player_round"
        assert metric.acceptance.status == "accepted"
        assert metric.composition is not None
        assert metric.composition.semantic_model == "player_round"
        assert metric.formula_template.template_id.split("_", maxsplit=1)[0] == "player"

    # The legacy metrics keep composition=None (additive migration).
    legacy = registry.get_metric("player.opening_success_rate", include_staged=True)
    assert legacy.composition is None


def test_shipped_player_round_compositions_have_expected_shapes() -> None:
    """The composition of each shipped metric matches the plan (simple/ratio/derived)."""
    registry = get_registry()

    kd_ratio = registry.get_metric("player.kd_ratio", include_staged=True).composition
    assert kd_ratio is not None
    assert kd_ratio.metric_type == "ratio"
    assert (kd_ratio.numerator, kd_ratio.denominator) == ("kills", "deaths")

    kast = registry.get_metric("player.kast", include_staged=True).composition
    assert kast is not None and (kast.numerator, kast.denominator) == ("kast_rounds", "rounds")

    adr = registry.get_metric("player.adr", include_staged=True).composition
    assert adr is not None and (adr.numerator, adr.denominator) == ("damage_dealt", "rounds")

    kda = registry.get_metric("player.kda_ratio", include_staged=True).composition
    assert kda is not None
    assert kda.metric_type == "derived"
    assert kda.expression == "(kills + assists) / NULLIF(deaths, 0)"

    kd_diff = registry.get_metric("player.kd_diff", include_staged=True).composition
    assert kd_diff is not None
    assert kd_diff.metric_type == "derived"
    assert kd_diff.expression == "kills - deaths"

    kills = registry.get_metric("player.kills", include_staged=True).composition
    assert kills is not None and kills.metric_type == "simple" and kills.measure == "kills"


def test_player_round_synonyms_route_abbreviations() -> None:
    """[C6] K/D, KAST, ADR, K-D diff route to the intended metrics (dev opt-in)."""
    registry = get_registry()

    def _resolves(query: str) -> str:
        return registry.get_metric(query, include_staged=True).id

    assert _resolves("k/d") == "player.kd_ratio"
    assert _resolves("kast") == "player.kast"  # exact metric name
    assert _resolves("adr") == "player.adr"  # exact metric name
    assert _resolves("k-d diff") == "player.kd_diff"
    assert _resolves("kda") == "player.kda_ratio"


def test_player_round_synonyms_never_carry_a_weapon_term() -> None:
    """[C6 negative control] The refusal-safety deliverable
    is that NO player_round metric advertises a weapon-attributed synonym, so a
    weapon-sliced phrasing can never route to a broad damage/kill metric by an
    approved synonym. (End-selection refusal for weapon queries is the eval gate's
    job, M1, out of scope here; the retrieval scorer legitimately surfaces broad
    candidates for the LLM to reject.)"""
    registry = get_registry()
    weapon_terms = (
        "molotov",
        "incendiary",
        "grenade",
        "flash",
        "smoke",
        "awp",
        "rifle",
        "deagle",
        "weapon",
    )
    for metric_id in PLAYER_ROUND_COMBAT_METRIC_IDS:
        metric = registry.get_metric(metric_id, include_staged=True)
        for synonym in metric.synonyms:
            lowered = synonym.lower()
            assert not any(term in lowered for term in weapon_terms), (metric_id, synonym)


def test_incendiary_damage_prompt_does_not_retrieve_broad_damage_metrics() -> None:
    """[C6 / eval-009 negative control] The documented negative-control prompt
    ("average damage by incendiary grenade") must NOT retrieve the broad ADR /
    damage_* metrics: the damage descriptions avoid the word "average" and carry no
    weapon synonym, so the prompt shares at most the single token "damage" (below
    the 2-token match threshold)."""
    registry = get_registry()
    weapon_metric_ids = {
        "player.adr",
        "player.damage_per_kill",
        "player.damage_taken_per_round",
    }
    # fallback_to_all=False isolates this to the keyword-scoring
    # layer -- the empty scan would otherwise fall back to the full catalog
    # (which trivially includes the weapon metrics), masking this negative
    # control.
    context = registry.scoped_context(
        query="What is the average damage by incendiary grenade?",
        include_staged=True,
        limit=10,
        fallback_to_all=False,
    )
    matched = {metric.id for metric in context.metrics}
    assert matched.isdisjoint(weapon_metric_ids), matched


def test_player_round_metrics_carry_weapon_scope_caveat() -> None:
    """[C6] The damage/kill metrics document the weapon-out-of-scope boundary."""
    registry = get_registry()
    for metric_id in ("player.adr", "player.damage_per_kill"):
        metric = registry.get_metric(metric_id, include_staged=True)
        assert any("weapon" in caveat.lower() for caveat in metric.caveats)


def test_unknown_semantic_model_and_measure_getters_raise() -> None:
    registry = SemanticMetricRegistry.from_raw(
        (
            _composed_metric(
                "player.kills",
                composition={
                    "metric_type": "simple",
                    "semantic_model": "player_round",
                    "measure": "kills",
                },
            ),
        ),
        raw_semantic_models=(_player_round_model(),),
    )

    with pytest.raises(UnknownSemanticModelError):
        registry.get_semantic_model("nonexistent_model")
    with pytest.raises(UnknownMeasureError):
        registry.get_measure("nonexistent_measure")


# --- AC4(a): additivity gate ------------------------------------------------


def test_gate_a_rejects_non_additive_measure_in_composition() -> None:
    model = _player_round_model(
        extra_measures=(
            {
                "id": "flash_duration_avg",
                "name": "Avg flash duration",
                "agg": "sum",
                "expr": "flash_duration_avg",
                "additive": False,
                "non_additive_reason": "pre-averaged column is not summable across rounds",
            },
        )
    )
    bad = _composed_metric(
        "player.bad_additive",
        composition={
            "metric_type": "simple",
            "semantic_model": "player_round",
            "measure": "flash_duration_avg",
        },
    )

    with pytest.raises(ValueError, match="non-additive measure"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


# --- AC4(b): single-model / spanning gate -----------------------------------


def test_gate_b_rejects_composition_spanning_multiple_models() -> None:
    player_round = _player_round_model("player_round")
    team_round: dict[str, object] = {
        "id": "team_round",
        "source_view": "main.evidence_views.v_team_round_combat",
        "grain": ("match_key", "map_partition", "round_num", "team"),
        "dimensions": {"team": "team_name"},
        "allowed_filters": ("team",),
        "measures": (
            {
                "id": "rounds_won",
                "name": "Rounds won",
                "agg": "sum",
                "expr": "rounds_won",
                "additive": True,
            },
        ),
    }
    # kills belongs to player_round; rounds_won belongs to team_round.
    bad = _composed_metric(
        "player.cross_model",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "kills - rounds_won",
        },
    )

    with pytest.raises(ValueError, match="spanning multiple semantic models"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(player_round, team_round))


# --- AC4(c): whitelisted-operator gate --------------------------------------


def test_gate_c_rejects_non_whitelisted_operator_in_derived_expression() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_op",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "kills % deaths",
        },
    )

    with pytest.raises(ValueError, match="non-whitelisted operator"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_gate_c_rejects_non_whitelisted_function_in_derived_expression() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_func",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "abs(kills)",
        },
    )

    with pytest.raises(ValueError, match="non-whitelisted operator"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


# --- AC4(d): unknown measure / unknown dimension gate -----------------------


def test_gate_d_rejects_unknown_measure_reference() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_measure",
        composition={
            "metric_type": "simple",
            "semantic_model": "player_round",
            "measure": "nonexistent_measure",
        },
    )

    with pytest.raises(ValueError, match="unknown measure"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_gate_d_rejects_unknown_dimension_reference() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_dimension",
        composition={
            "metric_type": "simple",
            "semantic_model": "player_round",
            "measure": "kills",
        },
        allowed_dimensions=("player", "weapon"),  # weapon is not defined on the model
    )

    with pytest.raises(ValueError, match="not defined on semantic model"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_gate_rejects_unknown_semantic_model_reference() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_model",
        composition={
            "metric_type": "simple",
            "semantic_model": "ghost_model",
            "measure": "kills",
        },
    )

    with pytest.raises(ValueError, match="unknown semantic model"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_registry_rejects_duplicate_measure_ids_across_models() -> None:
    model_a = _player_round_model("model_a")
    model_b = _player_round_model("model_b")  # shares measure ids (kills, ...)

    with pytest.raises(ValueError, match="duplicate measure id"):
        SemanticMetricRegistry.from_raw((), raw_semantic_models=(model_a, model_b))


# --- pure tokenizer + schema-shape validators -------------------------------


def test_parse_derived_measure_refs_extracts_ids_and_allows_nullif() -> None:
    assert parse_derived_measure_refs("player.demo", "kills / NULLIF(deaths, 0)") == (
        "kills",
        "deaths",
    )
    assert parse_derived_measure_refs("player.demo", "damage_dealt - grenade_damage") == (
        "damage_dealt",
        "grenade_damage",
    )


def test_parse_derived_measure_refs_rejects_unknown_symbol() -> None:
    with pytest.raises(ValueError, match="non-whitelisted operator"):
        parse_derived_measure_refs("player.demo", "kills ^ deaths")


def test_measure_requires_reason_when_non_additive() -> None:
    with pytest.raises(ValidationError, match="non_additive_reason"):
        Measure(id="x", name="X", agg="sum", expr="x", additive=False)


def test_measure_expr_rejects_raw_sql_fragment() -> None:
    with pytest.raises(ValidationError, match="physical column identifier"):
        Measure(id="x", name="X", agg="sum", expr="kills + deaths", additive=True)


def test_measure_accepts_literal_one_and_plain_column() -> None:
    assert Measure(id="r", name="R", agg="count", expr="1", additive=True).expr == "1"
    assert Measure(id="k", name="K", agg="sum", expr="kills", additive=True).expr == "kills"


def test_composition_shape_rejects_ratio_without_denominator() -> None:
    with pytest.raises(ValidationError, match=r"numerator.*denominator"):
        MetricComposition(
            metric_type="ratio", semantic_model="player_round", numerator="kills"
        )


def test_composition_shape_rejects_simple_with_expression() -> None:
    with pytest.raises(ValidationError, match="must not set"):
        MetricComposition(
            metric_type="simple",
            semantic_model="player_round",
            measure="kills",
            expression="kills - deaths",
        )


# --- Derived-expression hardening ------------------
# The single-char lexer waves through adjacent-character sequences even though
# no foreign token appears; these load-time gates reject them explicitly.


def test_gate_c_rejects_sql_comment_markers_in_derived_expression() -> None:
    model = _player_round_model()
    for expr in ("kills -- deaths", "kills /* deaths */ assists"):
        bad = _composed_metric(
            "player.bad_comment",
            composition={
                "metric_type": "derived",
                "semantic_model": "player_round",
                "expression": expr,
            },
        )
        with pytest.raises(ValueError, match="comment markers"):
            SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_gate_c_rejects_double_star_operator_in_derived_expression() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_star",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "kills ** deaths",
        },
    )
    with pytest.raises(ValueError, match="double-star"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_gate_c_rejects_unbalanced_parentheses_in_derived_expression() -> None:
    model = _player_round_model()
    for expr in ("(kills + deaths", "kills + deaths)"):
        bad = _composed_metric(
            "player.bad_paren",
            composition={
                "metric_type": "derived",
                "semantic_model": "player_round",
                "expression": expr,
            },
        )
        with pytest.raises(ValueError, match="unbalanced parentheses"):
            SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_gate_c_rejects_zero_reference_derived_expression() -> None:
    model = _player_round_model()
    bad = _composed_metric(
        "player.bad_zero_ref",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "1 + 1",
        },
    )
    with pytest.raises(ValueError, match="at least one measure"):
        SemanticMetricRegistry.from_raw((bad,), raw_semantic_models=(model,))


def test_valid_parenthesized_derived_composition_still_loads() -> None:
    model = _player_round_model()
    good = _composed_metric(
        "player.paren_ok",
        composition={
            "metric_type": "derived",
            "semantic_model": "player_round",
            "expression": "(kills + assists) / rounds",
        },
    )

    registry = SemanticMetricRegistry.from_raw((good,), raw_semantic_models=(model,))

    metric = registry.get_metric("player.paren_ok")
    assert metric.composition is not None
    assert metric.composition.expression == "(kills + assists) / rounds"


def test_parse_derived_measure_refs_positive_controls_after_hardening() -> None:
    assert parse_derived_measure_refs("m", "NULLIF(kills, 0)") == ("kills",)
    assert parse_derived_measure_refs("m", "kills - deaths") == ("kills", "deaths")
    assert parse_derived_measure_refs("m", "(sum_kills + sum_assists) / round_count") == (
        "sum_kills",
        "sum_assists",
        "round_count",
    )
    # Only ADJACENT dashes are a comment marker; separated subtraction is fine.
    assert parse_derived_measure_refs("m", "a - b") == ("a", "b")
