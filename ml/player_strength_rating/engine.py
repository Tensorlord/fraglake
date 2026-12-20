from __future__ import annotations

import dataclasses
import math
from dataclasses import dataclass
from typing import Any, Mapping, Optional, Sequence

import numpy as np
import pandas as pd

from .config import PlayerStrengthConfig, load_player_strength_config


@dataclass(frozen=True)
class ComponentRatingState:
    """Immutable per-component Kalman state for a single player.

    Replaces the former ``dict[str, Any]`` state carrier with typo-safe
    attribute access. Field types mirror the exact values the old dict held:
    ``mu``/``sigma`` are floats, ``history_depth`` is an int, ``observation_count``
    is a float (seeded at ``0.0`` and accumulated via float arithmetic), and the
    time fields are ``Optional`` timestamps that must round-trip ``None``.
    Updated exclusively via :func:`dataclasses.replace`; no float op changes."""

    mu: float
    sigma: float
    history_depth: int
    observation_count: float
    last_state_time: Optional[pd.Timestamp]
    last_update_time: Optional[pd.Timestamp]


REQUIRED_SCORED_OBSERVATION_COLUMNS = frozenset(("component", "match_datetime", "metric_id", "player_steam_id"))
REQUIRED_COMPONENT_OBSERVATION_COLUMNS = frozenset(
    ("component", "component_observation_variance_z", "component_observation_z", "component_observed", "match_datetime", "player_steam_id")
)

SNAPSHOT_METADATA_COLUMNS: tuple[str, ...] = (
    "match_id",
    "map_partition",
    "match_key",
    "match_date",
    "match_datetime",
    "map_name",
    "event_key",
    "event_name",
    "player_steam_id",
    "player_hltv_id",
    "player_canonical_name",
    "player_identity_status",
    "player_name",
    "observation_context",
    "side_context",
    "player_team_hltv_id",
    "player_team_name",
    "opponent_team_hltv_id",
    "opponent_team_name",
)
SNAPSHOT_SORT_COLUMNS: tuple[str, ...] = ("match_datetime", "match_key", "map_partition", "match_id")
# Columns that are NOT stable across the maps of a single (player, match) and must
# therefore be excluded from the per-match snapshot key. Beyond the map identifiers,
# the player's display name, resolved identity, and team columns can flicker map-to-map
# (raw name spelling variants, NULL<->value identity/team resolution). If any of these
# stays in the key, one physical match splits into multiple snapshots and the engine
# double-counts it (inflating history_depth). player_steam_id is the invariant player
# identity, so grouping keys strictly on it; the excluded columns are still carried as
# display metadata via _build_snapshot_metadata (first-map value).
UPDATE_SNAPSHOT_MUTABLE_METADATA_COLUMNS: frozenset[str] = frozenset((
    "map_partition",
    "map_name",
    "player_hltv_id",
    "player_canonical_name",
    "player_identity_status",
    "player_name",
    "player_team_hltv_id",
    "player_team_name",
    "opponent_team_hltv_id",
    "opponent_team_name",
))
UPDATE_SNAPSHOT_KEY_COLUMNS: tuple[str, ...] = tuple(
    column for column in SNAPSHOT_METADATA_COLUMNS if column not in UPDATE_SNAPSHOT_MUTABLE_METADATA_COLUMNS
)
COMPONENT_OBSERVATION_OUTPUT_COLUMNS: tuple[str, ...] = (
    "rating_version",
    "config_hash",
    *SNAPSHOT_METADATA_COLUMNS,
    "component",
    "component_include_in_overall",
    "component_overall_weight",
    "configured_metric_ids",
    "configured_metric_weights",
    "present_metric_ids",
    "observed_metric_ids",
    "skipped_metric_ids",
    "metric_availability",
    "metric_z_scores",
    "metric_effective_ns",
    "expected_model_versions",
    "expected_model_config_hashes",
    "component_observed",
    "component_observation_z",
    "component_observation_variance_z",
    "component_opportunity_sum",
    "observed_metric_weight_total",
    "observed_metric_count",
    "skipped_metric_count",
    "source_row_count",
    "component_skip_reason",
)
RATING_HISTORY_OUTPUT_COLUMNS: tuple[str, ...] = (
    "rating_version",
    "config_hash",
    *SNAPSHOT_METADATA_COLUMNS,
    "source_map_partitions",
    "source_map_names",
    "source_map_count",
    "source_snapshot_row_count",
    "component",
    "component_include_in_overall",
    "component_overall_weight",
    "component_observed",
    "component_skip_reason",
    "component_observation_z",
    "component_observation_variance_z",
    "observation_mu",
    "observation_variance",
    "prior_mu",
    "prior_sigma",
    "prior_var",
    "k_gain",
    "mu",
    "sigma",
    "posterior_var",
    "dashboard_rating",
    "dashboard_uncertainty",
    "conservative_rating",
    "history_depth",
    "observation_count",
    "days_since_update",
    "is_provisional",
    "provisional_by_matches",
    "provisional_by_observations",
    "provisional_by_staleness",
    "last_update_match_datetime",
    "configured_metric_ids",
    "configured_metric_weights",
    "present_metric_ids",
    "observed_metric_ids",
    "skipped_metric_ids",
    "metric_availability",
    "metric_z_scores",
    "metric_effective_ns",
    "expected_model_versions",
    "expected_model_config_hashes",
    "component_opportunity_sum",
    "observed_metric_weight_total",
    "observed_metric_count",
    "skipped_metric_count",
    "source_row_count",
)


def aggregate_component_observations(
    scored_observations: pd.DataFrame | Sequence[Mapping[str, Any]],
    *,
    rating_config: PlayerStrengthConfig | None = None,
) -> pd.DataFrame:
    """Thin orchestrator: threads the same ``ordered`` frame through named stages in
    the exact original execution order. Each stage mutates and returns the frame it
    is given (stages are NOT pure); no per-stage copy is introduced. Structural only —
    the array math is unchanged and the output is bit-identical to the pre-decomposition
    implementation."""
    rating_cfg = rating_config or load_player_strength_config()
    frame = pd.DataFrame(scored_observations).copy()
    if frame.empty:
        return _empty_component_observations_frame()
    _validate_required_columns(frame, required=REQUIRED_SCORED_OBSERVATION_COLUMNS, object_name="scored observations")
    _validate_rating_context(frame, rating_cfg=rating_cfg)

    # Stage 1: column defaults + match_datetime coercion.
    frame = _prepare_scored_frame(frame)

    enabled_components = {
        component_id: component
        for component_id, component in rating_cfg.components.items()
        if component.enabled
    }
    grouping_columns = [column for column in SNAPSHOT_METADATA_COLUMNS if column in frame.columns] + ["component"]
    # Record which grouping columns are object-dtype in the INPUT frame so we can repair NaN→None
    # in the result frame.  groupby reset_index coerces None in object columns to float NaN;
    # the old pd.DataFrame(rows) path kept them as None (object dtype).
    _object_grouping_cols = frozenset(
        col for col in grouping_columns
        if col != "component" and col in frame.columns and frame[col].dtype == np.dtype("object")
    )
    ordered = frame.sort_values(grouping_columns + ["metric_id"], kind="stable")

    # Stage 2: up-front raise-only validations (no frame mutation).
    _validate_scored_observations(ordered, enabled_components=enabled_components, grouping_columns=grouping_columns)

    # Stage 3: per-component config lookup dicts + global metric_id-uniqueness guard.
    config_lookups = _build_component_config_lookups(enabled_components)

    # Stage 4: per-row scalar contributions (mutates + returns the same ordered frame).
    ordered = _compute_row_contributions(
        ordered,
        rating_cfg=rating_cfg,
        weight_dict=config_lookups["weight_dict"],
        min_opp_dict=config_lookups["min_opp_dict"],
    )

    # Stage 5: numeric aggregation via np.add.at (+ expected-model tuple pass).
    agg_numeric, agg_model, grp_index_frame, group_starts_arr, n_groups = _aggregate_group_numerics(
        ordered, grouping_columns=grouping_columns
    )

    # Stage 6: per-group diagnostic tuple assembly.
    agg_tuples = _build_diagnostic_tuples(
        ordered,
        enabled_components=enabled_components,
        grouping_columns=grouping_columns,
        grp_index_frame=grp_index_frame,
        group_starts_arr=group_starts_arr,
        n_groups=n_groups,
    )

    # Stage 7: derived scalars, dtype normalization, final sort + reindex.
    return _assemble_and_normalize(
        agg_numeric,
        agg_model,
        agg_tuples,
        config_lookups=config_lookups,
        rating_cfg=rating_cfg,
        object_grouping_cols=_object_grouping_cols,
    )


def _prepare_scored_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Stage 1: coerce match_datetime and fill in optional-column defaults. Mutates and
    returns the same frame."""
    frame["match_datetime"] = pd.to_datetime(frame["match_datetime"], utc=True, errors="raise")
    if "effective_n" not in frame.columns:
        frame["effective_n"] = np.nan
    if "opportunities" not in frame.columns:
        frame["opportunities"] = np.nan
    if "is_observed" not in frame.columns:
        frame["is_observed"] = False
    if "availability_reason" not in frame.columns:
        frame["availability_reason"] = pd.Series(dtype="object")
    if "expected_model_version" not in frame.columns:
        frame["expected_model_version"] = pd.Series(dtype="object")
    if "expected_model_config_hash" not in frame.columns:
        frame["expected_model_config_hash"] = pd.Series(dtype="object")
    return frame


def _validate_scored_observations(
    ordered: pd.DataFrame,
    *,
    enabled_components: dict[str, Any],
    grouping_columns: list[str],
) -> None:
    """Stage 2: up-front vectorized validations (replicate per-group checks). Raise-only —
    does not mutate ordered."""
    unique_components = ordered["component"].dropna().astype(str).unique()
    for comp_id in unique_components:
        if comp_id not in enabled_components:
            raise ValueError(f"Unknown or disabled component '{comp_id}' encountered in scored observations.")

    # Duplicate-row guard: each (group_key + metric_id) must appear at most once
    dup_check_cols = grouping_columns + ["metric_id"]
    dup_sizes = ordered.groupby(dup_check_cols, sort=True, dropna=False).size()
    if dup_sizes.max() > 1:
        dup_idx = dup_sizes[dup_sizes > 1].index[0]
        # Recover component_id and metric_id from the index
        comp_pos = dup_check_cols.index("component")
        metric_pos = dup_check_cols.index("metric_id")
        dup_comp = dup_idx[comp_pos]
        dup_metric = dup_idx[metric_pos]
        count = int(dup_sizes.max())
        raise ValueError(
            "Expected exactly one scored observation row per "
            f"snapshot/component/metric; got {count} for component '{dup_comp}' metric '{dup_metric}'."
        )

    # Unexpected metric_ids per component
    for comp_id in unique_components:
        comp_cfg = enabled_components[comp_id]
        enabled_metric_ids = {m.metric_id for m in comp_cfg.enabled_metrics()}
        comp_metric_ids = set(ordered.loc[ordered["component"].astype(str) == comp_id, "metric_id"].dropna().astype(str).unique())
        unexpected = sorted(comp_metric_ids - enabled_metric_ids)
        if unexpected:
            raise ValueError(f"Component '{comp_id}' received unexpected metric ids: {unexpected}")


def _build_component_config_lookups(enabled_components: dict[str, Any]) -> dict[str, dict]:
    """Stage 3: build the six per-component config lookup dicts and enforce the global
    metric_id-uniqueness guard. Depends only on enabled_components (not on ordered)."""
    weight_dict: dict[str, float] = {}
    min_opp_dict: dict[str, float] = {}
    comp_include_dict: dict[str, bool] = {}
    comp_overall_weight_dict: dict[str, float] = {}
    comp_configured_metric_ids_dict: dict[str, tuple] = {}
    comp_configured_metric_weights_dict: dict[str, tuple] = {}

    # Guard: metric_ids must be globally unique across components so the global dicts keyed by
    # metric_id are collision-free.  If a future config reuses a metric_id across components
    # this will raise a clear error rather than silently colliding on weight/min_opp lookup.
    _all_metric_ids: list[str] = []
    for comp_cfg in enabled_components.values():
        _all_metric_ids.extend(m.metric_id for m in comp_cfg.enabled_metrics())
    _seen: set[str] = set()
    for _mid in _all_metric_ids:
        if _mid in _seen:
            raise ValueError(
                f"metric_id '{_mid}' is configured in more than one enabled component; "
                "global weight/min_opp lookup requires globally unique metric_ids."
            )
        _seen.add(_mid)

    for comp_id, comp_cfg in enabled_components.items():
        metrics_sorted = sorted(comp_cfg.enabled_metrics(), key=lambda m: m.metric_id)
        for m in metrics_sorted:
            weight_dict[m.metric_id] = float(m.weight)
            min_opp_dict[m.metric_id] = float(m.min_opportunities)
        comp_include_dict[comp_id] = bool(comp_cfg.include_in_overall)
        comp_overall_weight_dict[comp_id] = float(comp_cfg.overall_weight)
        comp_configured_metric_ids_dict[comp_id] = tuple(m.metric_id for m in metrics_sorted)
        comp_configured_metric_weights_dict[comp_id] = tuple(
            (m.metric_id, float(m.weight)) for m in metrics_sorted
        )

    return {
        "weight_dict": weight_dict,
        "min_opp_dict": min_opp_dict,
        "comp_include_dict": comp_include_dict,
        "comp_overall_weight_dict": comp_overall_weight_dict,
        "comp_configured_metric_ids_dict": comp_configured_metric_ids_dict,
        "comp_configured_metric_weights_dict": comp_configured_metric_weights_dict,
    }


def _compute_row_contributions(
    ordered: pd.DataFrame,
    *,
    rating_cfg: PlayerStrengthConfig,
    weight_dict: dict[str, float],
    min_opp_dict: dict[str, float],
) -> pd.DataFrame:
    """Stage 4: vectorized per-row scalar computations (clip / eff_n / contributes /
    _wz / _prec / _avail_reason / _component_key). Mutates and returns ordered; the
    ``ordered = ordered.copy()`` reassignment is original behaviour, preserved verbatim."""
    z_raw = pd.to_numeric(ordered["z_score"], errors="coerce") if "z_score" in ordered.columns else pd.Series(np.nan, index=ordered.index)
    z_clip_val = float(rating_cfg.z_clip)
    # Gate finiteness on the RAW z BEFORE clipping: ±inf → NaN (old code: math.isfinite(z) guard).
    # np.clip maps ±inf → ±clip_val (finite), which would incorrectly pass the isfinite gate below.
    # np.where with raw-isfinite ensures inf z → NaN → metric skipped (z_score_unavailable), exactly
    # matching the old per-row "clip z into [-z_clip, z_clip] when raw z is finite, else NaN" path.
    z_raw_np = z_raw.to_numpy(dtype=float, na_value=np.nan)
    clipped_z_np = np.where(np.isfinite(z_raw_np), np.clip(z_raw_np, -z_clip_val, z_clip_val), np.nan)

    eff_n = pd.to_numeric(ordered["effective_n"], errors="coerce")
    opp_n = pd.to_numeric(ordered["opportunities"], errors="coerce")
    # effective sample size: use effective_n if finite>0, else opportunities if finite>0, else 0.0
    effective_n_arr = np.where(
        (eff_n.to_numpy(dtype=float, na_value=np.nan) > 0) & np.isfinite(eff_n.to_numpy(dtype=float, na_value=np.nan)),
        eff_n.to_numpy(dtype=float, na_value=np.nan),
        np.where(
            (opp_n.to_numpy(dtype=float, na_value=np.nan) > 0) & np.isfinite(opp_n.to_numpy(dtype=float, na_value=np.nan)),
            opp_n.to_numpy(dtype=float, na_value=np.nan),
            0.0,
        ),
    )
    ordered = ordered.copy()
    ordered["_clipped_z"] = clipped_z_np
    ordered["_effective_n"] = effective_n_arr

    # Fix Finding 4: use nullable boolean cast to avoid FutureWarning on object/nullable is_observed
    is_obs_arr = ordered["is_observed"].astype("boolean").fillna(False).astype(bool).to_numpy()

    # per-row weight / min_opp from metric_id
    metric_id_str = ordered["metric_id"].astype(str)
    ordered["_weight"] = metric_id_str.map(weight_dict).to_numpy(dtype=float)
    ordered["_min_opp"] = metric_id_str.map(min_opp_dict).to_numpy(dtype=float)

    # contributes gate: is_observed & isfinite(clipped_z) & effective_n > 0
    # clipped_z_np is NaN for raw-inf and raw-NaN inputs, so np.isfinite correctly excludes them.
    clipped_z_arr = clipped_z_np
    ordered["_contributes"] = (
        is_obs_arr
        & np.isfinite(clipped_z_arr)
        & (effective_n_arr > 0.0)
    )

    # per-row contribution columns (zero where ~contributes)
    contrib_mask = ordered["_contributes"].to_numpy(dtype=bool)
    weight_arr = ordered["_weight"].to_numpy(dtype=float)
    min_opp_arr = ordered["_min_opp"].to_numpy(dtype=float)

    w_contrib = np.where(contrib_mask, weight_arr, 0.0)
    ordered["_w_contrib"] = w_contrib
    # Use np.where to zero the product when ~contrib — avoids 0.0*NaN=NaN in IEEE arithmetic
    ordered["_wz"] = np.where(contrib_mask, weight_arr * clipped_z_arr, 0.0)
    ordered["_prec"] = np.where(contrib_mask, weight_arr * (effective_n_arr / min_opp_arr), 0.0)
    ordered["_opp_contrib"] = np.where(contrib_mask, effective_n_arr, 0.0)

    # pre-compute availability_reason: not observed -> metric_not_observed; non-finite z ->
    # z_score_unavailable; effective_n <= 0 -> no_effective_opportunities; else component_unavailable
    raw_reason_arr = ordered["availability_reason"].fillna("").astype(str).str.strip().to_numpy()
    # default reason from scalar flags; use z_raw_np (already extracted above) — isfinite is False
    # for both NaN and ±inf, matching the old math.isfinite(z_score) guard exactly.
    default_reason = np.select(
        [
            ~is_obs_arr,
            ~np.isfinite(z_raw_np),
            effective_n_arr <= 0.0,
        ],
        ["metric_not_observed", "z_score_unavailable", "no_effective_opportunities"],
        default="component_unavailable",
    )
    # raw reason takes precedence when non-empty
    resolved_reason = np.where(raw_reason_arr != "", raw_reason_arr, default_reason)
    # For contributing rows, reason is None (observed)
    ordered["_avail_reason"] = np.where(contrib_mask, None, resolved_reason)

    # Inject a non-grouped copy of component so it's visible inside include_groups=False
    # (must be done BEFORE grp_obj is created so apply sees the column)
    ordered["_component_key"] = ordered["component"].astype(str)
    return ordered


def _aggregate_group_numerics(
    ordered: pd.DataFrame,
    *,
    grouping_columns: list[str],
):
    """Stage 5: numeric aggregation via np.add.at (sequential, bit-identical to the += loop)
    plus the expected-model version/hash flat-array pass. Returns agg_numeric, agg_model, the
    shared grp_index_frame, group_starts_arr and n_groups for downstream stages."""
    # ---- Numeric aggregation via np.add.at (sequential, bit-identical to += loop) ----
    # pandas groupby.sum() uses pairwise/compensated summation (ULP diffs for 3+ element groups).
    # np.add.at is unbuffered sequential addition — bit-identical to the original metric loop.
    # Use grp_obj.ngroup() to get integer labels (0..n_groups-1) preserving original dtypes,
    # then build results using a size-1 agg to get the correct MultiIndex structure.
    grp_obj = ordered.groupby(grouping_columns, sort=True, dropna=False)
    group_codes = grp_obj.ngroup().to_numpy(dtype=np.int64)
    n_groups = grp_obj.ngroups
    n_total = len(ordered)
    # Group boundaries: contiguous blocks since ordered is sorted by grouping_columns
    group_starts_arr = np.concatenate(([0], np.where(np.diff(group_codes) != 0)[0] + 1, [n_total]))

    w_contrib_arr = ordered["_w_contrib"].to_numpy(dtype=float)
    wz_arr = ordered["_wz"].to_numpy(dtype=float)
    prec_arr = ordered["_prec"].to_numpy(dtype=float)
    opp_arr = ordered["_opp_contrib"].to_numpy(dtype=float)
    contrib_bool = ordered["_contributes"].to_numpy(dtype=bool)

    coverage_weight_sum = np.zeros(n_groups, dtype=float)
    weighted_z_total_sum = np.zeros(n_groups, dtype=float)
    precision_total_sum = np.zeros(n_groups, dtype=float)
    opportunity_total_sum = np.zeros(n_groups, dtype=float)
    observed_metric_count_sum = np.zeros(n_groups, dtype=np.int64)
    source_row_count_sum = np.zeros(n_groups, dtype=np.int64)

    np.add.at(coverage_weight_sum, group_codes, w_contrib_arr)
    np.add.at(weighted_z_total_sum, group_codes, wz_arr)
    np.add.at(precision_total_sum, group_codes, prec_arr)
    np.add.at(opportunity_total_sum, group_codes, opp_arr)
    np.add.at(observed_metric_count_sum, group_codes, contrib_bool.astype(np.int64))
    np.add.at(source_row_count_sum, group_codes, np.ones(len(group_codes), dtype=np.int64))

    # Build result using the groupby index (preserves original column dtypes in MultiIndex)
    grp_index_frame = grp_obj.size().reset_index(drop=False).drop(columns=[0])
    agg_numeric = grp_index_frame.assign(
        coverage_weight=coverage_weight_sum,
        weighted_z_total=weighted_z_total_sum,
        precision_total=precision_total_sum,
        opportunity_total=opportunity_total_sum,
        observed_metric_count=observed_metric_count_sum,
        source_row_count=source_row_count_sum,
    ).set_index(grouping_columns)

    # ---- expected_model_versions + config_hashes via flat-array pass ----
    # Avoid per-group agg overhead: extract flat arrays and accumulate distinct values per group.
    _model_ver_flat = ordered["expected_model_version"].to_numpy(dtype=object)
    _model_hash_flat = ordered["expected_model_config_hash"].to_numpy(dtype=object)
    model_versions_list: list[tuple] = []
    model_hashes_list: list[tuple] = []
    for g in range(n_groups):
        s = group_starts_arr[g]
        e = group_starts_arr[g + 1]
        ver_items = sorted({str(v).strip() for v in _model_ver_flat[s:e] if v is not None and str(v).strip()})
        hash_items = sorted({str(v).strip() for v in _model_hash_flat[s:e] if v is not None and str(v).strip()})
        model_versions_list.append(tuple(ver_items))
        model_hashes_list.append(tuple(hash_items))

    agg_model = grp_index_frame.assign(
        expected_model_versions=model_versions_list,
        expected_model_config_hashes=model_hashes_list,
    ).set_index(grouping_columns)

    return agg_numeric, agg_model, grp_index_frame, group_starts_arr, n_groups


def _build_diagnostic_tuples(
    ordered: pd.DataFrame,
    *,
    enabled_components: dict[str, Any],
    grouping_columns: list[str],
    grp_index_frame: pd.DataFrame,
    group_starts_arr: np.ndarray,
    n_groups: int,
) -> pd.DataFrame:
    """Stage 6: per-group tuple diagnostic column assembly via direct flat-array passes."""
    # ---- tuple diagnostic columns via direct array pass (no per-group pandas overhead) ----
    # Extract flat arrays from the sorted ordered frame. Since ordered is sorted by
    # grouping_columns + metric_id, all rows of each group are contiguous.
    metric_id_flat = ordered["metric_id"].astype(str).to_numpy()
    contrib_flat = ordered["_contributes"].to_numpy(dtype=bool)
    clipped_z_flat = ordered["_clipped_z"].to_numpy(dtype=float)
    effective_n_flat = ordered["_effective_n"].to_numpy(dtype=float)
    avail_reason_flat = ordered["_avail_reason"].to_numpy(dtype=object)
    comp_key_flat = ordered["_component_key"].to_numpy(dtype=object)
    # group_starts_arr already computed above

    # Per-enabled-component, pre-build sorted metric_id list
    comp_sorted_metrics: dict[str, list[str]] = {
        comp_id: sorted(m.metric_id for m in comp_cfg.enabled_metrics())
        for comp_id, comp_cfg in enabled_components.items()
    }

    # Preallocate output lists (one entry per group)
    observed_metric_ids_list: list[tuple] = []
    skipped_metric_ids_list: list[tuple] = []
    metric_availability_list: list[tuple] = []
    metric_z_scores_list: list[tuple] = []
    metric_effective_ns_list: list[tuple] = []
    present_metric_ids_list: list[tuple] = []

    for g in range(n_groups):
        s = group_starts_arr[g]
        e = group_starts_arr[g + 1]
        comp_id = comp_key_flat[s]
        sorted_metrics = comp_sorted_metrics.get(comp_id, [])

        # Build present_by_metric dict from flat arrays (rows s..e are sorted by metric_id)
        present_by_metric: dict[str, int] = {}  # metric_id -> row index
        for i in range(s, e):
            present_by_metric[metric_id_flat[i]] = i

        obs_ids: list[str] = []
        skip_ids: list[str] = []
        z_scores: list[tuple] = []
        eff_ns: list[tuple] = []
        avail: list[tuple] = []

        for metric_id in sorted_metrics:
            if metric_id not in present_by_metric:
                skip_ids.append(metric_id)
                avail.append((metric_id, "metric_row_missing"))
            else:
                i = present_by_metric[metric_id]
                if contrib_flat[i]:
                    obs_ids.append(metric_id)
                    z_scores.append((metric_id, float(clipped_z_flat[i])))
                    eff_ns.append((metric_id, float(effective_n_flat[i])))
                    avail.append((metric_id, None))
                else:
                    skip_ids.append(metric_id)
                    avail.append((metric_id, avail_reason_flat[i]))

        observed_metric_ids_list.append(tuple(obs_ids))
        skipped_metric_ids_list.append(tuple(skip_ids))
        metric_availability_list.append(tuple(avail))
        metric_z_scores_list.append(tuple(z_scores))
        metric_effective_ns_list.append(tuple(eff_ns))
        present_metric_ids_list.append(tuple(sorted(present_by_metric)))

    # Build agg_tuples as a DataFrame indexed like the groupby result
    agg_tuples = grp_index_frame.assign(
        observed_metric_ids=observed_metric_ids_list,
        skipped_metric_ids=skipped_metric_ids_list,
        metric_availability=metric_availability_list,
        metric_z_scores=metric_z_scores_list,
        metric_effective_ns=metric_effective_ns_list,
        present_metric_ids=present_metric_ids_list,
    ).set_index(grouping_columns)
    return agg_tuples


def _assemble_and_normalize(
    agg_numeric: pd.DataFrame,
    agg_model: pd.DataFrame,
    agg_tuples: pd.DataFrame,
    *,
    config_lookups: dict[str, dict],
    rating_cfg: PlayerStrengthConfig,
    object_grouping_cols: frozenset[str],
) -> pd.DataFrame:
    """Stage 7: derived scalar columns, config-dict maps, dtype normalization, and the
    final stable sort + column reindex."""
    comp_include_dict = config_lookups["comp_include_dict"]
    comp_overall_weight_dict = config_lookups["comp_overall_weight_dict"]
    comp_configured_metric_ids_dict = config_lookups["comp_configured_metric_ids_dict"]
    comp_configured_metric_weights_dict = config_lookups["comp_configured_metric_weights_dict"]

    # ---- assemble result frame ----
    # agg_numeric, agg_model, agg_tuples all share the same MultiIndex (grouping_columns)
    # meta columns come from reset_index() since all SNAPSHOT_METADATA_COLUMNS are in grouping_columns
    result_frame = agg_numeric.join(agg_model).join(agg_tuples)
    result_frame = result_frame.reset_index()

    # Compute derived scalar columns
    cw = result_frame["coverage_weight"].to_numpy(dtype=float)
    pt = result_frame["precision_total"].to_numpy(dtype=float)
    component_observed_arr = (cw > 0.0) & (pt > 0.0)
    result_frame["component_observed"] = component_observed_arr

    wzt = result_frame["weighted_z_total"].to_numpy(dtype=float)
    # np.errstate: suppress divide-by-zero/invalid warnings — both branches are always
    # evaluated by np.where; the NaN/inf values are masked out by component_observed_arr.
    with np.errstate(divide="ignore", invalid="ignore"):
        result_frame["component_observation_z"] = np.where(component_observed_arr, wzt / cw, np.nan)
        result_frame["component_observation_variance_z"] = np.where(component_observed_arr, 1.0 / pt, np.nan)
    result_frame["component_opportunity_sum"] = result_frame["opportunity_total"]
    result_frame["observed_metric_weight_total"] = result_frame["coverage_weight"]
    result_frame["observed_metric_count"] = result_frame["observed_metric_count"].astype(int)
    result_frame["source_row_count"] = result_frame["source_row_count"].astype(int)

    # skipped_metric_count from tuple column
    result_frame["skipped_metric_count"] = result_frame["skipped_metric_ids"].apply(len).astype(int)

    comp_id_series = result_frame["component"].astype(str)
    result_frame["component_include_in_overall"] = comp_id_series.map(comp_include_dict)
    result_frame["component_overall_weight"] = comp_id_series.map(comp_overall_weight_dict)
    result_frame["configured_metric_ids"] = comp_id_series.map(comp_configured_metric_ids_dict)
    result_frame["configured_metric_weights"] = comp_id_series.map(comp_configured_metric_weights_dict)

    result_frame["rating_version"] = rating_cfg.rating_version
    result_frame["config_hash"] = rating_cfg.config_hash

    # component_skip_reason: only for ~component_observed
    skip_reasons = result_frame.apply(
        lambda row: None if row["component_observed"] else _collapse_skip_reason(row["metric_availability"]),
        axis=1,
    )
    result_frame["component_skip_reason"] = skip_reasons

    # Normalize dtypes to match what pd.DataFrame(rows) infers from scalar extraction:
    # - datetime[us] → datetime[ns] (Timestamps are boxed to ns by pd.DataFrame constructor)
    # - nullable Int32/Int64 with NO nulls → numpy int32/int64 (nullable ints box to numpy scalars)
    # - nullable Int32/Int64 WITH nulls → object (pd.NA boxed as object in pd.DataFrame(rows))
    # - object columns that are all-NA via groupby reset_index coerce None→NaN (float); restore None.
    for col in result_frame.columns:
        col_dtype = result_frame[col].dtype
        dtype_str = str(col_dtype)
        if dtype_str.startswith("datetime64[us"):
            # datetime64[us] or datetime64[us, TZ] → datetime64[ns] / datetime64[ns, TZ]
            result_frame[col] = result_frame[col].dt.as_unit("ns")
        elif dtype_str in ("Int32", "Int64"):
            numpy_dtype = "int32" if dtype_str == "Int32" else "int64"
            if result_frame[col].isna().any():
                # pd.DataFrame(rows) with pd.NA values infers object dtype
                result_frame[col] = result_frame[col].astype(object)
            else:
                result_frame[col] = result_frame[col].astype(numpy_dtype)

    # Fix Finding 2: groupby reset_index coerces None in object-source grouping columns to float NaN.
    # The old pd.DataFrame(rows) path kept them as object dtype holding None.
    # For every column that was object dtype in the input frame, replace float-NaN values with None
    # so the result matches the old scalar-extraction path exactly.
    # NOTE: nullable-int columns (Int32/Int64) are handled above → object holding pd.NA (not None).
    for col in object_grouping_cols:
        if col not in result_frame.columns:
            continue
        s = result_frame[col]
        if s.dtype != object:
            continue
        # Replace float NaN (from groupby coercion) with None; leave pd.NA and non-NA as-is.
        # Use a vectorized mask: isinstance check distinguishes float-nan from pd.NA.
        nan_mask = s.apply(lambda v: isinstance(v, float) and pd.isna(v))
        if nan_mask.any():
            result_frame[col] = s.where(~nan_mask, None)

    result_frame = result_frame.sort_values(
        [column for column in ("player_steam_id", *SNAPSHOT_SORT_COLUMNS, "component") if column in result_frame.columns],
        kind="stable",
    ).reset_index(drop=True)
    return result_frame.reindex(columns=COMPONENT_OBSERVATION_OUTPUT_COLUMNS)


def run_state_space_rating_updates(
    component_observations: pd.DataFrame | Sequence[Mapping[str, Any]],
    *,
    rating_config: PlayerStrengthConfig | None = None,
) -> pd.DataFrame:
    rating_cfg = rating_config or load_player_strength_config()
    frame = pd.DataFrame(component_observations).copy()
    if frame.empty:
        return _empty_rating_history_frame()
    _validate_required_columns(
        frame,
        required=REQUIRED_COMPONENT_OBSERVATION_COLUMNS,
        object_name="component observations",
    )
    _validate_rating_context(frame, rating_cfg=rating_cfg)

    # Stage 1: match_datetime coercion + column defaults.
    frame = _prepare_component_frame(frame)
    snapshot_columns = [column for column in SNAPSHOT_METADATA_COLUMNS if column in frame.columns]
    snapshot_key_columns = [column for column in UPDATE_SNAPSHOT_KEY_COLUMNS if column in frame.columns]
    snapshot_order_columns = [column for column in SNAPSHOT_SORT_COLUMNS if column in frame.columns]

    enabled_components = {
        component_id: component
        for component_id, component in rating_cfg.components.items()
        if component.enabled
    }
    if "player_steam_id" not in frame.columns:
        raise ValueError("component observations must include player_steam_id.")

    component_frame = frame.sort_values(["player_steam_id", *snapshot_order_columns, "component"], kind="stable")
    history_rows: list[dict[str, Any]] = []
    initial_variance = float(rating_cfg.initial_sigma) ** 2
    max_variance = float(rating_cfg.max_sigma) ** 2
    dashboard_multiplier = float(rating_cfg.dashboard_scale.mu_multiplier)
    dashboard_offset = float(rating_cfg.dashboard_scale.mu_offset)
    conservative_multiplier = float(rating_cfg.dashboard_scale.conservative_sigma_multiplier)

    for player_steam_id, player_component_rows in component_frame.groupby("player_steam_id", sort=False, dropna=False):
        # Stage 2: per-component state initialization.
        component_states = _init_component_states(enabled_components, rating_cfg)

        for _, snapshot_rows in player_component_rows.groupby(snapshot_key_columns, sort=False, dropna=False):
            snapshot_rows = snapshot_rows.reset_index(drop=True)
            snapshot_metadata = _build_snapshot_metadata(snapshot_rows)
            snapshot_time = pd.Timestamp(snapshot_metadata["match_datetime"])
            # Pre-index component rows once per snapshot to avoid repeated boolean filtering
            _comp_col = snapshot_rows["component"].astype(str)
            _comp_groups: dict[str, pd.DataFrame] = {
                comp_id: snapshot_rows[_comp_col == comp_id]
                for comp_id in sorted(enabled_components)
            }
            for component_id in sorted(enabled_components):
                component_cfg = enabled_components[component_id]
                state = component_states[component_id]

                observation_row = _merge_component_observation_rows(_comp_groups[component_id])
                # Stage 3: per-component Kalman update -> update dict.
                update = _kalman_update_snapshot(
                    state=state,
                    observation_row=observation_row,
                    snapshot_time=snapshot_time,
                    rating_cfg=rating_cfg,
                    initial_variance=initial_variance,
                    max_variance=max_variance,
                )

                # Stage 4: per-snapshot history-row assembly.
                history_row = _build_history_row(
                    component_id=component_id,
                    component_cfg=component_cfg,
                    update=update,
                    observation_row=observation_row,
                    snapshot_metadata=snapshot_metadata,
                    snapshot_time=snapshot_time,
                    rating_cfg=rating_cfg,
                    dashboard_multiplier=dashboard_multiplier,
                    dashboard_offset=dashboard_offset,
                    conservative_multiplier=conservative_multiplier,
                )
                history_rows.append(history_row)

                # state write-back stays LAST per component.
                component_states[component_id] = dataclasses.replace(
                    state,
                    mu=update["posterior_mu"],
                    sigma=update["posterior_sigma"],
                    history_depth=update["history_depth"],
                    observation_count=update["observation_count"],
                    last_state_time=snapshot_time,
                    last_update_time=update["last_update_time"],
                )

    history = pd.DataFrame(history_rows)
    if history.empty:
        return _empty_rating_history_frame()
    history = history.sort_values(
        [column for column in ("player_steam_id", *SNAPSHOT_SORT_COLUMNS, "component") if column in history.columns],
        kind="stable",
    ).reset_index(drop=True)
    return history.reindex(columns=RATING_HISTORY_OUTPUT_COLUMNS)


def _prepare_component_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Stage 1: coerce ``match_datetime`` and backfill missing default columns.

    Structural extraction of the original inline defaults setup — mutates and
    returns the same frame in the exact original order; no float op changes."""
    frame["match_datetime"] = pd.to_datetime(frame["match_datetime"], utc=True, errors="raise")
    for column, default_value in (
        ("component_opportunity_sum", 0.0),
        ("configured_metric_ids", tuple()),
        ("configured_metric_weights", tuple()),
        ("present_metric_ids", tuple()),
        ("observed_metric_ids", tuple()),
        ("skipped_metric_ids", tuple()),
        ("metric_availability", tuple()),
        ("metric_z_scores", tuple()),
        ("metric_effective_ns", tuple()),
        ("expected_model_versions", tuple()),
        ("expected_model_config_hashes", tuple()),
        ("observed_metric_weight_total", 0.0),
        ("observed_metric_count", 0),
        ("skipped_metric_count", 0),
        ("source_row_count", 0),
    ):
        if column not in frame.columns:
            frame[column] = [default_value] * len(frame)
    return frame


def _init_component_states(
    enabled_components: Mapping[str, Any], rating_cfg: PlayerStrengthConfig
) -> dict[str, ComponentRatingState]:
    """Stage 2: per-component Kalman state initialization (verbatim priors)."""
    return {
        component_id: ComponentRatingState(
            mu=float(rating_cfg.initial_mu),
            sigma=float(rating_cfg.initial_sigma),
            history_depth=0,
            observation_count=0.0,
            last_state_time=None,
            last_update_time=None,
        )
        for component_id in sorted(enabled_components)
    }


def _kalman_update_snapshot(
    *,
    state: ComponentRatingState,
    observation_row: dict | None,
    snapshot_time: pd.Timestamp,
    rating_cfg: PlayerStrengthConfig,
    initial_variance: float,
    max_variance: float,
) -> dict[str, Any]:
    """Stage 3: one per-component Kalman update.

    Float operations (drift, prior, k_gain, posterior merges, min/max/sqrt) are
    lifted verbatim in their original order; the caller performs the ``state``
    write-back afterwards using the returned dict."""
    elapsed_days = _elapsed_days(state.last_state_time, snapshot_time)
    prior_var = min(max_variance, float(state.sigma) ** 2 + elapsed_days * float(rating_cfg.inactivity_drift_per_day))
    prior_sigma = math.sqrt(prior_var)
    prior_mu = float(state.mu)

    component_observed = bool(observation_row["component_observed"]) if observation_row is not None else False

    if component_observed:
        observation_z = float(observation_row["component_observation_z"])
        observation_variance_z = float(observation_row["component_observation_variance_z"])
        observation_mu = float(rating_cfg.initial_mu) + (observation_z * float(rating_cfg.initial_sigma))
        observation_var = max(0.0, observation_variance_z * initial_variance)
        k_gain = prior_var / (prior_var + observation_var)
        posterior_mu = prior_mu + k_gain * (observation_mu - prior_mu)
        posterior_var = max(0.0, (1.0 - k_gain) * prior_var)
        posterior_sigma = min(float(rating_cfg.max_sigma), math.sqrt(posterior_var))
        history_depth = int(state.history_depth) + 1
        observation_count = float(state.observation_count) + float(observation_row["component_opportunity_sum"])
        last_update_time = snapshot_time
        component_skip_reason = None
    else:
        observation_z = math.nan
        observation_variance_z = math.nan
        observation_mu = math.nan
        observation_var = math.nan
        k_gain = math.nan
        posterior_mu = prior_mu
        posterior_var = prior_var
        posterior_sigma = prior_sigma
        history_depth = int(state.history_depth)
        observation_count = float(state.observation_count)
        last_update_time = state.last_update_time
        _skip_val = observation_row["component_skip_reason"] if observation_row is not None else None
        component_skip_reason = (
            str(_skip_val)
            if _skip_val is not None and pd.notna(_skip_val)
            else "component_rows_missing"
        )

    return {
        "prior_mu": prior_mu,
        "prior_sigma": prior_sigma,
        "prior_var": prior_var,
        "component_observed": component_observed,
        "observation_z": observation_z,
        "observation_variance_z": observation_variance_z,
        "observation_mu": observation_mu,
        "observation_var": observation_var,
        "k_gain": k_gain,
        "posterior_mu": posterior_mu,
        "posterior_sigma": posterior_sigma,
        "posterior_var": posterior_var,
        "history_depth": history_depth,
        "observation_count": observation_count,
        "last_update_time": last_update_time,
        "component_skip_reason": component_skip_reason,
    }


def _build_history_row(
    *,
    component_id: str,
    component_cfg: Any,
    update: Mapping[str, Any],
    observation_row: dict | None,
    snapshot_metadata: Mapping[str, Any],
    snapshot_time: pd.Timestamp,
    rating_cfg: PlayerStrengthConfig,
    dashboard_multiplier: float,
    dashboard_offset: float,
    conservative_multiplier: float,
) -> dict[str, Any]:
    """Stage 4: assemble one history row from a Kalman ``update`` dict.

    Derived scalars (days_since_update, normalized/dashboard/provisional) and the
    row/metadata assembly are lifted verbatim; no float op or ordering change."""
    prior_mu = update["prior_mu"]
    prior_sigma = update["prior_sigma"]
    prior_var = update["prior_var"]
    component_observed = update["component_observed"]
    observation_z = update["observation_z"]
    observation_variance_z = update["observation_variance_z"]
    observation_mu = update["observation_mu"]
    observation_var = update["observation_var"]
    k_gain = update["k_gain"]
    posterior_mu = update["posterior_mu"]
    posterior_sigma = update["posterior_sigma"]
    posterior_var = update["posterior_var"]
    history_depth = update["history_depth"]
    observation_count = update["observation_count"]
    last_update_time = update["last_update_time"]
    component_skip_reason = update["component_skip_reason"]

    if last_update_time is None:
        days_since_update = math.nan
    else:
        days_since_update = _elapsed_days(last_update_time, snapshot_time)

    normalized_mu = (posterior_mu - float(rating_cfg.initial_mu)) / float(rating_cfg.initial_sigma)
    normalized_sigma = posterior_sigma / float(rating_cfg.initial_sigma)
    dashboard_rating = (normalized_mu * dashboard_multiplier) + dashboard_offset
    dashboard_uncertainty = normalized_sigma * dashboard_multiplier
    conservative_rating = dashboard_rating - (conservative_multiplier * dashboard_uncertainty)
    provisional_by_matches = history_depth < int(rating_cfg.provisional_thresholds.min_matches)
    provisional_by_observations = observation_count < float(rating_cfg.provisional_thresholds.min_observations)
    provisional_by_staleness = (
        True
        if math.isnan(days_since_update)
        else days_since_update > float(rating_cfg.provisional_thresholds.max_days_since_update)
    )
    is_provisional = provisional_by_matches or provisional_by_observations or provisional_by_staleness

    history_row = {
        "rating_version": rating_cfg.rating_version,
        "config_hash": rating_cfg.config_hash,
        "component": component_id,
        "component_include_in_overall": bool(component_cfg.include_in_overall),
        "component_overall_weight": float(component_cfg.overall_weight),
        "component_observed": bool(component_observed),
        "component_skip_reason": component_skip_reason,
        "component_observation_z": float(observation_z),
        "component_observation_variance_z": float(observation_variance_z),
        "observation_mu": float(observation_mu),
        "observation_variance": float(observation_var),
        "prior_mu": float(prior_mu),
        "prior_sigma": float(prior_sigma),
        "prior_var": float(prior_var),
        "k_gain": float(k_gain),
        "mu": float(posterior_mu),
        "sigma": float(posterior_sigma),
        "posterior_var": float(posterior_var),
        "dashboard_rating": float(dashboard_rating),
        "dashboard_uncertainty": float(dashboard_uncertainty),
        "conservative_rating": float(conservative_rating),
        "history_depth": int(history_depth),
        "observation_count": float(observation_count),
        "days_since_update": float(days_since_update),
        "is_provisional": bool(is_provisional),
        "provisional_by_matches": bool(provisional_by_matches),
        "provisional_by_observations": bool(provisional_by_observations),
        "provisional_by_staleness": bool(provisional_by_staleness),
        "last_update_match_datetime": last_update_time,
    }
    history_row.update(snapshot_metadata)
    if observation_row is not None:
        for column in (
            "source_map_partitions",
            "source_map_names",
            "source_map_count",
            "source_snapshot_row_count",
            "configured_metric_ids",
            "configured_metric_weights",
            "present_metric_ids",
            "observed_metric_ids",
            "skipped_metric_ids",
            "metric_availability",
            "metric_z_scores",
            "metric_effective_ns",
            "expected_model_versions",
            "expected_model_config_hashes",
            "component_opportunity_sum",
            "observed_metric_weight_total",
            "observed_metric_count",
            "skipped_metric_count",
            "source_row_count",
        ):
            if column in observation_row:
                history_row[column] = observation_row[column]
    else:
        history_row.update(
            {
                "configured_metric_ids": tuple(metric.metric_id for metric in sorted(component_cfg.enabled_metrics(), key=lambda metric: metric.metric_id)),
                "configured_metric_weights": tuple(
                    (metric.metric_id, float(metric.weight))
                    for metric in sorted(component_cfg.enabled_metrics(), key=lambda metric: metric.metric_id)
                ),
                "present_metric_ids": tuple(),
                "observed_metric_ids": tuple(),
                "skipped_metric_ids": tuple(metric.metric_id for metric in sorted(component_cfg.enabled_metrics(), key=lambda metric: metric.metric_id)),
                "metric_availability": tuple((metric.metric_id, "metric_row_missing") for metric in sorted(component_cfg.enabled_metrics(), key=lambda metric: metric.metric_id)),
                "metric_z_scores": tuple(),
                "metric_effective_ns": tuple(),
                "expected_model_versions": tuple(),
                "expected_model_config_hashes": tuple(),
                "component_opportunity_sum": 0.0,
                "observed_metric_weight_total": 0.0,
                "observed_metric_count": 0,
                "skipped_metric_count": len(tuple(component_cfg.enabled_metrics())),
                "source_row_count": 0,
                "source_map_partitions": snapshot_metadata.get("source_map_partitions", tuple()),
                "source_map_names": snapshot_metadata.get("source_map_names", tuple()),
                "source_map_count": snapshot_metadata.get("source_map_count", 0),
                "source_snapshot_row_count": snapshot_metadata.get("source_snapshot_row_count", 0),
            }
        )
    return history_row


def _validate_required_columns(frame: pd.DataFrame, *, required: frozenset[str], object_name: str) -> None:
    missing = sorted(column for column in required if column not in frame.columns)
    if missing:
        raise ValueError(f"{object_name} are missing required columns: {missing}")


def _validate_rating_context(frame: pd.DataFrame, *, rating_cfg: PlayerStrengthConfig) -> None:
    for column, expected_value in (("rating_version", rating_cfg.rating_version), ("config_hash", rating_cfg.config_hash)):
        if column not in frame.columns:
            continue
        observed_values = sorted(
            {
                str(value)
                for value in frame[column].dropna().astype(str)
                if str(value).strip()
            }
        )
        if not observed_values:
            continue
        if observed_values != [expected_value]:
            raise ValueError(
                f"{column} values {observed_values} do not match configured {column} '{expected_value}'."
            )


def _collapse_skip_reason(metric_availability: Sequence[tuple[str, str | None]]) -> str:
    reasons = sorted({reason for _, reason in metric_availability if reason})
    if not reasons:
        return "component_unavailable"
    if len(reasons) == 1:
        return reasons[0]
    return ";".join(reasons)


def _distinct_nonempty(values: pd.Series | Any) -> tuple[str, ...]:
    if values is None or not isinstance(values, pd.Series):
        return tuple()
    items = sorted(
        {
            str(value).strip()
            for value in values.tolist()
            if value is not None and str(value).strip()
        }
    )
    return tuple(items)


def _elapsed_days(start: pd.Timestamp | None, end: pd.Timestamp) -> float:
    if start is None:
        return 0.0
    delta = end - start
    return max(delta.total_seconds() / 86400.0, 0.0)


def _empty_component_observations_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=COMPONENT_OBSERVATION_OUTPUT_COLUMNS)


def _empty_rating_history_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=RATING_HISTORY_OUTPUT_COLUMNS)


def _build_snapshot_metadata(snapshot_rows: pd.DataFrame) -> dict[str, Any]:
    base_row = snapshot_rows.iloc[0]
    metadata = {
        column: base_row[column]
        for column in SNAPSHOT_METADATA_COLUMNS
        if column in snapshot_rows.columns
    }
    map_partitions = _distinct_nonempty(snapshot_rows.get("map_partition"))
    map_names = _distinct_nonempty(snapshot_rows.get("map_name"))
    if "map_partition" in metadata and len(map_partitions) > 1:
        metadata["map_partition"] = None
    if "map_name" in metadata and len(map_names) > 1:
        metadata["map_name"] = None
    metadata["source_map_partitions"] = map_partitions
    metadata["source_map_names"] = map_names
    metadata["source_map_count"] = len(map_partitions)
    metadata["source_snapshot_row_count"] = int(len(snapshot_rows))
    return metadata


def _merge_component_observation_rows(component_rows: pd.DataFrame) -> dict | None:
    if component_rows.empty:
        return None
    if len(component_rows) == 1:
        return {**component_rows.iloc[0].to_dict(), **_build_snapshot_metadata(component_rows)}

    merged: dict = {**component_rows.iloc[0].to_dict(), **_build_snapshot_metadata(component_rows)}

    observed_rows = component_rows[
        component_rows["component_observed"].fillna(False).astype(bool)
        & pd.to_numeric(component_rows["component_observation_variance_z"], errors="coerce").gt(0.0)
        & pd.to_numeric(component_rows["component_observation_z"], errors="coerce").notna()
    ].copy()
    if observed_rows.empty:
        merged["component_observed"] = False
        merged["component_observation_z"] = math.nan
        merged["component_observation_variance_z"] = math.nan
        merged["component_skip_reason"] = _collapse_skip_reason(
            [(str(row.get("component", "")), str(row.get("component_skip_reason") or "component_unavailable")) for _, row in component_rows.iterrows()]
        )
        merged["component_opportunity_sum"] = 0.0
    else:
        variances = pd.to_numeric(observed_rows["component_observation_variance_z"], errors="coerce").to_numpy(dtype=float)
        precisions = 1.0 / variances
        z_values = pd.to_numeric(observed_rows["component_observation_z"], errors="coerce").to_numpy(dtype=float)
        total_precision = float(np.sum(precisions))
        merged["component_observed"] = True
        merged["component_observation_z"] = float(np.dot(z_values, precisions) / total_precision)
        merged["component_observation_variance_z"] = float(1.0 / total_precision)
        merged["component_skip_reason"] = None
        merged["component_opportunity_sum"] = float(
            pd.to_numeric(observed_rows.get("component_opportunity_sum", 0.0), errors="coerce").fillna(0.0).sum()
        )

    merged["configured_metric_ids"] = _merge_tuple_column(component_rows.get("configured_metric_ids"))
    merged["configured_metric_weights"] = _merge_tuple_column(component_rows.get("configured_metric_weights"))
    merged["present_metric_ids"] = _merge_tuple_column(component_rows.get("present_metric_ids"))
    merged["observed_metric_ids"] = _merge_tuple_column(component_rows.get("observed_metric_ids"))
    merged["skipped_metric_ids"] = _merge_tuple_column(component_rows.get("skipped_metric_ids"))
    merged["metric_availability"] = _merge_tuple_column(component_rows.get("metric_availability"))
    merged["metric_z_scores"] = _merge_tuple_column(component_rows.get("metric_z_scores"))
    merged["metric_effective_ns"] = _merge_tuple_column(component_rows.get("metric_effective_ns"))
    merged["expected_model_versions"] = _merge_tuple_column(component_rows.get("expected_model_versions"))
    merged["expected_model_config_hashes"] = _merge_tuple_column(component_rows.get("expected_model_config_hashes"))
    observed_metric_weight_series = (
        component_rows["observed_metric_weight_total"]
        if "observed_metric_weight_total" in component_rows.columns
        else pd.Series([0.0] * len(component_rows))
    )
    merged["observed_metric_weight_total"] = float(
        pd.to_numeric(observed_metric_weight_series, errors="coerce").fillna(0.0).max()
    )
    merged["observed_metric_count"] = len(merged["observed_metric_ids"])
    merged["skipped_metric_count"] = len(merged["skipped_metric_ids"])
    source_row_count_series = (
        component_rows["source_row_count"]
        if "source_row_count" in component_rows.columns
        else pd.Series([1] * len(component_rows))
    )
    merged["source_row_count"] = int(pd.to_numeric(source_row_count_series, errors="coerce").fillna(1).sum())
    return merged


def _merge_tuple_column(values: pd.Series | Any) -> tuple[Any, ...]:
    if values is None or not isinstance(values, pd.Series):
        return tuple()
    merged: list[Any] = []
    for value in values.tolist():
        if isinstance(value, tuple):
            candidates = value
        elif isinstance(value, list):
            candidates = tuple(value)
        elif value is None or (isinstance(value, float) and math.isnan(value)):
            continue
        else:
            candidates = (value,)
        for candidate in candidates:
            if candidate not in merged:
                merged.append(candidate)
    return tuple(merged)
