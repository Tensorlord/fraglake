"""Event-driven mart builders for CS2 tactics scenario datasets."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence
import re

import pandas as pd

from .extraction import (
    CsvAssetWriter,
    CsvDirectorySource,
    ExtractionAssetResult,
    ExtractionError,
    ExtractionRunResult,
    ExtractionSource,
    PartitionFilter,
    _apply_cross_table_partition_scope,
    _require_columns,
    build_lineup_index,
    build_round_index,
)
from .semantic_contract import (
    MATCH_JOIN_KEYS,
    ROUND_JOIN_KEYS,
    TACTICS_CONTRACT,
    resolve_player_identity_token,
)


ROUND_TEAM_KEYS = [*ROUND_JOIN_KEYS, "team", "clan_name"]
MART_ASSET_NAMES = (
    "economy_mart",
    "tempo_decision_mart",
    "utility_mart",
    "postplant_mart",
)
MART_COLUMNS = {
    asset_name: [column["name"] for column in TACTICS_CONTRACT["assets"][asset_name]["columns"]]
    for asset_name in MART_ASSET_NAMES
}
MART_PARTITION_KEYS = {
    asset_name: TACTICS_CONTRACT["assets"][asset_name]["partition_keys"]
    for asset_name in MART_ASSET_NAMES
}
MART_REQUIRED_SOURCE_TABLES = (
    "match_metadata",
    "round_events",
    "freeze_events",
    "bomb_plant_events",
    "bomb_defuses",
    "kill_events",
    "player_states",
    "team_states",
    "economy_events",
    "grenade_events",
)
ECON_SCENARIO_BUCKETS = TACTICS_CONTRACT["scenario_rules"]["econ_scenario"]["buckets"]
RUSH_COMMIT_WINDOW = TACTICS_CONTRACT["scenario_rules"]["rush"]["site_commit_window_seconds"]
RUSH_CONVERGENCE_WINDOW = TACTICS_CONTRACT["scenario_rules"]["rush"]["convergence_window_seconds"]
RUSH_MIN_PLAYERS = TACTICS_CONTRACT["scenario_rules"]["rush"]["min_t_players"]
OPENING_DUEL_WINDOW = TACTICS_CONTRACT["scenario_rules"]["opening_duel_loss_ct"]["analysis_window_seconds"]
SCORE_PRESSURE_THRESHOLD = TACTICS_CONTRACT["scenario_rules"]["score_pressure"]["threshold"]
GENERIC_ALIASES = TACTICS_CONTRACT["map_semantics"]["generic_aliases"]

_ALIAS_TO_BUCKET: dict[str, str] = {}
for bucket_name, aliases in GENERIC_ALIASES.items():
    _ALIAS_TO_BUCKET[bucket_name] = bucket_name
    for alias in aliases:
        _ALIAS_TO_BUCKET[alias] = bucket_name


def _slugify_bucket(value: Any) -> str:
    normalized = re.sub(r"[^a-z0-9]+", " ", str(value).strip().lower())
    return " ".join(normalized.split())


def _normalize_bucket(value: Any) -> str | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None

    text = str(value).strip()
    if not text:
        return None

    upper = text.upper()
    if upper in {"A", "SITE A", "BOMBSITE A"}:
        return "site_A"
    if upper in {"B", "SITE B", "BOMBSITE B"}:
        return "site_B"

    slug = _slugify_bucket(text).replace("_", " ")
    if slug in _ALIAS_TO_BUCKET:
        return _ALIAS_TO_BUCKET[slug]

    compact = slug.replace(" ", "")
    if compact in {"sitea", "bombsitea"}:
        return "site_A"
    if compact in {"siteb", "bombsiteb"}:
        return "site_B"
    return None


def _normalize_bucket_series(frame: pd.DataFrame, preferred_columns: Sequence[str], output_column: str) -> pd.DataFrame:
    working = frame.copy()
    values = []
    for row in working.to_dict("records"):
        bucket = None
        for column in preferred_columns:
            if column in row:
                bucket = _normalize_bucket(row.get(column))
                if bucket:
                    break
        values.append(bucket)
    working[output_column] = values
    return working


def _build_round_team_base(round_index: pd.DataFrame, lineup_index: pd.DataFrame) -> pd.DataFrame:
    round_columns = [
        "match_date",
        "match_id",
        "map_partition",
        "map_name",
        "round_num",
        "round_index",
        "freeze_end_tick",
        "bomb_planted",
        "bomb_site",
        "winning_side",
        "first_kill_tick",
        "first_kill_attacker_side",
        "first_kill_victim_side",
        "t_score_start",
        "ct_score_start",
        "t_clan_name",
        "ct_clan_name",
    ]
    round_frame = round_index[round_columns].copy()
    ct_frame = round_frame.rename(columns={"ct_clan_name": "clan_name", "t_clan_name": "opponent_clan_name"})
    ct_frame["team"] = "CT"
    t_frame = round_frame.rename(columns={"t_clan_name": "clan_name", "ct_clan_name": "opponent_clan_name"})
    t_frame["team"] = "T"

    base = pd.concat([ct_frame, t_frame], ignore_index=True)
    base = base.merge(
        lineup_index[["match_id", "map_partition", "clan_name", "team", "lineup_id", "lineup_index"]],
        on=["match_id", "map_partition", "clan_name", "team"],
        how="left",
    )
    if base["lineup_id"].isna().any():
        missing = int(base["lineup_id"].isna().sum())
        raise ExtractionError(f"Unable to resolve lineup_index rows for {missing} round/team rows.")
    return base


def _player_token(record: Mapping[str, Any]) -> str:
    try:
        return resolve_player_identity_token(record)
    except ValueError:
        fallback = str(record.get("player_name") or record.get("player_id") or "").strip()
        if fallback:
            return f"player:{fallback}"
        raise


def _group_first(frame: pd.DataFrame, group_columns: Sequence[str], sort_columns: Sequence[str]) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()
    ordered = frame.sort_values([*group_columns, *sort_columns]).copy()
    return ordered.groupby(list(group_columns), as_index=False).first()


def _select_snapshot_at_or_after(
    frame: pd.DataFrame,
    group_columns: Sequence[str],
    reference_frame: pd.DataFrame,
    reference_column: str,
) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()

    merged = frame.merge(reference_frame[list(group_columns) + [reference_column]], on=list(group_columns), how="inner")
    available_after = merged.loc[merged["tick"] >= merged[reference_column]].copy()
    selected = _group_first(available_after, group_columns, ["tick"]) if not available_after.empty else pd.DataFrame()

    selected_groups = (
        selected[list(group_columns)].drop_duplicates()
        if not selected.empty
        else pd.DataFrame(columns=list(group_columns))
    )
    missing_groups = reference_frame[list(group_columns)].drop_duplicates().merge(
        selected_groups,
        on=list(group_columns),
        how="left",
        indicator=True,
    )
    missing_groups = missing_groups.loc[missing_groups["_merge"] == "left_only", list(group_columns)]
    if not missing_groups.empty:
        fallback = frame.merge(missing_groups, on=list(group_columns), how="inner")
        fallback = _group_first(fallback, group_columns, ["tick"])
        selected = pd.concat([selected, fallback], ignore_index=True)

    return selected.reset_index(drop=True)


def _resolve_team_snapshot(team_states: pd.DataFrame, round_team_base: pd.DataFrame) -> pd.DataFrame:
    _require_columns(
        team_states,
        "team_states",
        ["match_id", "map_partition", "round_num", "team", "clan_name", "tick", "team_money", "equipment_value", "alive_players"],
    )
    reference = round_team_base[ROUND_TEAM_KEYS + ["freeze_end_tick"]].dropna(subset=["freeze_end_tick"]).drop_duplicates()
    if reference.empty:
        return pd.DataFrame(columns=[*ROUND_TEAM_KEYS, "team_money", "equipment_value", "alive_players"])
    return _select_snapshot_at_or_after(team_states, ROUND_TEAM_KEYS, reference, "freeze_end_tick")


def _resolve_contact_snapshot(team_states: pd.DataFrame, round_team_base: pd.DataFrame) -> pd.DataFrame:
    reference = round_team_base[ROUND_TEAM_KEYS + ["first_kill_tick"]].dropna(subset=["first_kill_tick"]).drop_duplicates()
    if reference.empty:
        return pd.DataFrame(columns=[*ROUND_TEAM_KEYS, "alive_players"])
    return _select_snapshot_at_or_after(team_states, ROUND_TEAM_KEYS, reference, "first_kill_tick")


def _resolve_plant_snapshot(team_states: pd.DataFrame, planted_round_team_base: pd.DataFrame) -> pd.DataFrame:
    reference = planted_round_team_base[ROUND_TEAM_KEYS + ["plant_tick"]].drop_duplicates()
    if reference.empty:
        return pd.DataFrame(columns=[*ROUND_TEAM_KEYS, "team_money", "alive_players"])
    return _select_snapshot_at_or_after(team_states, ROUND_TEAM_KEYS, reference, "plant_tick")


def _score_diff_for_team(row: pd.Series) -> float:
    if row["team"] == "CT":
        return float(row["ct_score_start"] - row["t_score_start"])
    return float(row["t_score_start"] - row["ct_score_start"])


def _econ_scenario_bucket(equipment_value: Any) -> str:
    numeric = pd.to_numeric(equipment_value, errors="coerce")
    value = 0 if pd.isna(numeric) else int(numeric)
    for bucket in ECON_SCENARIO_BUCKETS:
        lower = int(bucket["min_inclusive"])
        upper = bucket["max_exclusive"]
        if value >= lower and (upper is None or value < int(upper)):
            return str(bucket["label"])
    return str(ECON_SCENARIO_BUCKETS[-1]["label"])


def _build_team_history_metrics(economy_frame: pd.DataFrame) -> pd.DataFrame:
    ordered = economy_frame.sort_values(["match_id", "map_partition", "team", "round_num"]).copy()
    ordered["econ_scenario_bucket"] = ordered["equipment_value"].map(_econ_scenario_bucket)
    ordered["win_flag"] = ordered["winning_side"] == ordered["team"]
    transitions: list[str] = []
    streaks: list[str] = []

    for _, group in ordered.groupby(["match_id", "map_partition", "team"], sort=False):
        tiers = group["econ_scenario_bucket"].tolist()
        wins = group["win_flag"].tolist()
        for index in range(len(group)):
            start = max(0, index - 3)
            prior = tiers[start:index]
            transitions.append("->".join(prior) if prior else "start")

            if index == 0:
                streaks.append("round_1")
                continue

            streak_value = wins[index - 1]
            streak_length = 1
            back = index - 2
            while back >= 0 and wins[back] == streak_value:
                streak_length += 1
                back -= 1
            label = "won" if streak_value else "lost"
            streaks.append(f"{label}_{streak_length}")

    ordered["prior_3_round_econ_transition"] = transitions
    ordered["streak_state"] = streaks
    return ordered


def _summarize_buy_composition(economy_events: pd.DataFrame) -> pd.DataFrame:
    if economy_events.empty:
        return pd.DataFrame(columns=[*ROUND_TEAM_KEYS, "buy_composition"])

    _require_columns(
        economy_events,
        "economy_events",
        ["match_id", "map_partition", "round_num", "team", "clan_name"],
    )
    category_column = None
    for candidate in ("item_category", "purchase_type", "item_name", "loadout_category"):
        if candidate in economy_events.columns:
            category_column = candidate
            break
    if category_column is None:
        raise ExtractionError("economy_events requires one of item_category, purchase_type, item_name, or loadout_category.")

    working = economy_events.copy()
    working[category_column] = working[category_column].fillna("unknown").astype(str).str.strip().str.lower()
    compositions = []
    for group_key, frame in working.groupby(ROUND_TEAM_KEYS, sort=True, dropna=False):
        counts = frame[category_column].value_counts().sort_index()
        value = "|".join(f"{name}:{int(count)}" for name, count in counts.items())
        compositions.append({**dict(zip(ROUND_TEAM_KEYS, group_key)), "buy_composition": value})
    return pd.DataFrame(compositions)


def _build_player_positions(player_states: pd.DataFrame) -> pd.DataFrame:
    _require_columns(
        player_states,
        "player_states",
        ["match_id", "map_partition", "round_num", "team", "clan_name", "tick", "player_hltv_id", "steam_id_64"],
    )
    location_columns = [column for column in ("map_semantic_bucket", "player_last_place_name", "last_place_name", "location") if column in player_states.columns]
    if not location_columns:
        raise ExtractionError("player_states requires a map bucket or place-name column for mart materialization.")

    positions = _normalize_bucket_series(player_states, location_columns, "map_bucket")
    positions["player_token"] = positions.apply(_player_token, axis=1)
    positions["tick"] = pd.to_numeric(positions["tick"], errors="coerce")
    positions = positions.dropna(subset=["tick"]).copy()
    return positions


def _build_rush_signatures(round_index: pd.DataFrame, player_positions: pd.DataFrame) -> pd.DataFrame:
    signatures = []
    t_positions = player_positions.loc[player_positions["team"] == "T"].copy()
    round_lookup = round_index.set_index(ROUND_JOIN_KEYS)

    for round_key, frame in t_positions.groupby(ROUND_JOIN_KEYS, sort=True, dropna=False):
        round_row = round_lookup.loc[round_key] if round_key in round_lookup.index else None
        if round_row is None or pd.isna(round_row["freeze_end_tick"]):
            continue

        freeze_end_tick = float(round_row["freeze_end_tick"])
        entries = frame.loc[
            frame["map_bucket"].isin({"site_A", "site_B"}) & (frame["tick"] >= freeze_end_tick)
        ].copy()
        site_commit_seconds = None
        rush_flag = False
        for site_bucket, site_frame in entries.groupby("map_bucket", sort=True):
            first_tick = float(site_frame["tick"].min())
            if site_commit_seconds is None or first_tick < site_commit_seconds:
                site_commit_seconds = first_tick
            converged = site_frame.loc[site_frame["tick"] <= first_tick + RUSH_CONVERGENCE_WINDOW, "player_token"].nunique()
            if first_tick - freeze_end_tick <= RUSH_COMMIT_WINDOW and converged >= RUSH_MIN_PLAYERS:
                rush_flag = True

        signatures.append(
            {
                "match_id": round_key[0],
                "map_partition": round_key[1],
                "round_num": round_key[2],
                "freeze_end_to_site_commit_seconds": (
                    None if site_commit_seconds is None else float(site_commit_seconds - freeze_end_tick)
                ),
                "scenario_rush": rush_flag,
            }
        )

    return pd.DataFrame(signatures)


def _site_letter(bucket: str | None) -> str | None:
    if bucket in {"site_A", "approach_A"}:
        return "A"
    if bucket in {"site_B", "approach_B"}:
        return "B"
    return None


def _dominant_bucket(frame: pd.DataFrame) -> str | None:
    if frame.empty:
        return None
    counts = frame["map_bucket"].fillna("unknown").value_counts()
    return str(sorted(counts[counts == counts.max()].index)[0])


def _build_opening_loss_response(round_index: pd.DataFrame, player_positions: pd.DataFrame) -> pd.DataFrame:
    records = []
    ct_positions = player_positions.loc[player_positions["team"] == "CT"].copy()
    for round_key, round_row in round_index.set_index(ROUND_JOIN_KEYS).iterrows():
        if round_row["first_kill_victim_side"] != "CT" or pd.isna(round_row["first_kill_tick"]):
            continue
        kill_tick = float(round_row["first_kill_tick"])
        frame = ct_positions.loc[
            (ct_positions["match_id"] == round_key[0])
            & (ct_positions["map_partition"] == round_key[1])
            & (ct_positions["round_num"] == round_key[2])
        ].copy()
        if frame.empty:
            response = "not_observed"
        else:
            pre = _dominant_bucket(frame.loc[frame["tick"] <= kill_tick])
            post = _dominant_bucket(frame.loc[(frame["tick"] >= kill_tick) & (frame["tick"] <= kill_tick + OPENING_DUEL_WINDOW)])
            if _site_letter(pre) and _site_letter(post) and _site_letter(pre) != _site_letter(post):
                response = "rotate"
            elif post in {"site_A", "site_B", "approach_A", "approach_B"}:
                response = "contest"
            else:
                response = "stabilize"
        records.append(
            {
                "match_id": round_key[0],
                "map_partition": round_key[1],
                "round_num": round_key[2],
                "commit_after_opening_loss": response,
            }
        )
    return pd.DataFrame(records)


def _build_t_disadvantage(contact_snapshots: pd.DataFrame) -> pd.DataFrame:
    if contact_snapshots.empty:
        return pd.DataFrame(columns=ROUND_JOIN_KEYS + ["scenario_t_disadvantage_bucket"])
    alive = contact_snapshots.pivot_table(
        index=ROUND_JOIN_KEYS,
        columns="team",
        values="alive_players",
        aggfunc="first",
    ).reset_index()
    t_alive = alive["T"] if "T" in alive.columns else pd.Series(0, index=alive.index, dtype="float64")
    ct_alive = alive["CT"] if "CT" in alive.columns else pd.Series(0, index=alive.index, dtype="float64")
    alive["alive_diff"] = t_alive.fillna(0) - ct_alive.fillna(0)

    def _bucket(value: float) -> str | None:
        if value == -1:
            return "minus_1"
        if value == -2:
            return "minus_2"
        if value <= -3:
            return "minus_3_or_worse"
        return None

    alive["scenario_t_disadvantage_bucket"] = alive["alive_diff"].map(_bucket)
    return alive[ROUND_JOIN_KEYS + ["scenario_t_disadvantage_bucket"]]


def _build_temporal_contact_metrics(round_index: pd.DataFrame) -> pd.DataFrame:
    metrics = round_index[ROUND_JOIN_KEYS + ["freeze_end_tick", "first_kill_tick", "first_kill_victim_side"]].copy()
    metrics["first_contact_seconds"] = metrics["first_kill_tick"] - metrics["freeze_end_tick"]
    metrics["first_contact_seconds"] = metrics["first_contact_seconds"].where(~metrics["first_contact_seconds"].isna(), None)
    metrics["opening_duel_loss_ct_round"] = metrics["first_kill_victim_side"] == "CT"
    return metrics[ROUND_JOIN_KEYS + ["first_contact_seconds", "opening_duel_loss_ct_round"]]


def _build_grenade_frame(grenade_events: pd.DataFrame) -> pd.DataFrame:
    _require_columns(
        grenade_events,
        "grenade_events",
        ["match_id", "map_partition", "round_num", "team", "clan_name", "tick", "grenade_type"],
    )
    origin_columns = [column for column in ("throw_origin_bucket", "throw_origin", "thrower_last_place_name") if column in grenade_events.columns]
    landing_columns = [column for column in ("landing_bucket", "landing_place_name", "landing_location") if column in grenade_events.columns]
    if not origin_columns or not landing_columns:
        raise ExtractionError("grenade_events requires origin and landing columns for utility/postplant marts.")

    grenades = _normalize_bucket_series(grenade_events, origin_columns, "throw_origin_bucket")
    grenades = _normalize_bucket_series(grenades, landing_columns, "landing_bucket")
    grenades["tick"] = pd.to_numeric(grenades["tick"], errors="coerce")
    grenades["grenade_type"] = grenades["grenade_type"].astype(str).str.strip().str.lower()
    return grenades.dropna(subset=["tick"]).copy()


def _utility_timing_bucket(row: Mapping[str, Any]) -> str:
    plant_tick = row.get("plant_tick")
    if plant_tick is not None and not pd.isna(plant_tick) and row["tick"] >= plant_tick:
        return "postplant"
    freeze_end_tick = row.get("freeze_end_tick")
    if freeze_end_tick is None or pd.isna(freeze_end_tick):
        return "unknown"
    delta = float(row["tick"] - freeze_end_tick)
    if delta <= 10:
        return "early"
    if delta <= RUSH_COMMIT_WINDOW:
        return "execute"
    return "late"


def _mode_or_unknown(series: pd.Series) -> str:
    if series.empty:
        return "unknown"
    counts = series.fillna("unknown").astype(str).value_counts()
    return str(sorted(counts[counts == counts.max()].index)[0])


def _build_utility_mart(
    round_team_base: pd.DataFrame,
    round_index: pd.DataFrame,
    planted_rounds: pd.DataFrame,
    grenade_frame: pd.DataFrame,
) -> tuple[pd.DataFrame, dict[str, int]]:
    round_enrichment = round_index[ROUND_JOIN_KEYS + ["freeze_end_tick"]].copy()
    enriched = grenade_frame.merge(round_enrichment, on=ROUND_JOIN_KEYS, how="left")
    enriched = enriched.merge(
        planted_rounds.rename(columns={"bomb_site": "planted_site"}),
        on=ROUND_JOIN_KEYS,
        how="left",
    )
    enriched["timing_window"] = enriched.apply(_utility_timing_bucket, axis=1)
    team_totals = (
        enriched.groupby(ROUND_TEAM_KEYS, as_index=False)["grenade_type"]
        .count()
        .rename(columns={"grenade_type": "team_grenade_total"})
    )
    field_smoke_share = 0.0
    if not enriched.empty:
        field_smoke_share = float((enriched["grenade_type"] == "smoke").sum()) / float(len(enriched))

    utility_rows: list[dict[str, Any]] = []
    for group_key, frame in enriched.groupby([*ROUND_TEAM_KEYS, "grenade_type"], sort=True, dropna=False):
        team_round_total = int(team_totals.loc[
            (team_totals["match_id"] == group_key[0])
            & (team_totals["map_partition"] == group_key[1])
            & (team_totals["round_num"] == group_key[2])
            & (team_totals["team"] == group_key[3])
            & (team_totals["clan_name"] == group_key[4]),
            "team_grenade_total",
        ].iloc[0])
        grenade_count = int(len(frame))
        landing_bucket = _mode_or_unknown(frame["landing_bucket"])
        site_target_bucket = landing_bucket if landing_bucket in {"site_A", "site_B"} else _normalize_bucket(frame["planted_site"].iloc[0]) or "unknown"
        site_target_density = float((frame["landing_bucket"] == site_target_bucket).sum()) / float(grenade_count)
        smoke_share = float(((frame["grenade_type"] == "smoke").sum()) / float(team_round_total)) if team_round_total else 0.0
        utility_rows.append(
            {
                "match_id": group_key[0],
                "map_partition": group_key[1],
                "round_num": group_key[2],
                "team": group_key[3],
                "clan_name": group_key[4],
                "grenade_type": group_key[5],
                "grenade_count": grenade_count,
                "throw_origin_bucket": _mode_or_unknown(frame["throw_origin_bucket"]),
                "landing_bucket": landing_bucket,
                "timing_window": _mode_or_unknown(frame["timing_window"]),
                "site_target_bucket": site_target_bucket,
                "site_target_density": site_target_density,
                "flash_pattern": (
                    "entry"
                    if group_key[5] == "flash" and _mode_or_unknown(frame["timing_window"]) in {"early", "execute"}
                    else ("support" if group_key[5] == "flash" else "none")
                ),
                "smoke_share_vs_field": smoke_share - field_smoke_share,
            }
        )

    utility = pd.DataFrame(utility_rows)
    if utility.empty:
        utility = pd.DataFrame(columns=MART_COLUMNS["utility_mart"])
    else:
        utility = utility.merge(
            round_team_base[ROUND_TEAM_KEYS + ["match_date", "lineup_id", "lineup_index"]],
            on=ROUND_TEAM_KEYS,
            how="left",
        )
        utility = utility[MART_COLUMNS["utility_mart"]].sort_values(
            ["match_id", "map_partition", "round_num", "team", "grenade_type"]
        ).reset_index(drop=True)
    return utility, {"row_count": int(len(utility))}


def _build_retake_signature(
    planted_rounds: pd.DataFrame,
    player_positions: pd.DataFrame,
) -> pd.DataFrame:
    records = []
    ct_positions = player_positions.loc[player_positions["team"] == "CT"].copy()
    for _, planted_row in planted_rounds.iterrows():
        planted_site = _normalize_bucket(planted_row["bomb_site"])
        plant_tick = float(planted_row["plant_tick"])
        frame = ct_positions.loc[
            (ct_positions["match_id"] == planted_row["match_id"])
            & (ct_positions["map_partition"] == planted_row["map_partition"])
            & (ct_positions["round_num"] == planted_row["round_num"])
        ].sort_values(["player_token", "tick"])

        earliest_tick = None
        path_bucket = None
        for player_token, player_frame in frame.groupby("player_token", sort=False):
            player_frame = player_frame.reset_index(drop=True)
            for idx, state in player_frame.iterrows():
                if float(state["tick"]) < plant_tick or state["map_bucket"] != planted_site:
                    continue
                prior_frame = player_frame.loc[player_frame["tick"] < state["tick"]]
                prior_bucket = _mode_or_unknown(prior_frame.tail(1)["map_bucket"]) if not prior_frame.empty else "unknown"
                if prior_bucket != planted_site:
                    if earliest_tick is None or float(state["tick"]) < earliest_tick:
                        earliest_tick = float(state["tick"])
                        path_bucket = prior_bucket
                    break

        records.append(
            {
                "match_id": planted_row["match_id"],
                "map_partition": planted_row["map_partition"],
                "round_num": planted_row["round_num"],
                "ct_reentry_seconds": None if earliest_tick is None else float(earliest_tick - plant_tick),
                "retake_path_bucket": path_bucket,
            }
        )

    return pd.DataFrame(records)


def _alive_disadvantage_bucket(own_alive: Any, opp_alive: Any) -> str:
    own_numeric = pd.to_numeric(own_alive, errors="coerce")
    opp_numeric = pd.to_numeric(opp_alive, errors="coerce")
    own_value = 0 if pd.isna(own_numeric) else int(own_numeric)
    opp_value = 0 if pd.isna(opp_numeric) else int(opp_numeric)
    diff = own_value - opp_value
    if diff <= -2:
        return "minus_2_or_worse"
    if diff == -1:
        return "minus_1"
    return "even_or_ahead"


def _build_postplant_mart(
    round_team_base: pd.DataFrame,
    round_index: pd.DataFrame,
    planted_rounds: pd.DataFrame,
    grenade_frame: pd.DataFrame,
    team_states: pd.DataFrame,
    player_positions: pd.DataFrame,
) -> tuple[pd.DataFrame, dict[str, int]]:
    if planted_rounds.empty:
        return pd.DataFrame(columns=MART_COLUMNS["postplant_mart"]), {"row_count": 0}

    reentries = _build_retake_signature(planted_rounds, player_positions)
    postplant_grenades = grenade_frame.merge(planted_rounds[ROUND_JOIN_KEYS + ["plant_tick"]], on=ROUND_JOIN_KEYS, how="inner")
    postplant_grenades = postplant_grenades.loc[postplant_grenades["tick"] >= postplant_grenades["plant_tick"]]
    postplant_counts = (
        postplant_grenades.groupby(ROUND_TEAM_KEYS, as_index=False)["grenade_type"]
        .count()
        .rename(columns={"grenade_type": "postplant_utility_count"})
    )

    base = round_team_base.merge(planted_rounds[ROUND_JOIN_KEYS + ["plant_tick"]], on=ROUND_JOIN_KEYS, how="inner")
    team_snapshots = _resolve_plant_snapshot(team_states, base)
    base = base.merge(reentries, on=ROUND_JOIN_KEYS, how="left")
    base = base.merge(
        team_snapshots[ROUND_TEAM_KEYS + ["team_money", "alive_players"]],
        on=ROUND_TEAM_KEYS,
        how="left",
    )
    opponent = team_snapshots[ROUND_TEAM_KEYS + ["team_money", "alive_players"]].rename(
        columns={
            "team": "opponent_team",
            "clan_name": "opponent_clan_name",
            "team_money": "opponent_team_money",
            "alive_players": "opponent_alive_players",
        }
    )
    base = base.merge(
        opponent,
        on=["match_id", "map_partition", "round_num", "opponent_clan_name"],
        how="left",
    )
    base = base.merge(postplant_counts, on=ROUND_TEAM_KEYS, how="left")
    base["postplant_utility_count"] = base["postplant_utility_count"].fillna(0).astype(int)
    base["planted_site_bucket"] = base["bomb_site"].map(_normalize_bucket)
    base["scenario_retake"] = (base["team"] == "CT") & base["ct_reentry_seconds"].notna()
    base["retake_decision"] = base.apply(
        lambda row: "retake"
        if row["team"] == "CT" and row["scenario_retake"]
        else ("save" if row["team"] == "CT" else "hold"),
        axis=1,
    )
    base["alive_disadvantage_bucket"] = base.apply(
        lambda row: _alive_disadvantage_bucket(row["alive_players"], row["opponent_alive_players"]),
        axis=1,
    )
    base["economy_disadvantage_flag"] = (
        pd.to_numeric(base["team_money"], errors="coerce").fillna(0)
        < pd.to_numeric(base["opponent_team_money"], errors="coerce").fillna(0)
    )
    base.loc[base["team"] != "CT", ["ct_reentry_seconds", "retake_path_bucket"]] = [None, None]

    postplant = base[
        [
            "match_id",
            "map_partition",
            "match_date",
            "round_num",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "scenario_retake",
            "planted_site_bucket",
            "ct_reentry_seconds",
            "retake_path_bucket",
            "postplant_utility_count",
            "retake_decision",
            "alive_disadvantage_bucket",
            "economy_disadvantage_flag",
        ]
    ].copy()
    postplant = postplant[MART_COLUMNS["postplant_mart"]].sort_values(
        ["match_id", "map_partition", "round_num", "team"]
    ).reset_index(drop=True)
    return postplant, {"row_count": int(len(postplant)), "ct_retake_rows": int(postplant["scenario_retake"].sum())}


def build_tactics_marts(source_tables: Mapping[str, pd.DataFrame]) -> tuple[dict[str, pd.DataFrame], dict[str, dict[str, int]]]:
    round_index, _ = build_round_index(source_tables)
    lineup_index, _ = build_lineup_index(source_tables)
    round_team_base = _build_round_team_base(round_index, lineup_index)
    planted_rounds = round_index.loc[
        round_index["bomb_planted"].fillna(False),
        ROUND_JOIN_KEYS + ["plant_tick", "bomb_site"],
    ].drop_duplicates()

    player_positions = _build_player_positions(source_tables["player_states"])
    team_snapshots = _resolve_team_snapshot(source_tables["team_states"], round_team_base)
    contact_snapshots = _resolve_contact_snapshot(source_tables["team_states"], round_team_base)
    rush_signatures = _build_rush_signatures(round_index, player_positions)
    opening_loss_response = _build_opening_loss_response(round_index, player_positions)
    t_disadvantage = _build_t_disadvantage(contact_snapshots)
    temporal_metrics = _build_temporal_contact_metrics(round_index)
    buy_composition = _summarize_buy_composition(source_tables["economy_events"])
    grenade_frame = _build_grenade_frame(source_tables["grenade_events"])

    economy = round_team_base.merge(
        team_snapshots[ROUND_TEAM_KEYS + ["team_money", "equipment_value"]],
        on=ROUND_TEAM_KEYS,
        how="left",
    )
    economy = economy.merge(buy_composition, on=ROUND_TEAM_KEYS, how="left")
    economy = economy.merge(rush_signatures, on=ROUND_JOIN_KEYS, how="left")
    economy["team_money"] = pd.to_numeric(economy["team_money"], errors="coerce").fillna(0).astype(int)
    economy["equipment_value"] = pd.to_numeric(economy["equipment_value"], errors="coerce").fillna(0).astype(int)
    economy["buy_composition"] = economy["buy_composition"].fillna("unknown")
    economy["econ_scenario_bucket"] = economy["equipment_value"].map(_econ_scenario_bucket)
    economy["score_diff"] = economy.apply(_score_diff_for_team, axis=1)
    economy["scenario_score_pressure"] = economy["score_diff"] <= SCORE_PRESSURE_THRESHOLD
    economy["scenario_rush"] = economy["scenario_rush"].fillna(False).astype(bool)

    postplant, postplant_report = _build_postplant_mart(
        round_team_base,
        round_index,
        planted_rounds,
        grenade_frame,
        source_tables["team_states"],
        player_positions,
    )
    low_money_postplant = postplant.loc[postplant["team"] == "CT", ROUND_TEAM_KEYS + ["retake_decision"]].rename(
        columns={"retake_decision": "retake_decision_under_econ_scenario"}
    )
    economy = economy.merge(low_money_postplant, on=ROUND_TEAM_KEYS, how="left")
    economy["retake_decision_under_econ_scenario"] = economy["retake_decision_under_econ_scenario"].fillna("not_applicable")
    economy = _build_team_history_metrics(economy)
    economy = economy[
        [
            "match_id",
            "map_partition",
            "match_date",
            "round_num",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "econ_scenario_bucket",
            "scenario_score_pressure",
            "scenario_rush",
            "team_money",
            "equipment_value",
            "buy_composition",
            "prior_3_round_econ_transition",
            "streak_state",
            "retake_decision_under_econ_scenario",
        ]
    ].copy()
    economy = economy[MART_COLUMNS["economy_mart"]].sort_values(["match_id", "map_partition", "round_num", "team"]).reset_index(drop=True)

    tempo = round_team_base.merge(rush_signatures, on=ROUND_JOIN_KEYS, how="left")
    tempo = tempo.merge(temporal_metrics, on=ROUND_JOIN_KEYS, how="left")
    tempo = tempo.merge(t_disadvantage, on=ROUND_JOIN_KEYS, how="left")
    tempo = tempo.merge(opening_loss_response, on=ROUND_JOIN_KEYS, how="left")
    tempo["score_pressure_delta"] = tempo.apply(_score_diff_for_team, axis=1)
    tempo["scenario_score_pressure"] = tempo["score_pressure_delta"] <= SCORE_PRESSURE_THRESHOLD
    tempo["scenario_rush"] = tempo["scenario_rush"].fillna(False).astype(bool)
    tempo["scenario_opening_duel_loss_ct"] = (
        tempo["opening_duel_loss_ct_round"].fillna(False).astype(bool) & (tempo["team"] == "CT")
    )
    tempo.loc[tempo["team"] != "T", "scenario_t_disadvantage_bucket"] = None
    tempo["commit_after_opening_loss"] = tempo.apply(
        lambda row: row["commit_after_opening_loss"]
        if row["scenario_opening_duel_loss_ct"]
        else "not_applicable",
        axis=1,
    )
    tempo["disadvantage_response_label"] = tempo.apply(
        lambda row: (
            "force_commit"
            if row["team"] == "T"
            and pd.notna(row["scenario_t_disadvantage_bucket"])
            and bool(row["scenario_rush"])
            else ("regroup" if row["team"] == "T" and pd.notna(row["scenario_t_disadvantage_bucket"]) else "not_applicable")
        ),
        axis=1,
    )
    tempo = tempo[
        [
            "match_id",
            "map_partition",
            "match_date",
            "round_num",
            "lineup_id",
            "lineup_index",
            "clan_name",
            "team",
            "scenario_rush",
            "scenario_opening_duel_loss_ct",
            "scenario_score_pressure",
            "scenario_t_disadvantage_bucket",
            "freeze_end_to_site_commit_seconds",
            "first_contact_seconds",
            "commit_after_opening_loss",
            "disadvantage_response_label",
            "score_pressure_delta",
        ]
    ].copy()
    tempo = tempo[MART_COLUMNS["tempo_decision_mart"]].sort_values(["match_id", "map_partition", "round_num", "team"]).reset_index(drop=True)

    utility, utility_report = _build_utility_mart(round_team_base, round_index, planted_rounds, grenade_frame)
    reports = {
        "economy_mart": {
            "row_count": int(len(economy)),
            "full_eco_rows": int((economy["econ_scenario_bucket"] == "full_eco").sum()),
            "semi_eco_rows": int((economy["econ_scenario_bucket"] == "semi_eco").sum()),
            "semi_buy_rows": int((economy["econ_scenario_bucket"] == "semi_buy").sum()),
            "full_buy_rows": int((economy["econ_scenario_bucket"] == "full_buy").sum()),
            "rush_rows": int(economy["scenario_rush"].sum()),
        },
        "tempo_decision_mart": {
            "row_count": int(len(tempo)),
            "score_pressure_rows": int(tempo["scenario_score_pressure"].sum()),
            "opening_duel_loss_ct_rows": int(tempo["scenario_opening_duel_loss_ct"].sum()),
        },
        "utility_mart": utility_report,
        "postplant_mart": postplant_report,
    }
    return {
        "economy_mart": economy,
        "tempo_decision_mart": tempo,
        "utility_mart": utility,
        "postplant_mart": postplant,
    }, reports


@dataclass
class TacticsMartRunner:
    source: ExtractionSource
    writer: CsvAssetWriter

    def run(self, *, mode: str, partition_filter: PartitionFilter | None = None) -> ExtractionRunResult:
        if mode not in {"full", "incremental"}:
            raise ExtractionError(f"Unsupported mart mode '{mode}'. Expected 'full' or 'incremental'.")

        effective_filter = partition_filter or PartitionFilter()
        if mode == "incremental":
            effective_filter.require_explicit_incremental_scope()

        source_tables = {
            table_name: self.source.read_table(table_name, effective_filter)
            for table_name in MART_REQUIRED_SOURCE_TABLES
        }
        source_tables = _apply_cross_table_partition_scope(source_tables, effective_filter)
        marts, reports = build_tactics_marts(source_tables)

        assets: dict[str, ExtractionAssetResult] = {}
        for asset_name, frame in marts.items():
            output_path = self.writer.write_asset(
                asset_name,
                frame,
                list(MART_PARTITION_KEYS[asset_name]) + ["round_num", "team"],
                mode,
                effective_filter,
            )
            assets[asset_name] = ExtractionAssetResult(
                asset_name=asset_name,
                row_count=len(frame),
                output_path=output_path,
                completeness_report=reports[asset_name],
            )

        return ExtractionRunResult(mode=mode, partition_filter=effective_filter, assets=assets)


def build_csv_mart_runner(source_dir: str, output_dir: str) -> TacticsMartRunner:
    return TacticsMartRunner(
        source=CsvDirectorySource(Path(source_dir)),
        writer=CsvAssetWriter(Path(output_dir)),
    )
