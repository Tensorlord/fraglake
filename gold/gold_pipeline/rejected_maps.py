from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ClanIdentitySourceColumn:
    table_name: str
    column_name: str
    required_when_sql: str | None = None
    required_columns: tuple[str, ...] = ()

    @property
    def columns_required_for_detection(self) -> tuple[str, ...]:
        return (self.column_name, *self.required_columns)


# ---------------------------------------------------------------------------
# CLAN_IDENTITY_SOURCE_COLUMNS — the single canonical definition of the
# blank-clan-identity quarantine (15 entries / 10 silver tables).
#
# SSOT artifact: silver.dq_rejected_maps
#   Produced ONCE by the silver pipeline from this exact column set, then read
#   by gold (macros/gold_rejected_maps.sql via delta_scan, and
#   models/marts/gold/gold_rejected_maps_keys.sql via source('silver',
#   'dq_rejected_maps')).  Gold no longer re-derives the 15 legs.
#
# HARD ORDERING REQUIREMENT (silver-first; no fallback in gold):
#   silver.dq_rejected_maps MUST be produced by the silver pipeline AND be
#   registered/visible to Trino BEFORE any gold build that uses the macro or
#   the keys model.  There is intentionally NO re-derivation fallback in gold —
#   if the table is absent/unregistered, gold builds will fail fast rather than
#   silently quarantine nothing.  Sequence: run silver -> sync Trino metadata
#   for silver.dq_rejected_maps -> run gold.
#
# CROSS-REPO DRIFT RISK (keep in sync — no shared module):
#   The silver port lives in databricks_cs_transformations at
#   pipeline/rejected_maps_dq.py and MUST be kept byte-identical to THIS tuple
#   (same 15 columns / 10 tables / same required_when_sql predicates).  There is
#   no shared importable module across the two repos, so any change here (a new
#   source column, a predicate edit) must be mirrored there in the same change
#   set.  tests/test_dbt_sources_and_macros.py pins this set's content
#   (membership + predicate snapshot) on the gold side.
#
# The Trino control-plane refresh helpers that used to live in
# this module (``resolve_existing_clan_identity_columns`` /
# ``build_rejected_maps_refresh_sql``, which read/wrote
# ``main.logs.gold_rejected_maps`` via the retired ``GoldLocalOrchestrator``)
# were deleted along with the rest of the Trino build path. Only the canonical
# column definitions below (still read by tests/test_dbt_sources_and_macros.py
# and tests/test_rejected_maps.py as the live SSOT) remain.
# ---------------------------------------------------------------------------
CLAN_IDENTITY_SOURCE_COLUMNS: tuple[ClanIdentitySourceColumn, ...] = (
    ClanIdentitySourceColumn(
        "round_events",
        "ct_clan_name",
        required_when_sql=(
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        ),
        required_columns=("winner_team_id", "round_end_reason_name"),
    ),
    ClanIdentitySourceColumn(
        "round_events",
        "t_clan_name",
        required_when_sql=(
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        ),
        required_columns=("winner_team_id", "round_end_reason_name"),
    ),
    ClanIdentitySourceColumn(
        "round_events",
        "winner_clan_name",
        required_when_sql=(
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        ),
        required_columns=("winner_team_id", "round_end_reason_name"),
    ),
    ClanIdentitySourceColumn(
        "kill_events",
        "killer_clan_name",
        required_when_sql=(
            "killer_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND killer_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND killer_steam_id <> victim_steam_id "
            "AND killer_team_id <> victim_team_id "
            "AND COALESCE(is_suicide, false) = false "
            "AND COALESCE(is_team_kill, false) = false "
            "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')"
        ),
        required_columns=(
            "killer_steam_id",
            "victim_steam_id",
            "killer_team_id",
            "victim_team_id",
            "is_suicide",
            "is_team_kill",
            "weapon",
        ),
    ),
    ClanIdentitySourceColumn(
        "kill_events",
        "victim_clan_name",
        required_when_sql=(
            "killer_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND killer_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND killer_steam_id <> victim_steam_id "
            "AND killer_team_id <> victim_team_id "
            "AND COALESCE(is_suicide, false) = false "
            "AND COALESCE(is_team_kill, false) = false "
            "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')"
        ),
        required_columns=(
            "killer_steam_id",
            "victim_steam_id",
            "killer_team_id",
            "victim_team_id",
            "is_suicide",
            "is_team_kill",
            "weapon",
        ),
    ),
    ClanIdentitySourceColumn(
        "damage_events",
        "attacker_clan_name",
        required_when_sql=(
            "attacker_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND attacker_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND attacker_steam_id <> victim_steam_id "
            "AND attacker_team_id <> victim_team_id "
            "AND COALESCE(is_world_damage, false) = false "
            "AND COALESCE(is_self_damage, false) = false "
            "AND COALESCE(is_team_damage, false) = false"
        ),
        required_columns=(
            "attacker_steam_id",
            "victim_steam_id",
            "attacker_team_id",
            "victim_team_id",
            "is_world_damage",
            "is_self_damage",
            "is_team_damage",
        ),
    ),
    ClanIdentitySourceColumn(
        "damage_events",
        "victim_clan_name",
        required_when_sql=(
            "attacker_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND attacker_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND attacker_steam_id <> victim_steam_id "
            "AND attacker_team_id <> victim_team_id "
            "AND COALESCE(is_world_damage, false) = false "
            "AND COALESCE(is_self_damage, false) = false "
            "AND COALESCE(is_team_damage, false) = false"
        ),
        required_columns=(
            "attacker_steam_id",
            "victim_steam_id",
            "attacker_team_id",
            "victim_team_id",
            "is_world_damage",
            "is_self_damage",
            "is_team_damage",
        ),
    ),
    ClanIdentitySourceColumn(
        "flash_events",
        "flasher_clan_name",
        required_when_sql="flasher_steam_id IS NOT NULL AND flasher_team_id IN (2, 3)",
        required_columns=("flasher_steam_id", "flasher_team_id"),
    ),
    ClanIdentitySourceColumn(
        "flash_events",
        "flashed_clan_name",
        required_when_sql="flashed_steam_id IS NOT NULL AND flashed_team_id IN (2, 3)",
        required_columns=("flashed_steam_id", "flashed_team_id"),
    ),
    ClanIdentitySourceColumn(
        "economy_events",
        "player_clan_name",
        required_when_sql="player_steam_id IS NOT NULL AND player_team_id IN (2, 3)",
        required_columns=("player_steam_id", "player_team_id"),
    ),
    ClanIdentitySourceColumn(
        "grenade_events",
        "thrower_clan_name",
        required_when_sql="thrower_steam_id IS NOT NULL AND thrower_team_id IN (2, 3)",
        required_columns=("thrower_steam_id", "thrower_team_id"),
    ),
    ClanIdentitySourceColumn(
        "weapon_fire_events",
        "shooter_clan_name",
        required_when_sql="shooter_steam_id IS NOT NULL AND shooter_team_id IN (2, 3)",
        required_columns=("shooter_steam_id", "shooter_team_id"),
    ),
    ClanIdentitySourceColumn(
        "bomb_plant_events",
        "player_clan_name",
        required_when_sql=(
            "LOWER(COALESCE(event_type, '')) IN ('plant', 'plant_start') "
            "AND player_steam_id IS NOT NULL "
            "AND player_team_id IN (2, 3)"
        ),
        required_columns=("event_type", "player_steam_id", "player_team_id"),
    ),
    ClanIdentitySourceColumn(
        "bomb_defuses",
        "player_clan_name",
        required_when_sql=(
            "LOWER(COALESCE(event_type, '')) IN ('defuse', 'defuse_start') "
            "AND player_steam_id IS NOT NULL "
            "AND player_team_id IN (2, 3)"
        ),
        required_columns=("event_type", "player_steam_id", "player_team_id"),
    ),
    ClanIdentitySourceColumn(
        "bomb_pickup_drop_events",
        "player_clan_name",
        required_when_sql=(
            "LOWER(COALESCE(event_type, '')) IN ('pickup', 'drop') "
            "AND player_steam_id IS NOT NULL "
            "AND player_team_id IN (2, 3)"
        ),
        required_columns=("event_type", "player_steam_id", "player_team_id"),
    ),
)
