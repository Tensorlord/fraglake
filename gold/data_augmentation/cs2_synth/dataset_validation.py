from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from datetime import date, datetime
from math import isclose
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from .config import SyntheticConfig
from .detail_tables import (
    DamageSourceRow,
    PlayerPositionSampleRow,
    UtilityImpactRow,
    WeaponUsageRow,
)
from .event_tables import (
    ClutchEventRow,
    ObjectiveEventRow,
    OpeningDuelRow,
    RoundTimelineSummaryRow,
    TradeRow,
    VALID_CLUTCH_LABELS,
    VALID_OBJECTIVE_OUTCOMES,
    VALID_TRADE_BUCKETS,
)
from .round_facts import EconomyRoundRow, PlayerRoundStatsRow, TeamRoundStatsRow
from .schema import EXPECTED_GOLD_TABLES
from .summary_tables import (
    MatchPlayerSummaryRow,
    MatchTeamSummaryRow,
    build_match_player_summary_records,
    build_match_team_summary_records,
)
from .soft_rules import build_soft_rule_report, soft_rule_findings


def _field_names(row_type: type) -> set[str]:
    return {field.name for field in fields(row_type)}


COMMON_COLUMNS = (
    "match_id",
    "match_map_id",
    "map_number",
    "map_name",
    "match_date",
    "event_id",
    "event_name",
    "event_key",
)
ROUND_COLUMNS = (
    "round_num",
    "t_team_id",
    "ct_team_id",
    "winner_team_id",
    "winner_side",
    "round_end_reason_name",
    "objective",
    "ct_score",
    "t_score",
)
RATE_COLUMNS = (
    "kast_rate",
    "survival_rate",
    "traded_round_rate",
    "multikill_round_rate",
    "opening_duel_success_rate",
    "win_rate",
    "trade_kill_rate",
    "plant_rate",
    "defuse_success_rate",
    "opening_conversion_rate",
    "eco_win_rate",
    "force_win_rate",
    "full_win_rate",
)


REQUIRED_COLUMNS: dict[str, set[str]] = {
    "gold_player_round_stats": _field_names(PlayerRoundStatsRow),
    "gold_team_round_stats": _field_names(TeamRoundStatsRow),
    "gold_economy_round": _field_names(EconomyRoundRow),
    "gold_objective_events": _field_names(ObjectiveEventRow),
    "gold_round_timeline_summary": _field_names(RoundTimelineSummaryRow),
    "gold_opening_duels": _field_names(OpeningDuelRow),
    "gold_trades": _field_names(TradeRow),
    "gold_clutch_events": _field_names(ClutchEventRow),
    "gold_weapon_usage": _field_names(WeaponUsageRow),
    "gold_damage_sources": _field_names(DamageSourceRow),
    "gold_utility_impact": _field_names(UtilityImpactRow),
    "gold_player_position_samples": _field_names(PlayerPositionSampleRow),
    "gold_match_player_summary": _field_names(MatchPlayerSummaryRow),
    "gold_match_team_summary": _field_names(MatchTeamSummaryRow),
}


@dataclass(frozen=True)
class ValidationFinding:
    severity: str
    rule: str
    table: str | None = None
    column: str | None = None
    message: str = ""
    context: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class ValidationReport:
    status: str
    hard_failures: tuple[ValidationFinding, ...]
    soft_warnings: tuple[ValidationFinding, ...]
    checks: tuple[Mapping[str, Any], ...]
    table_row_counts: Mapping[str, int]
    soft_rule_report: Mapping[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload = {
            "artifact_type": "cs2_synth.validation_report",
            "version": 1,
            "status": self.status,
            "hard_rule_failures": [asdict(finding) for finding in self.hard_failures],
            "soft_rule_drift_warnings": [
                asdict(finding) for finding in self.soft_warnings
            ],
            "checks": list(self.checks),
            "table_row_counts": dict(self.table_row_counts),
        }
        if self.soft_rule_report is not None:
            payload["soft_rule_report"] = dict(self.soft_rule_report)
        return payload

    @property
    def passed(self) -> bool:
        return self.status == "passed"


class DatasetValidationError(ValueError):
    """Raised when validation is configured to fail on hard-rule violations."""


class _Validator:
    def __init__(
        self,
        table_records: Mapping[str, Iterable[Mapping[str, Any]]],
        *,
        observed_columns: Mapping[str, Iterable[str]] | None = None,
        profile: Mapping[str, Any] | None = None,
        config: SyntheticConfig | None = None,
    ) -> None:
        self.tables = {
            table: [dict(row) for row in rows] for table, rows in table_records.items()
        }
        self.observed_columns = (
            {table: set(columns) for table, columns in observed_columns.items()}
            if observed_columns is not None
            else {}
        )
        self.hard_failures: list[ValidationFinding] = []
        self.soft_warnings: list[ValidationFinding] = []
        self.checks: list[dict[str, Any]] = []
        self.profile = profile
        self.config = config
        self.soft_rule_report: Mapping[str, Any] | None = None

    def run(self) -> ValidationReport:
        checks: tuple[tuple[str, Callable[[], None]], ...] = (
            ("schema", self._validate_schema),
            ("common_columns", self._validate_common_columns),
            ("ids", self._validate_ids),
            ("categorical_values", self._validate_categorical_values),
            ("roster_side_round_grain", self._validate_roster_side_round_grain),
            ("scores_winners", self._validate_scores_winners),
            ("combat_aggregates", self._validate_combat_aggregates),
            ("objective", self._validate_objectives),
            ("timeline", self._validate_timelines),
            ("trade", self._validate_trades),
            ("clutch", self._validate_clutches),
            ("economy", self._validate_economy),
            ("utility", self._validate_utility),
            ("weapon_damage", self._validate_weapon_damage),
            ("summary", self._validate_summaries),
            ("position_samples", self._validate_position_samples),
            ("null_rate_sensitive_fields", self._validate_null_sensitive_fields),
            ("soft_rule_report_structure", self._record_soft_rule_structure),
        )
        for rule, func in checks:
            before = len(self.hard_failures)
            try:
                func()
            except Exception as exc:  # fail closed for unexpected validator errors
                self._fail(rule, None, None, f"{type(exc).__name__}: {exc}")
            failures = len(self.hard_failures) - before
            self.checks.append(
                {
                    "rule": rule,
                    "status": "passed" if failures == 0 else "failed",
                    "hard_failure_count": failures,
                }
            )
        return ValidationReport(
            status="passed" if not self.hard_failures else "failed",
            hard_failures=tuple(self.hard_failures),
            soft_warnings=tuple(self.soft_warnings),
            checks=tuple(self.checks),
            table_row_counts={
                table: len(self.tables.get(table, [])) for table in EXPECTED_GOLD_TABLES
            },
            soft_rule_report=self.soft_rule_report,
        )

    def _validate_schema(self) -> None:
        missing_tables = sorted(set(EXPECTED_GOLD_TABLES) - set(self.tables))
        for table in missing_tables:
            self._fail("schema.table_present", table, None, "Expected gold table is missing.")
        extra_tables = sorted(set(self.tables) - set(EXPECTED_GOLD_TABLES))
        for table in extra_tables:
            self._fail("schema.no_extra_tables", table, None, "Unexpected gold table.")
        for table, columns in REQUIRED_COLUMNS.items():
            rows = self.tables.get(table, [])
            if table in self.observed_columns:
                observed = self.observed_columns[table]
            elif rows:
                observed = set(rows[0])
            else:
                continue
            for column in sorted(columns - observed):
                self._fail("schema.required_column", table, column, "Required column is missing.")

    def _validate_common_columns(self) -> None:
        round_context: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in self._rows("gold_player_round_stats"):
            key = _round_key(row)
            round_context.setdefault(key, _project(row, COMMON_COLUMNS + ROUND_COLUMNS))
        for table in EXPECTED_GOLD_TABLES:
            for row in self._rows(table):
                missing_common = [column for column in COMMON_COLUMNS if column not in row]
                for column in missing_common:
                    self._fail("common_columns.present", table, column, "Common column is missing.")
                if "round_num" in row:
                    context = round_context.get(_round_key(row))
                    if context is None:
                        self._fail(
                            "common_columns.known_round",
                            table,
                            None,
                            "Row references a round absent from player-round facts.",
                            _row_context(row),
                        )
                        continue
                    for column, expected in context.items():
                        if column in row and not _equal(row[column], expected):
                            self._fail(
                                "common_columns.consistent",
                                table,
                                column,
                                f"Expected {expected!r}, got {row[column]!r}.",
                                _row_context(row),
                            )

    def _validate_ids(self) -> None:
        players_by_match_map: dict[tuple[Any, Any], dict[Any, Any]] = {}
        for row in self._rows("gold_player_round_stats"):
            match_key = (row.get("match_id"), row.get("match_map_id"))
            team_by_player = players_by_match_map.setdefault(match_key, {})
            player_id = row.get("player_id")
            team_id = row.get("team_id")
            if player_id in team_by_player and team_by_player[player_id] != team_id:
                self._fail(
                    "ids.player_single_team",
                    "gold_player_round_stats",
                    "player_id",
                    "Player appears on both teams in a match-map.",
                    _row_context(row),
                )
            team_by_player[player_id] = team_id
        for table in EXPECTED_GOLD_TABLES:
            for column in ("match_id", "match_map_id", "team_id", "player_id"):
                for row in self._rows(table):
                    if column in row and row[column] is not None and _as_int(row[column]) < 0:
                        self._fail("ids.nonnegative", table, column, "ID must be nonnegative.")

    def _validate_categorical_values(self) -> None:
        for table in ("gold_player_round_stats", "gold_team_round_stats", "gold_economy_round"):
            for row in self._rows(table):
                if row.get("side_name") not in {"T", "CT"}:
                    self._fail("categorical.side_name", table, "side_name", "Invalid side_name.")
                if row.get("side_id") not in {2, 3}:
                    self._fail("categorical.side_id", table, "side_id", "Invalid side_id.")
        for row in self._rows("gold_economy_round"):
            if row.get("buy_type") not in {"eco", "force", "full"}:
                self._fail("categorical.buy_type", "gold_economy_round", "buy_type", "Invalid buy_type.")
        for row in self._rows("gold_objective_events"):
            if row.get("objective_outcome") not in VALID_OBJECTIVE_OUTCOMES:
                self._fail("categorical.objective_outcome", "gold_objective_events", "objective_outcome", "Invalid objective outcome.")
        for row in self._rows("gold_trades"):
            if row.get("trade_speed_bucket") not in VALID_TRADE_BUCKETS:
                self._fail("categorical.trade_bucket", "gold_trades", "trade_speed_bucket", "Invalid trade bucket.")
        for row in self._rows("gold_clutch_events"):
            if row.get("clutch_state_label") not in VALID_CLUTCH_LABELS:
                self._fail("categorical.clutch_label", "gold_clutch_events", "clutch_state_label", "Invalid clutch label.")

    def _validate_roster_side_round_grain(self) -> None:
        players = _group_by_round(self._rows("gold_player_round_stats"))
        teams = _group_by_round(self._rows("gold_team_round_stats"))
        economy = _group_by_round(self._rows("gold_economy_round"))
        timelines = _group_by_round(self._rows("gold_round_timeline_summary"))
        objectives = _group_by_round(self._rows("gold_objective_events"))
        openings = _group_by_round(self._rows("gold_opening_duels"))
        for key, player_rows in players.items():
            if len(player_rows) != 10 or len({row.get("player_id") for row in player_rows}) != 10:
                self._fail("round_grain.players", "gold_player_round_stats", None, "Round must have ten unique player rows.", {"round_key": key})
            side_counts = {side: sum(1 for row in player_rows if row.get("side_name") == side) for side in ("T", "CT")}
            if side_counts != {"T": 5, "CT": 5}:
                self._fail("roster_side.players", "gold_player_round_stats", "side_name", "Round must have five T and five CT players.", {"round_key": key, "counts": side_counts})
            team_counts = {team: sum(1 for row in player_rows if row.get("team_id") == team) for team in {row.get("team_id") for row in player_rows}}
            if sorted(team_counts.values()) != [5, 5]:
                self._fail("roster_side.teams", "gold_player_round_stats", "team_id", "Round must have two five-player teams.", {"round_key": key, "counts": team_counts})
            team_rows = teams.get(key, [])
            if len(team_rows) != 2:
                self._fail("round_grain.teams", "gold_team_round_stats", None, "Round must have two team rows.", {"round_key": key})
            if {row.get("side_name") for row in team_rows} != {"T", "CT"}:
                self._fail("roster_side.team_sides", "gold_team_round_stats", "side_name", "Round must have one T team and one CT team.", {"round_key": key})
            if len(economy.get(key, [])) > 2:
                self._fail("round_grain.economy", "gold_economy_round", None, "Round must have at most two economy rows.", {"round_key": key})
            if len(timelines.get(key, [])) != 1:
                self._fail("round_grain.timeline", "gold_round_timeline_summary", None, "Round must have one timeline row.", {"round_key": key})
            if len(objectives.get(key, [])) != 1:
                self._fail("round_grain.objective", "gold_objective_events", None, "Round must have one objective row.", {"round_key": key})
            if len(openings.get(key, [])) > 1:
                self._fail("round_grain.opening", "gold_opening_duels", None, "Round must have zero or one opening duel.", {"round_key": key})

    def _validate_scores_winners(self) -> None:
        for key, rows in _group_by_match_map(self._rows("gold_team_round_stats")).items():
            per_round = {
                int(row["round_num"]): row
                for row in rows
                if row.get("side_name") == row.get("winner_side")
            }
            prev_ct = 0
            prev_t = 0
            for round_num in sorted(per_round):
                row = per_round[round_num]
                ct_score = _as_int(row.get("ct_score"))
                t_score = _as_int(row.get("t_score"))
                if ct_score + t_score != round_num:
                    self._fail("scores.round_total", "gold_team_round_stats", None, "CT/T score total must equal round number.", {"match_map": key, "round_num": round_num})
                ct_delta = ct_score - prev_ct
                t_delta = t_score - prev_t
                if (ct_delta, t_delta) not in {(1, 0), (0, 1)}:
                    self._fail("scores.monotonic", "gold_team_round_stats", None, "Exactly one side score must increment per round.", {"match_map": key, "round_num": round_num})
                if row.get("winner_side") == "CT" and ct_delta != 1:
                    self._fail("scores.winner_side", "gold_team_round_stats", "winner_side", "CT winner did not increment CT score.", {"match_map": key, "round_num": round_num})
                if row.get("winner_side") == "T" and t_delta != 1:
                    self._fail("scores.winner_side", "gold_team_round_stats", "winner_side", "T winner did not increment T score.", {"match_map": key, "round_num": round_num})
                prev_ct = ct_score
                prev_t = t_score
        for table in ("gold_player_round_stats", "gold_team_round_stats", "gold_economy_round"):
            for row in self._rows(table):
                expected = row.get("team_id") == row.get("winner_team_id")
                if row.get("round_won") != expected:
                    self._fail("winner.round_won", table, "round_won", "round_won does not match winner_team_id.", _row_context(row))

    def _validate_combat_aggregates(self) -> None:
        players_by_round = _group_by_round(self._rows("gold_player_round_stats"))
        teams_by_round = _group_by_round(self._rows("gold_team_round_stats"))
        for key, player_rows in players_by_round.items():
            opening_kills = [row for row in player_rows if bool(row.get("opening_kill"))]
            opening_deaths = [row for row in player_rows if bool(row.get("opening_death"))]
            if len(opening_kills) != len(opening_deaths) or len(opening_kills) > 1:
                self._fail("combat.opening_pair", "gold_player_round_stats", None, "Opening kill/death flags must be paired at most once.", {"round_key": key})
            for row in player_rows:
                if _as_int(row.get("deaths")) not in {0, 1}:
                    self._fail("combat.one_death", "gold_player_round_stats", "deaths", "Player can die at most once per round.", _row_context(row))
                for column in ("kills", "deaths", "assists", "damage_dealt"):
                    if _as_int(row.get(column)) < 0:
                        self._fail("combat.nonnegative", "gold_player_round_stats", column, "Combat counts must be nonnegative.", _row_context(row))
                if bool(row.get("survived")) != (_as_int(row.get("deaths")) == 0):
                    self._fail("combat.survival", "gold_player_round_stats", "survived", "Survived does not match deaths.", _row_context(row))
                expected_kast = _as_int(row.get("kills")) > 0 or _as_int(row.get("assists")) > 0 or bool(row.get("survived")) or bool(row.get("got_traded"))
                if bool(row.get("kast")) != expected_kast:
                    self._fail("combat.kast", "gold_player_round_stats", "kast", "KAST does not match K/A/S/T.", _row_context(row))
                if row.get("multikill_class") != f"{min(_as_int(row.get('kills')), 5)}k":
                    self._fail("combat.multikill", "gold_player_round_stats", "multikill_class", "multikill_class does not match kills.", _row_context(row))
            for team_row in teams_by_round.get(key, []):
                team_players = [row for row in player_rows if row.get("team_id") == team_row.get("team_id")]
                expected = {
                    "kills": sum(_as_int(row.get("kills")) for row in team_players),
                    "deaths": sum(_as_int(row.get("deaths")) for row in team_players),
                    "assists": sum(_as_int(row.get("assists")) for row in team_players),
                    "damage_dealt": sum(_as_int(row.get("damage_dealt")) for row in team_players),
                    "kast_players": sum(1 for row in team_players if bool(row.get("kast"))),
                    "players_survived": sum(1 for row in team_players if bool(row.get("survived"))),
                    "players_got_traded": sum(1 for row in team_players if bool(row.get("got_traded"))),
                    "opening_kills": sum(1 for row in team_players if bool(row.get("opening_kill"))),
                    "opening_deaths": sum(1 for row in team_players if bool(row.get("opening_death"))),
                }
                for column, value in expected.items():
                    if _as_int(team_row.get(column)) != value:
                        self._fail("combat.team_aggregate", "gold_team_round_stats", column, "Team aggregate differs from player rows.", _row_context(team_row, {"expected": value}))

    def _validate_objectives(self) -> None:
        for row in self._rows("gold_objective_events"):
            plants = _as_int(row.get("successful_plants"))
            defuses = _as_int(row.get("successful_defuses"))
            if plants > 1 or defuses > 1:
                self._fail("objective.max_one", "gold_objective_events", None, "Plants and defuses are capped at one per round.", _row_context(row))
            if _as_int(row.get("plant_attempts")) < plants or _as_int(row.get("defuse_attempts")) < defuses:
                self._fail("objective.attempts", "gold_objective_events", None, "Attempts cannot be below successes.", _row_context(row))
            if plants and (row.get("planting_side") != "T" or row.get("planting_team_id") != row.get("t_team_id")):
                self._fail("objective.plant_side", "gold_objective_events", "planting_side", "Successful plant must belong to T.", _row_context(row))
            if defuses and (row.get("defusing_side") != "CT" or row.get("defusing_team_id") != row.get("ct_team_id")):
                self._fail("objective.defuse_side", "gold_objective_events", "defusing_side", "Successful defuse must belong to CT.", _row_context(row))
            reason = row.get("round_end_reason_name")
            if reason == "BombDefused" and not (plants == 1 and defuses == 1 and row.get("objective_outcome") == "defused"):
                self._fail("objective.bomb_defused", "gold_objective_events", None, "BombDefused requires plant and defuse.", _row_context(row))
            if reason == "TargetBombed" and not (plants == 1 and defuses == 0 and row.get("objective_outcome") == "planted_no_defuse"):
                self._fail("objective.target_bombed", "gold_objective_events", None, "TargetBombed requires plant and no defuse.", _row_context(row))
            if reason == "TargetSaved" and plants:
                self._fail("objective.target_saved", "gold_objective_events", None, "TargetSaved requires no successful plant.", _row_context(row))
            if not plants and row.get("bomb_site") is not None:
                self._fail("objective.bomb_site_null", "gold_objective_events", "bomb_site", "bomb_site must be null without successful plant.", _row_context(row))
            if plants and not (_as_int(row.get("plant_start_tick")) < _as_int(row.get("plant_end_tick"))):
                self._fail("objective.plant_order", "gold_objective_events", None, "Plant start must precede plant end.", _row_context(row))
            if defuses and not (_as_int(row.get("plant_end_tick")) < _as_int(row.get("defuse_start_tick")) <= _as_int(row.get("defuse_end_tick"))):
                self._fail("objective.defuse_order", "gold_objective_events", None, "Defuse must occur after plant.", _row_context(row))

    def _validate_timelines(self) -> None:
        for row in self._rows("gold_round_timeline_summary"):
            start = _as_int(row.get("round_start_tick"))
            freeze = _as_int(row.get("freeze_end_tick"))
            end = _as_int(row.get("round_end_tick"))
            if not (start <= freeze < end):
                self._fail("timeline.round_bounds", "gold_round_timeline_summary", None, "Round ticks are out of order.", _row_context(row))
            damage = row.get("first_damage_tick")
            kill = row.get("first_kill_tick")
            plant = row.get("bomb_plant_tick")
            if damage is not None and not (freeze <= _as_int(damage) < end):
                self._fail("timeline.first_damage", "gold_round_timeline_summary", "first_damage_tick", "First damage is outside round.", _row_context(row))
            if kill is not None and not (freeze <= _as_int(kill) < end):
                self._fail("timeline.first_kill", "gold_round_timeline_summary", "first_kill_tick", "First kill is outside round.", _row_context(row))
            if damage is not None and kill is not None and _as_int(damage) > _as_int(kill):
                self._fail("timeline.damage_before_kill", "gold_round_timeline_summary", None, "First damage must not be after first kill.", _row_context(row))
            if plant is not None and not (freeze <= _as_int(plant) < end):
                self._fail("timeline.plant", "gold_round_timeline_summary", "bomb_plant_tick", "Plant tick is outside round.", _row_context(row))
            if damage is not None and _as_int(row.get("ticks_from_freeze_end_to_first_damage")) != _as_int(damage) - freeze:
                self._fail("timeline.damage_delta", "gold_round_timeline_summary", "ticks_from_freeze_end_to_first_damage", "First damage tick delta is wrong.", _row_context(row))
            if kill is not None and _as_int(row.get("ticks_from_freeze_end_to_first_kill")) != _as_int(kill) - freeze:
                self._fail("timeline.kill_delta", "gold_round_timeline_summary", "ticks_from_freeze_end_to_first_kill", "First kill tick delta is wrong.", _row_context(row))

    def _validate_trades(self) -> None:
        player_by_round_id = {
            (_round_key(row), row.get("player_id")): row for row in self._rows("gold_player_round_stats")
        }
        timelines = {_round_key(row): row for row in self._rows("gold_round_timeline_summary")}
        for row in self._rows("gold_trades"):
            traded = player_by_round_id.get((_round_key(row), row.get("traded_player_steam_id")))
            killer = player_by_round_id.get((_round_key(row), row.get("trade_killer_steam_id")))
            original = player_by_round_id.get((_round_key(row), row.get("original_killer_steam_id")))
            if traded is None or killer is None or original is None:
                self._fail("trade.participants_known", "gold_trades", None, "Trade participants must exist in player facts.", _row_context(row))
                continue
            if _as_int(traded.get("deaths")) != 1 or not bool(traded.get("got_traded")):
                self._fail("trade.original_death", "gold_trades", None, "Traded player must have a death and got_traded flag.", _row_context(row))
            if traded.get("team_id") != killer.get("team_id") or original.get("team_id") == traded.get("team_id"):
                self._fail("trade.teams", "gold_trades", None, "Trade team relationships are invalid.", _row_context(row))
            if _as_int(killer.get("kills")) <= 0:
                self._fail("trade.killer_has_kill", "gold_trades", "trade_killer_steam_id", "Trade killer must have a kill.", _row_context(row))
            timeline = timelines.get(_round_key(row))
            if timeline and not (_as_int(row.get("death_tick")) < _as_int(row.get("trade_kill_tick")) <= _as_int(timeline.get("round_end_tick"))):
                self._fail("trade.timing", "gold_trades", None, "Trade kill must occur after death and inside round.", _row_context(row))
            expected_seconds = round(
                _as_float(row.get("trade_kill_round_time_from_freeze_end"))
                - _as_float(row.get("death_round_time_from_freeze_end")),
                3,
            )
            if not _equal_float(_as_float(row.get("time_to_trade_seconds")), expected_seconds):
                self._fail("trade.time_delta", "gold_trades", "time_to_trade_seconds", "Trade seconds do not match ticks.", _row_context(row))
            seconds = _as_float(row.get("time_to_trade_seconds"))
            expected_bucket = "instant" if seconds < 5 else "fast" if seconds < 10 else "late"
            if row.get("trade_speed_bucket") != expected_bucket or seconds > 15:
                self._fail("trade.bucket", "gold_trades", "trade_speed_bucket", "Trade bucket does not match thresholds.", _row_context(row))

    def _validate_clutches(self) -> None:
        player_by_round_id = {
            (_round_key(row), row.get("player_id")): row for row in self._rows("gold_player_round_stats")
        }
        for row in self._rows("gold_clutch_events"):
            player = player_by_round_id.get((_round_key(row), row.get("player_steam_id")))
            if player is None:
                self._fail("clutch.player_known", "gold_clutch_events", "player_steam_id", "Clutcher must exist in player facts.", _row_context(row))
                continue
            label = row.get("clutch_state_label")
            expected_opponents = int(str(label).split("v")[1]) if label in VALID_CLUTCH_LABELS else None
            if expected_opponents != _as_int(row.get("opponents_alive")):
                self._fail("clutch.label", "gold_clutch_events", "opponents_alive", "opponents_alive does not match label.", _row_context(row))
            if row.get("player_team_id") != player.get("team_id") or row.get("player_side") != player.get("side_name"):
                self._fail("clutch.identity", "gold_clutch_events", None, "Clutcher team/side differs from player facts.", _row_context(row))
            if row.get("opponent_team_id") == row.get("player_team_id") or row.get("opponent_side") == row.get("player_side"):
                self._fail("clutch.opponent", "gold_clutch_events", None, "Opponent must be on opposing team/side.", _row_context(row))
            if bool(row.get("clutch_win")) != (row.get("player_team_id") == row.get("winner_team_id")):
                self._fail("clutch.win", "gold_clutch_events", "clutch_win", "clutch_win does not match round winner.", _row_context(row))

    def _validate_economy(self) -> None:
        for row in self._rows("gold_economy_round"):
            if not 0 <= _as_int(row.get("money")) <= 16000:
                self._fail("economy.money", "gold_economy_round", "money", "Money must be in 0..16000.", _row_context(row))
            if _as_int(row.get("equipment_value")) < 0 or _as_int(row.get("purchase_events")) < 0:
                self._fail("economy.nonnegative", "gold_economy_round", None, "Equipment and purchases must be nonnegative.", _row_context(row))
            equipment = _as_int(row.get("equipment_value"))
            buy_type = row.get("buy_type")
            if buy_type == "eco" and equipment > 9000:
                self._fail("economy.eco_range", "gold_economy_round", "equipment_value", "Eco equipment is too high.", _row_context(row))
            if buy_type == "force" and not 9000 <= equipment <= 19000:
                self._fail("economy.force_range", "gold_economy_round", "equipment_value", "Force equipment is outside range.", _row_context(row))
            if buy_type == "full" and equipment < 18000:
                self._fail("economy.full_range", "gold_economy_round", "equipment_value", "Full equipment is too low.", _row_context(row))

    def _validate_utility(self) -> None:
        players = {_player_round_key(row): row for row in self._rows("gold_player_round_stats")}
        for row in self._rows("gold_utility_impact"):
            player = players.get(_player_round_key(row))
            if player is None:
                self._fail("utility.player_known", "gold_utility_impact", None, "Utility row has no player-round fact.", _row_context(row))
                continue
            component_total = sum(_as_int(row.get(column)) for column in ("flash_grenades_thrown", "decoys_thrown", "he_grenades_thrown", "molotovs_thrown", "incendiary_grenades_thrown", "smokes_thrown"))
            if component_total != _as_int(row.get("grenades_thrown")):
                self._fail("utility.grenade_sum", "gold_utility_impact", "grenades_thrown", "Grenade components do not sum to grenades_thrown.", _row_context(row))
            if _as_int(row.get("flashes_thrown")) != _as_int(row.get("flash_grenades_thrown")):
                self._fail("utility.flash_count", "gold_utility_impact", "flashes_thrown", "flashes_thrown must equal flash grenade count.", _row_context(row))
            if _as_int(row.get("total_utility_actions")) != _as_int(row.get("grenades_thrown")):
                self._fail("utility.total_actions", "gold_utility_impact", "total_utility_actions", "total_utility_actions must equal thrown utility total.", _row_context(row))
            if _as_int(row.get("flash_assists")) > _as_int(player.get("assists")):
                self._fail("utility.flash_assists", "gold_utility_impact", "flash_assists", "flash_assists cannot exceed assists.", _row_context(row))
            if _as_int(row.get("grenade_damage")) > _as_int(player.get("damage_dealt")):
                self._fail("utility.grenade_damage", "gold_utility_impact", "grenade_damage", "grenade_damage cannot exceed player damage.", _row_context(row))
            for column in ("enemy_flashes", "enemy_flash_duration_seconds", "enemy_flash_duration_raw_avg_seconds"):
                if _as_float(row.get(column)) < 0:
                    self._fail("utility.nonnegative", "gold_utility_impact", column, "Enemy flash metrics must be nonnegative.", _row_context(row))

    def _validate_weapon_damage(self) -> None:
        players = {_player_round_key(row): row for row in self._rows("gold_player_round_stats")}
        weapon_kills: dict[tuple[Any, ...], int] = {}
        for row in self._rows("gold_weapon_usage"):
            key = _player_round_key(row)
            player = players.get(key)
            if player is None:
                self._fail("weapon.player_known", "gold_weapon_usage", None, "Weapon row has no player-round fact.", _row_context(row))
                continue
            if _as_int(row.get("shots_fired")) <= 0 and _as_int(row.get("kills")) <= 0:
                self._fail("weapon.nonzero", "gold_weapon_usage", None, "Weapon rows require shots or kills.", _row_context(row))
            if _as_int(row.get("headshot_kills")) > _as_int(row.get("kills")):
                self._fail("weapon.headshots", "gold_weapon_usage", "headshot_kills", "headshot_kills cannot exceed kills.", _row_context(row))
            expected_kps = _as_int(row.get("kills")) / _as_int(row.get("shots_fired")) if _as_int(row.get("shots_fired")) > 0 else 0.0
            expected_hs = _as_int(row.get("headshot_kills")) / _as_int(row.get("kills")) if _as_int(row.get("kills")) > 0 else 0.0
            if not _equal_float(_as_float(row.get("kills_per_shot")), expected_kps):
                self._fail("weapon.kills_per_shot", "gold_weapon_usage", "kills_per_shot", "kills_per_shot calculation is invalid.", _row_context(row))
            if not _equal_float(_as_float(row.get("headshot_rate")), expected_hs):
                self._fail("weapon.headshot_rate", "gold_weapon_usage", "headshot_rate", "headshot_rate calculation is invalid.", _row_context(row))
            weapon_kills[key] = weapon_kills.get(key, 0) + _as_int(row.get("kills"))
        for key, kills in weapon_kills.items():
            if kills > _as_int(players[key].get("kills")):
                self._fail("weapon.kill_allocation", "gold_weapon_usage", "kills", "Weapon kills exceed player-round kills.", {"player_round_key": key})
        damage_totals: dict[tuple[Any, ...], int] = {}
        damage_rows_by_round: dict[tuple[Any, ...], list[Mapping[str, Any]]] = {}
        for row in self._rows("gold_damage_sources"):
            if _as_int(row.get("total_damage")) <= 0 or _as_int(row.get("damage_event_count")) <= 0:
                self._fail("damage.positive", "gold_damage_sources", None, "Damage rows require positive damage and event count.", _row_context(row))
            key = _player_round_key(row)
            damage_totals[key] = damage_totals.get(key, 0) + _as_int(row.get("total_damage"))
            damage_rows_by_round.setdefault((_round_key(row), row.get("player_id")), []).append(row)
        for key, total_damage in damage_totals.items():
            player = players.get(key)
            if player is None:
                self._fail("damage.player_known", "gold_damage_sources", None, "Damage row has no player-round fact.", {"player_round_key": key})
            elif total_damage > _as_int(player.get("damage_dealt")):
                self._fail("damage.allocation", "gold_damage_sources", "total_damage", "Damage source totals exceed player damage.", {"player_round_key": key, "total_damage": total_damage})
        for key, rows in damage_rows_by_round.items():
            ranked = sorted(rows, key=lambda row: (-_as_int(row.get("total_damage")), str(row.get("weapon"))))
            for rank, row in enumerate(ranked, start=1):
                if _as_int(row.get("damage_rank")) != rank:
                    self._fail("damage.rank", "gold_damage_sources", "damage_rank", "Damage ranks are not deterministic.", _row_context(row))

    def _validate_summaries(self) -> None:
        expected_players = build_match_player_summary_records(
            self._rows("gold_player_round_stats"),
            utility_records=self._rows("gold_utility_impact"),
        )
        expected_teams = build_match_team_summary_records(
            self._rows("gold_team_round_stats"),
            economy_records=self._rows("gold_economy_round"),
            objective_records=self._rows("gold_objective_events"),
            trade_records=self._rows("gold_trades"),
        )
        _compare_record_sets(
            expected_players,
            self._rows("gold_match_player_summary"),
            key_fields=("match_id", "match_map_id", "player_id"),
            table="gold_match_player_summary",
            fail=self._fail,
        )
        _compare_record_sets(
            expected_teams,
            self._rows("gold_match_team_summary"),
            key_fields=("match_id", "match_map_id", "team_id", "side_id", "side_stint_number"),
            table="gold_match_team_summary",
            fail=self._fail,
        )
        for table in ("gold_match_player_summary", "gold_match_team_summary"):
            for row in self._rows(table):
                for column in RATE_COLUMNS:
                    if column in row and not 0.0 <= _as_float(row.get(column)) <= 1.0:
                        self._fail("summary.rate_bounds", table, column, "Rate must be clamped to 0..1.", _row_context(row))
                if "kdr_ratio" in row:
                    expected = _as_int(row.get("kills")) / max(_as_int(row.get("deaths")), 1)
                    if not _equal_float(_as_float(row.get("kdr_ratio")), expected):
                        self._fail("summary.kdr", table, "kdr_ratio", "kdr_ratio must use kills / max(deaths, 1).", _row_context(row))

    def _validate_position_samples(self) -> None:
        players = {_player_round_key(row): row for row in self._rows("gold_player_round_stats")}
        seen = set()
        for row in self._rows("gold_player_position_samples"):
            key = (*_player_round_key(row), _as_int(row.get("sample_offset_seconds")))
            if key in seen:
                self._fail("position.unique_offset", "gold_player_position_samples", "sample_offset_seconds", "Duplicate position sample offset.", _row_context(row))
            seen.add(key)
            player = players.get(_player_round_key(row))
            if player is None:
                self._fail("position.player_known", "gold_player_position_samples", None, "Position row has no player-round fact.", _row_context(row))
                continue
            for column in ("team_id", "team_name", "player_id", "player_name", "side_id", "side_name"):
                if row.get(column) != player.get(column):
                    self._fail("position.identity", "gold_player_position_samples", column, "Position player fields differ from player-round fact.", _row_context(row))
            if _as_int(row.get("sample_offset_seconds")) not in {10, 25, 40}:
                self._fail("position.offset", "gold_player_position_samples", "sample_offset_seconds", "Unexpected sample offset.", _row_context(row))
            if row.get("sample_selection_method") != "nearest_at_or_after":
                self._fail("position.method", "gold_player_position_samples", "sample_selection_method", "Unexpected sample method.", _row_context(row))
            if abs(_as_float(row.get("sample_time_delta_seconds"))) > 2.0:
                self._fail("position.delta", "gold_player_position_samples", "sample_time_delta_seconds", "Sample delta exceeds tolerance.", _row_context(row))

    def _validate_null_sensitive_fields(self) -> None:
        for row in self._rows("gold_player_round_stats"):
            for column in ("start_money", "start_equipment_value", "end_money", "end_equipment_value"):
                if row.get(column) is not None:
                    self._fail("null_rate.player_economy", "gold_player_round_stats", column, "Player-round economy snapshot field must stay null by default.", _row_context(row))

    def _record_soft_rule_structure(self) -> None:
        self.soft_rule_report = build_soft_rule_report(
            self.tables,
            profile=self.profile,
            config=self.config,
        )
        for finding in soft_rule_findings(self.soft_rule_report):
            self.soft_warnings.append(ValidationFinding(**finding))

    def _rows(self, table: str) -> list[dict[str, Any]]:
        return self.tables.get(table, [])

    def _fail(
        self,
        rule: str,
        table: str | None,
        column: str | None,
        message: str,
        context: Mapping[str, Any] | None = None,
    ) -> None:
        self.hard_failures.append(
            ValidationFinding(
                severity="hard_failure",
                rule=rule,
                table=table,
                column=column,
                message=message,
                context=context,
            )
        )


def validate_dataset_records(
    table_records: Mapping[str, Iterable[Mapping[str, Any]]],
    *,
    observed_columns: Mapping[str, Iterable[str]] | None = None,
    profile: Mapping[str, Any] | None = None,
    config: SyntheticConfig | None = None,
    raise_on_failure: bool = False,
) -> ValidationReport:
    report = _Validator(
        table_records,
        observed_columns=observed_columns,
        profile=profile,
        config=config,
    ).run()
    if raise_on_failure and not report.passed:
        raise DatasetValidationError(
            f"Dataset validation failed with {len(report.hard_failures)} hard-rule failure(s)."
        )
    return report


def read_output_records(output_path: str | Path) -> dict[str, list[dict[str, Any]]]:
    records, _ = _read_output_tables(output_path)
    return records


def _read_output_tables(
    output_path: str | Path,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, set[str]]]:
    root = Path(output_path)
    records: dict[str, list[dict[str, Any]]] = {}
    observed_columns: dict[str, set[str]] = {}
    for table in EXPECTED_GOLD_TABLES:
        parquet_path = root / f"{table}.parquet"
        json_path = root / f"{table}.json"
        if parquet_path.exists():
            import pandas as pd

            frame = pd.read_parquet(parquet_path)
            observed_columns[table] = set(frame.columns)
            frame = frame.astype(object).where(pd.notna(frame), None)
            records[table] = [_normalize_record(row) for row in frame.to_dict("records")]
        elif json_path.exists():
            import json

            records[table] = [
                _normalize_record(row)
                for row in json.loads(json_path.read_text(encoding="utf-8"))
            ]
            observed_columns[table] = set(records[table][0]) if records[table] else set()
    return records, observed_columns


def validate_output_path(
    output_path: str | Path,
    *,
    profile: Mapping[str, Any] | None = None,
    config: SyntheticConfig | None = None,
    raise_on_failure: bool = False,
) -> ValidationReport:
    records, observed_columns = _read_output_tables(output_path)
    return validate_dataset_records(
        records,
        observed_columns=observed_columns,
        profile=profile,
        config=config,
        raise_on_failure=raise_on_failure,
    )


def _compare_record_sets(
    expected_rows: Iterable[Mapping[str, Any]],
    actual_rows: Iterable[Mapping[str, Any]],
    *,
    key_fields: tuple[str, ...],
    table: str,
    fail: Callable[[str, str | None, str | None, str, Mapping[str, Any] | None], None],
) -> None:
    expected = {_summary_key(row, key_fields): row for row in expected_rows}
    actual = {_summary_key(row, key_fields): row for row in actual_rows}
    for key in sorted(set(expected) - set(actual)):
        fail("summary.missing", table, None, "Expected summary row is missing.", {"key": key})
    for key in sorted(set(actual) - set(expected)):
        fail("summary.extra", table, None, "Unexpected summary row.", {"key": key})
    for key in sorted(set(expected) & set(actual)):
        expected_row = expected[key]
        actual_row = actual[key]
        for column, expected_value in expected_row.items():
            actual_value = actual_row.get(column)
            if isinstance(expected_value, float):
                same = _equal_float(_as_float(actual_value), expected_value)
            else:
                same = _equal(actual_value, expected_value)
            if not same:
                fail(
                    "summary.aggregate_consistency",
                    table,
                    column,
                    f"Expected {expected_value!r}, got {actual_value!r}.",
                    {"key": key},
                )


def _summary_key(row: Mapping[str, Any], key_fields: tuple[str, ...]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in key_fields)


def _group_by_round(rows: Iterable[Mapping[str, Any]]) -> dict[tuple[Any, ...], list[Mapping[str, Any]]]:
    grouped: dict[tuple[Any, ...], list[Mapping[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(_round_key(row), []).append(row)
    return grouped


def _group_by_match_map(rows: Iterable[Mapping[str, Any]]) -> dict[tuple[Any, ...], list[Mapping[str, Any]]]:
    grouped: dict[tuple[Any, ...], list[Mapping[str, Any]]] = {}
    for row in rows:
        grouped.setdefault((row.get("match_id"), row.get("match_map_id")), []).append(row)
    return grouped


def _project(row: Mapping[str, Any], columns: Iterable[str]) -> dict[str, Any]:
    return {column: row[column] for column in columns if column in row}


def _round_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return row.get("match_id"), row.get("match_map_id"), _as_int(row.get("round_num"))


def _player_round_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return (
        row.get("match_id"),
        row.get("match_map_id"),
        _as_int(row.get("round_num")),
        row.get("player_id"),
    )


def _row_context(row: Mapping[str, Any], extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
    context = {
        "match_id": row.get("match_id"),
        "match_map_id": row.get("match_map_id"),
        "round_num": row.get("round_num"),
        "team_id": row.get("team_id", row.get("player_team_id")),
        "player_id": row.get("player_id", row.get("player_steam_id")),
    }
    if extra:
        context.update(extra)
    return context


def _as_int(value: Any) -> int:
    if value is None:
        return 0
    return int(value)


def _as_float(value: Any) -> float:
    if value is None:
        return 0.0
    return float(value)


def _equal_float(actual: float, expected: float) -> bool:
    return isclose(actual, expected, rel_tol=1e-6, abs_tol=1e-6)


def _equal(actual: Any, expected: Any) -> bool:
    if isinstance(actual, datetime):
        actual = actual.date()
    if isinstance(expected, datetime):
        expected = expected.date()
    if isinstance(actual, date) and isinstance(expected, str):
        return actual.isoformat() == expected[:10]
    if isinstance(expected, date) and isinstance(actual, str):
        return expected.isoformat() == actual[:10]
    return actual == expected


def _normalize_record(record: Mapping[str, Any]) -> dict[str, Any]:
    normalized = {}
    for key, value in record.items():
        if hasattr(value, "to_pydatetime"):
            value = value.to_pydatetime()
        if isinstance(value, datetime) and value.time().isoformat() == "00:00:00":
            value = value.date()
        normalized[key] = value
    return normalized
