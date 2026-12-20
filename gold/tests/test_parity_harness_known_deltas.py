"""Parity harness known deltas of the 2026-11-14 full gold_v2 rebuild.

Spec: the user decision of 2026-11-15 on the parity investigation: the 26 metrics that moved from pass to
mismatch after the rebuild on the corrected silver are known deltas of the inputs, not
formula bugs.  Baseline after the decision: 2 pass / 0 fail / 47 known_delta /
22 blocked of 71 cases.  The expected set below is written out by hand from the
investigation's case table, not read from the code under test.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

from gold_pipeline import parity_harness as H  # noqa: E402

EXPECTED_REBUILT_SILVER_DELTAS = {
    # team round / match team
    "fact_team_round.defuse_success_rate",
    "fact_team_round.opening_kill_for_team_share",
    "fact_team_round.plants_per_round",
    "fact_team_round.round_win_rate",
    "fact_team_round.team_damage_per_round",
    "fact_team_round.team_kills_per_round",
    "fact_match_team.defuse_success_rate",
    # trade, weapon usage
    "fact_trade.avg_time_to_trade_event_mean",
    "fact_trade.trade_speed_distribution",
    "fact_weapon_usage.headshot_leaderboard",
    "fact_weapon_usage.headshot_rate",
    "fact_weapon_usage.kills_per_shot",
    # player round
    "fact_player_round.adr",
    "fact_player_round.enemy_flash_duration_avg",
    "fact_player_round.got_traded_share",
    "fact_player_round.kast_rate",
    "fact_player_round.kpr",
    "fact_player_round.multikill_round_rate",
    "fact_player_round.survival_rate",
    # match player
    "fact_match_player.adr",
    "fact_match_player.enemy_flash_duration_avg",
    "fact_match_player.kast_rate",
    "fact_match_player.kdr",
    "fact_match_player.kpr",
    "fact_match_player.multikill_round_rate",
    "fact_match_player.rating_proxy",
}
PASSING_METRIC = "fact_opening_duel.entry_success_rate"  # passes in the 2026-11-14 run: stays a formula check


def _case(metric_id: str) -> H.MetricCase:
    return H.MetricCase(
        metric_id=metric_id,
        target_name=metric_id.split(".")[0],
        target_relation="warehouse/gold_v2/" + metric_id.split(".")[0],
        expression="",
        measures=(),
        filter_scope="",
        status="canonical",
        family="rate",
        notes="",
        raw={},
    )


def _compare(metric_id: str, *, gold_v2: float, legacy: float, negative_control: bool = False):
    left = [{"grain_key": 1, "metric_value": gold_v2}]
    right = [{"grain_key": 1, "metric_value": legacy}]
    return H._compare_result_rows(
        left, right, _case(metric_id), population_intersected=True, is_negative_control=negative_control
    )


def test_the_known_delta_set_is_the_26_investigated_metrics():
    assert len(EXPECTED_REBUILT_SILVER_DELTAS) == 26
    assert set(H._REBUILT_SILVER_DELTAS) == EXPECTED_REBUILT_SILVER_DELTAS


def test_every_known_delta_metric_exists_in_the_catalog():
    _, targets = H.load_catalog()
    catalog_ids = {c.metric_id for c in H.iter_metric_cases(targets)}
    assert EXPECTED_REBUILT_SILVER_DELTAS <= catalog_ids


@pytest.mark.parametrize("metric_id", sorted(EXPECTED_REBUILT_SILVER_DELTAS))
def test_a_mismatch_on_a_listed_metric_is_a_known_delta(metric_id):
    result = _compare(metric_id, gold_v2=0.5, legacy=0.4)
    assert (result.verdict, result.classification) == ("known_delta", "known_delta")


def test_a_mismatch_on_an_unlisted_metric_is_still_a_formula_bug():
    result = _compare(PASSING_METRIC, gold_v2=0.5, legacy=0.4)
    assert (result.verdict, result.classification) == ("fail", "formula_bug")


def test_a_match_on_a_listed_metric_still_passes():
    result = _compare("fact_player_round.kpr", gold_v2=0.5, legacy=0.5)
    assert (result.verdict, result.classification) == ("pass", "match")


def test_the_negative_control_still_fails_on_a_listed_metric():
    result = _compare("fact_player_round.kpr", gold_v2=0.5, legacy=0.4, negative_control=True)
    assert (result.verdict, result.classification) == ("fail", "formula_bug")


@pytest.mark.parametrize("metric_id", sorted(EXPECTED_REBUILT_SILVER_DELTAS))
def test_every_known_delta_carries_a_reason_in_the_report_notes(metric_id):
    note = H._rebuilt_silver_note(metric_id)
    assert note is not None
    assert "known_deltas.md" in note and "Cause:" in note
    assert H._rebuilt_silver_note(PASSING_METRIC) is None


def test_roster_reason_is_named_exactly_on_the_ten_roster_cases():
    roster_cases = {m for m, r in H._REBUILT_SILVER_DELTAS.items() if "the player-round roster rule" in r}
    assert roster_cases == {
        f"{t}.{m}"
        for t in ("fact_player_round", "fact_match_player")
        for m in ("adr", "kast_rate", "kpr", "multikill_round_rate")
    } | {"fact_player_round.survival_rate", "fact_match_player.rating_proxy"}
    # The boundary-state roster is history, not the current rule.
    assert not any("includes boundary-state players" in H._REBUILT_SILVER_DELTAS[m] for m in roster_cases)


def test_team_grain_cases_carry_the_rebuild_reason_not_the_identity_boundary_note():
    notes = list(H._ROOT_CAUSE_NOTES.values()) + list(H._REBUILT_SILVER_DELTAS.values())
    assert not any("until the full-history rebuild lands" in n for n in notes)
    # Team-round cases and fact_match_team.defuse_success_rate use the 2026-11-14 reason.
    for metric_id in EXPECTED_REBUILT_SILVER_DELTAS:
        if metric_id.startswith(("fact_team_round.", "fact_match_team.")):
            assert metric_id not in H._ROOT_CAUSE_NOTES
