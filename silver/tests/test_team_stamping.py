"""Team rows carry the clan of their starting-side slot.

Expected values come from the spec (silver-data-integrity-spec.md, story 18 and
"Team and player stamping") and from the side schedule it states (sides swap
before rounds 13, 28, 34, 40): the team that starts CT is CT in rounds 1-12,
T in 13-27, CT in 28-33, T in 34-39, CT from 40. The fixtures write that
schedule by hand, not through the code under test.

A round off the schedule is decided from the players: the clan
labels of the team rows are what the stamp corrects, so they never decide it.
The cases come from the smoke maps: 2389546/2 rounds 1-4 and 2389681/3 rounds
18-20 (labels inverted, players on the schedule), 2394647/1 rounds 13-22 and
2397810/2 rounds 1-8 (labels off the schedule while the players swapped on it),
2391989/3 round 13 (aborted instance played without the swap). A map whose
players really stand off the schedule keeps its sides; none is left in the T26
silver (the report lists the evidence).
"""

from pathlib import Path

import duckdb
import pytest

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import (
    TeamEventStatesDuckDBPipeline,
    TeamStatesDuckDBPipeline,
)
from silver.pipeline import team_side_evidence, team_stamping
from silver.pipeline.identity_resolution import register_identity_map_tables
from silver.pipeline.round_numbering import is_side_swap_round, side_swap_parity_sql

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"
T, CT = 2, 3
FIRST_SLOT, SECOND_SLOT = "Alpha", "Bravo"
LAST_ROUND = 40


def _first_slot_is_ct(round_num):
    """Hand-written schedule of the spec: swaps before rounds 13, 28, 34, 40."""
    if round_num <= 12:
        return True
    if round_num <= 27:
        return False
    if round_num <= 33:
        return True
    if round_num <= 39:
        return False
    return True


def _expected_clan(team, round_num):
    first_is_ct = _first_slot_is_ct(round_num)
    return FIRST_SLOT if (team == CT) == first_is_ct else SECOND_SLOT


def _other(clan):
    return SECOND_SLOT if clan == FIRST_SLOT else FIRST_SLOT


def _rows(match_id=1, map_partition=1, rounds=range(1, LAST_ROUND + 1), per_side=6,
          stale=(), labels=None, drop_clan=()):
    """Team rows: ``per_side`` rows per side and round, labelled with the clan the
    schedule gives. ``stale`` lists (round, count): the first ``count`` rows of each
    side in that round carry the opponent's clan (late clan update at a swap).
    ``labels`` maps (round, team) to a clan overriding the whole round."""
    stale = dict(stale)
    rows = []
    tick = 1000 * match_id
    for round_num in rounds:
        for team in (CT, T):
            for i in range(per_side):
                clan = _expected_clan(team, round_num)
                if i < stale.get(round_num, 0):
                    clan = _other(clan)
                if labels and (round_num, team) in labels:
                    clan = labels[(round_num, team)]
                if (round_num, team, i) in drop_clan:
                    clan = None
                tick += 1
                rows.append(
                    {
                        "match_id": match_id,
                        "map_partition": map_partition,
                        "round_num": round_num,
                        "tick": tick,
                        "team": team,
                        "clan_name": clan,
                    }
                )
    return rows


def _players(rounds=range(1, LAST_ROUND + 1), off_schedule=(), per_side=5, ordinal=1,
             unknown_rounds=(), match_id=1, map_partition=1, clans=(FIRST_SLOT, SECOND_SLOT)):
    """Evidence rows: ``per_side`` players on each side and round, standing where the
    schedule puts their clan, except in ``off_schedule`` rounds (sides swapped).
    Rounds in ``unknown_rounds`` have no player evidence."""
    first, second = clans
    rows = []
    for round_num in rounds:
        if round_num in unknown_rounds:
            continue
        for team in (CT, T):
            clan = first if _expected_clan(team, round_num) == FIRST_SLOT else second
            if round_num in off_schedule:
                clan = second if clan == first else first
            rows.append(
                {
                    "match_id": match_id,
                    "map_partition": map_partition,
                    "round_num": round_num,
                    "round_instance_ordinal": ordinal,
                    "team": team,
                    "clan_norm": clan.lower(),
                    "players": per_side,
                }
            )
    return rows


def _sql_value(value):
    return "NULL" if value is None else f"'{value}'" if isinstance(value, str) else str(value)


def _make_source(con, rows, table="team_source", with_event_id=False):
    selects = []
    for n, row in enumerate(rows):
        event = f"'e{n}' AS event_id, " if with_event_id else ""
        selects.append(
            f"SELECT {event}{row['match_id']}::BIGINT AS match_id, "
            f"{row['map_partition']}::BIGINT AS map_partition, "
            f"{row['round_num']}::INT AS round_num, {row['tick']}::BIGINT AS tick, "
            f"{row['team']}::INT AS team, "
            f"{_sql_value(row['clan_name'])}::VARCHAR AS clan_name, "
            f"2000::INT AS money, 12000::INT AS equipment_value, 5::INT AS alive_players, "
            f"DATE '2026-04-11' AS match_date"
        )
    con.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS " + " UNION ALL ".join(selects))


def _alias_rows(match_id=1, map_partition=1):
    return [
        {
            "match_id": match_id,
            "map_partition": map_partition,
            "raw_name_normalized": normalized,
            "hltv_team_id": team_id,
            "canonical_team_name": canonical,
            "status": "auto_confident",
            "method": "exact",
            "score": 1.0,
        }
        for normalized, team_id, canonical in (
            ("alpha", 100, "Alpha Gaming"),
            ("bravo", 200, "Bravo Gaming"),
        )
    ]


def _run(rows, pipeline_class=TeamEventStatesDuckDBPipeline, alias=True, extra_alias=(),
         players=None):
    """``players``: evidence rows (``_players``); the default is every round on the schedule."""
    con = duckdb.connect(":memory:")
    team_side_evidence.register(con, _players() if players is None else players)
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    register_identity_map_tables(con, [], (_alias_rows() + list(extra_alias)) if alias else [])
    with_event_id = pipeline_class is TeamEventStatesDuckDBPipeline
    _make_source(con, rows, with_event_id=with_event_id)
    pipeline = pipeline_class(con, config)
    result = con.execute(pipeline._build_transform_sql("team_source"))
    columns = [c[0] for c in result.description]
    out = [dict(zip(columns, r)) for r in result.fetchall()]
    return out, pipeline


@pytest.fixture(params=[TeamEventStatesDuckDBPipeline, TeamStatesDuckDBPipeline],
                ids=["team_event_states", "team_states"])
def pipeline_class(request):
    return request.param


def test_swap_parity_sql_matches_the_schedule():
    con = duckdb.connect(":memory:")
    swaps = 0
    for round_num in range(1, 80):
        swaps += is_side_swap_round(round_num)
        got = con.execute(f"SELECT {side_swap_parity_sql(str(round_num))}").fetchone()[0]
        assert got == swaps % 2, round_num


def test_swap_boundary_rows_carry_their_slot_clan(pipeline_class):
    """Stale rows at the start of every swap round (13, 28, 34, 40) get the
    clan of their slot, never the opponent's."""
    stale = [(13, 2), (28, 2), (34, 2), (40, 2)]
    out, _ = _run(_rows(stale=stale), pipeline_class)
    assert len(out) == LAST_ROUND * 12
    wrong = [
        (r["round_num"], r["team_id"], r["clan_name"])
        for r in out
        if r["clan_name"] != _expected_clan(r["team_id"], r["round_num"])
    ]
    assert wrong == []


def test_round_one_inverted_block_is_stamped(pipeline_class):
    """Round 1 rows whose side->clan mapping is inverted (the pre-live block
    of maps without a decided live start) carry the slot clan."""
    out, _ = _run(_rows(stale=[(1, 3)], rounds=range(1, 25)), pipeline_class)
    round_one = [r for r in out if r["round_num"] == 1]
    assert len(round_one) == 12
    assert all(r["clan_name"] == _expected_clan(r["team_id"], 1) for r in round_one)


def test_alias_map_stamps_team_id_from_the_stamped_clan():
    """team_event_states: the team id is no longer null and the stale rows of
    round 13 get the id of the slot's team, not of the opponent."""
    out, pipeline = _run(_rows(stale=[(13, 3)]))
    assert all(r["team_hltv_id"] is not None for r in out)
    for r in out:
        expected = 100 if _expected_clan(r["team_id"], r["round_num"]) == FIRST_SLOT else 200
        assert r["team_hltv_id"] == expected
        assert r["team_canonical_name"] == ("Alpha Gaming" if expected == 100 else "Bravo Gaming")
        assert r["team_identity_status"] == "auto_confident"
    assert pipeline.stats["identity_resolution"]["team_state_canonical_fields"] is True


def test_team_states_alias_map_follows_the_stamped_clan():
    out, _ = _run(_rows(stale=[(13, 3)]), TeamStatesDuckDBPipeline)
    expected_ids = {
        (r["round_num"], r["team_id"]): 100
        if _expected_clan(r["team_id"], r["round_num"]) == FIRST_SLOT
        else 200
        for r in out
    }
    assert all(r["team_hltv_id"] == expected_ids[(r["round_num"], r["team_id"])] for r in out)


def test_ids_stay_null_without_an_alias_map():
    out, _ = _run(_rows(stale=[(13, 3)]), alias=False)
    assert {r["team_hltv_id"] for r in out} == {None}
    # The clan stamp does not depend on the alias map.
    assert all(r["clan_name"] == _expected_clan(r["team_id"], r["round_num"]) for r in out)


def test_whitespace_only_clan_does_not_vote_for_a_slot():
    """A clan of tabs and newlines is blank: it cannot outvote the clan the slot
    carries in the other rounds, and its rows take that clan."""
    labels = {
        (round_num, team): "\t\n"
        for round_num in range(1, 31)
        for team in (CT, T)
        if _expected_clan(team, round_num) == FIRST_SLOT
    }
    out, _ = _run(_rows(labels=labels))
    assert all(r["clan_name"] == _expected_clan(r["team_id"], r["round_num"]) for r in out)


def test_mid_map_rename_takes_the_majority_clan_and_one_id():
    """Alpha plays as "Alpha Esports" from round 30: the slot has one clan (the
    majority, "Alpha": 29 of 40 rounds) and one team id on every row."""
    labels = {}
    for round_num in range(30, LAST_ROUND + 1):
        for team in (CT, T):
            if _expected_clan(team, round_num) == FIRST_SLOT:
                labels[(round_num, team)] = "Alpha Esports"
    out, _ = _run(_rows(labels=labels))
    first_slot_rows = [r for r in out if _expected_clan(r["team_id"], r["round_num"]) == FIRST_SLOT]
    assert {r["clan_name"] for r in first_slot_rows} == {"Alpha"}
    assert {r["team_hltv_id"] for r in first_slot_rows} == {100}


def test_round_with_sides_off_the_schedule_per_the_players_takes_the_swapped_clans(pipeline_class):
    """The players stand on swapped sides in round 14 and the labels agree (a map whose
    sides were swapped off the schedule, 2394647/1): the rest of the map is stamped to the
    schedule, round 14 to the swapped sides."""
    labels = {(14, CT): _expected_clan(T, 14), (14, T): _expected_clan(CT, 14)}
    out, pipeline = _run(_rows(labels=labels, stale=[(13, 2)]), pipeline_class,
                         players=_players(off_schedule={14}))
    for r in out:
        schedule = _expected_clan(r["team_id"], r["round_num"])
        if r["round_num"] == 14:
            assert r["clan_name"] == _other(schedule)
        else:
            assert r["clan_name"] == schedule
    stats = pipeline.stats["team_stamp"]["maps"]["1:1"]
    assert stats["rounds_off_schedule"] == 1
    assert stats["rows_restamped"] == 4  # round 13: two stale rows per side


def test_long_off_schedule_stretch_with_agreeing_labels_is_left_as_observed(pipeline_class):
    """The players stand off the schedule for a stretch of rounds and the labels agree
    with them: nothing is changed (a map whose sides really were swapped)."""
    for stretch in (range(13, 23), range(1, 9)):
        labels = {}
        for round_num in stretch:
            labels[(round_num, CT)] = _expected_clan(T, round_num)
            labels[(round_num, T)] = _expected_clan(CT, round_num)
        out, pipeline = _run(_rows(labels=labels, rounds=range(1, 41)), pipeline_class,
                             players=_players(off_schedule=set(stretch)))
        for r in out:
            schedule = _expected_clan(r["team_id"], r["round_num"])
            assert r["clan_name"] == (_other(schedule) if r["round_num"] in stretch else schedule)
        stats = pipeline.stats["team_stamp"]["maps"]["1:1"]
        assert stats["rounds_off_schedule"] == len(stretch)
        assert stats["rows_restamped"] == 0


def test_inverted_labels_with_players_on_the_schedule_are_stamped_to_the_schedule(pipeline_class):
    """2389546/2 rounds 1-4, 2389681/3 rounds 18-20, 2394647/1 rounds 13-22: whole rounds
    carry the opponent slot's clan on every row while the players stand on the schedule.
    The labels must not decide the sides: the rows take the schedule's clan."""
    for inverted in (range(1, 5), range(18, 21), range(13, 23)):
        labels = {}
        for round_num in inverted:
            labels[(round_num, CT)] = _expected_clan(T, round_num)
            labels[(round_num, T)] = _expected_clan(CT, round_num)
        out, pipeline = _run(_rows(labels=labels), pipeline_class)
        assert [r for r in out if r["clan_name"] != _expected_clan(r["team_id"], r["round_num"])] == []
        stats = pipeline.stats["team_stamp"]["maps"]["1:1"]
        assert stats["rounds_off_schedule"] == 0
        assert stats["rows_restamped"] == len(inverted) * 12


def test_labels_on_the_schedule_with_players_opposite_are_stamped_to_the_players(pipeline_class):
    """The team rows sit on the schedule, the players on the opposite sides in that one
    round (an aborted instance played without the swap, 2391989/3 round 13). The rows take
    the clan the players show."""
    out, pipeline = _run(_rows(), pipeline_class, players=_players(off_schedule={17}))
    for r in out:
        schedule = _expected_clan(r["team_id"], r["round_num"])
        assert r["clan_name"] == (_other(schedule) if r["round_num"] == 17 else schedule)
    assert pipeline.stats["team_stamp"]["maps"]["1:1"]["rounds_off_schedule"] == 1


def test_round_without_player_evidence_or_with_a_tie_follows_the_schedule(pipeline_class):
    labels = {}
    for round_num in (5, 6):
        labels[(round_num, CT)] = _expected_clan(T, round_num)
        labels[(round_num, T)] = _expected_clan(CT, round_num)
    players = [
        row for row in _players(unknown_rounds={5})
        if row["round_num"] != 6
    ]
    # round 6: two players against two, same number on the schedule and against it
    for team in (CT, T):
        for clan in (FIRST_SLOT, SECOND_SLOT):
            players.append({"match_id": 1, "map_partition": 1, "round_num": 6,
                            "round_instance_ordinal": 1, "team": team,
                            "clan_norm": clan.lower(), "players": 2})
    out, pipeline = _run(_rows(labels=labels), pipeline_class, players=players)
    assert [r for r in out if r["clan_name"] != _expected_clan(r["team_id"], r["round_num"])] == []
    stats = pipeline.stats["team_stamp"]["maps"]["1:1"]
    assert stats["rounds_without_player_evidence"] == 1  # round 5; round 6 is a tie, decided
    assert stats["rounds_off_schedule"] == 0


def test_without_side_evidence_every_round_follows_the_schedule(pipeline_class):
    labels = {(14, CT): _expected_clan(T, 14), (14, T): _expected_clan(CT, 14)}
    con = duckdb.connect(":memory:")
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    _make_source(con, _rows(labels=labels), with_event_id=pipeline_class is TeamEventStatesDuckDBPipeline)
    pipeline = pipeline_class(con, config)
    result = con.execute(pipeline._build_transform_sql("team_source"))
    columns = [c[0] for c in result.description]
    out = [dict(zip(columns, r)) for r in result.fetchall()]
    assert all(r["clan_name"] == _expected_clan(r["team_id"], r["round_num"]) for r in out)
    stats = pipeline.stats["team_stamp"]
    assert stats["side_evidence"]["enabled"] is False
    assert stats["maps"]["1:1"]["rounds_without_player_evidence"] == 40


def test_both_team_tables_decide_the_same_rounds_from_the_same_evidence():
    labels = {(r, t): _expected_clan(T if t == CT else CT, r) for r in (3, 4) for t in (CT, T)}
    rows = _rows(labels=labels)
    players = _players(off_schedule={20})
    by_table = {}
    for cls in (TeamStatesDuckDBPipeline, TeamEventStatesDuckDBPipeline):
        out, _ = _run(rows, cls, players=players)
        by_table[cls] = {(r["round_num"], r["team_id"], r["clan_name"]) for r in out}
    assert by_table[TeamStatesDuckDBPipeline] == by_table[TeamEventStatesDuckDBPipeline]
    wrong = [k for k in by_table[TeamStatesDuckDBPipeline]
             if k[2] != (_other(_expected_clan(k[1], k[0])) if k[0] == 20 else _expected_clan(k[1], k[0]))]
    assert wrong == []


def test_round_instances_are_decided_apart_when_the_table_carries_the_ordinal():
    """Round 13 played first without the half-time swap (aborted instance 1) and again
    swapped (decided instance 2): each instance follows its own players."""
    con = duckdb.connect(":memory:")
    team_side_evidence.register(
        con,
        _players(rounds=[13], off_schedule={13}, ordinal=1)  # aborted: players unswapped
        + _players(rounds=[13], ordinal=2),  # decided: on the schedule (swapped sides)
    )
    sources = []
    for ordinal in (1, 2):
        for team in (CT, T):
            for tick in range(5):
                sources.append(
                    f"SELECT 1::BIGINT AS match_id, 1::BIGINT AS map_partition, 13::INT AS round_num, "
                    f"{ordinal}::SMALLINT AS round_instance_ordinal, {team}::INT AS team, "
                    f"'{_expected_clan(team, 13) if ordinal == 2 else _expected_clan(T if team == CT else CT, 13)}'"
                    f"::VARCHAR AS clan_name"
                )
    # The slot majority needs both slots voted: add schedule rows of round 1.
    for team in (CT, T):
        for _ in range(5):
            sources.append(
                f"SELECT 1::BIGINT, 1::BIGINT, 1::INT, 1::SMALLINT, {team}::INT, "
                f"'{_expected_clan(team, 1)}'::VARCHAR"
            )
    con.execute("CREATE TEMP TABLE inst AS " + " UNION ALL ".join(sources))
    columns = {"match_id", "map_partition", "round_num", "round_instance_ordinal", "team", "clan_name"}
    ctes, final = team_stamping.build_ctes(
        "inst", set(columns), lambda c: f"lower(trim({c}))", False, False, side_evidence_available=True
    )
    rows = con.execute(
        "WITH " + ",\n".join(ctes)
        + f" SELECT round_instance_ordinal, team, clan_name FROM {final} WHERE round_num = 13"
    ).fetchall()
    # Instance 1 players are unswapped (off the schedule of round 13): their rows take the
    # unswapped clan; instance 2 follows the schedule.
    assert {(o, t, c) for o, t, c in rows} == {
        (1, CT, _expected_clan(T, 13)), (1, T, _expected_clan(CT, 13)),
        (2, CT, _expected_clan(CT, 13)), (2, T, _expected_clan(T, 13)),
    }


def test_tied_slot_has_no_majority_and_keeps_its_clans():
    """A first slot with two clans at equal counts is not decided by a tiebreak."""
    rows = _rows(rounds=range(1, 3), per_side=4, labels={(2, CT): "Zeta"})
    out, pipeline = _run(rows)
    assert {(r["round_num"], r["team_id"], r["clan_name"]) for r in out} == {
        (1, CT, "Alpha"), (1, T, "Bravo"), (2, CT, "Zeta"), (2, T, "Bravo"),
    }
    assert pipeline.stats["team_stamp"]["maps"]["1:1"]["slots_resolved"] is False
    assert pipeline.stats["team_stamp"]["maps"]["1:1"]["rows_restamped"] == 0


def test_maps_are_stamped_independently():
    """The second map (other clans, swapped start) is voted on its own."""
    second = _rows(match_id=2, rounds=range(1, 25), stale=[(13, 3)])
    for row in second:
        row["clan_name"] = {"Alpha": "Carbon", "Bravo": "Delta"}[row["clan_name"]]
    out, _ = _run(_rows(rounds=range(1, 25), stale=[(13, 3)]) + second,
                  extra_alias=_alias_rows(match_id=2))
    for r in out:
        base = _expected_clan(r["team_id"], r["round_num"])
        assert r["clan_name"] == (base if r["match_id"] == 1 else {"Alpha": "Carbon", "Bravo": "Delta"}[base])


def test_rows_without_clan_take_the_slot_clan_and_other_rows_are_untouched():
    rows = _rows(rounds=range(1, 25), drop_clan={(5, CT, 0), (5, T, 0)})
    rows.append({"match_id": 1, "map_partition": 1, "round_num": 3, "tick": 2,
                 "team": 1, "clan_name": "Spectators FC"})
    out, _ = _run(rows)
    by_key = {(r["round_num"], r["team_id"], r["tick"]): r for r in out}
    assert by_key[(3, 1, 2)]["clan_name"] == "Spectators FC"  # spectator side
    filled = [r for r in out if r["round_num"] == 5]
    assert {r["clan_name"] for r in filled if r["team_id"] == CT} == {"Alpha"}
    assert {r["clan_name"] for r in filled if r["team_id"] == T} == {"Bravo"}


def test_row_count_and_other_columns_are_unchanged():
    rows = _rows(stale=[(13, 3)])
    out, _ = _run(rows)
    assert len(out) == len(rows)
    assert sorted(r["tick"] for r in out) == sorted(r["tick"] for r in rows)


def test_per_map_statistics_count_restamped_rows():
    out, pipeline = _run(_rows(stale=[(13, 3), (28, 1)]))
    stats = pipeline.stats["team_stamp"]
    assert stats["maps"]["1:1"] == {
        "rows_restamped": 3 * 2 + 1 * 2,
        "rounds_off_schedule": 0,
        "rounds_without_player_evidence": 0,
        "slots_resolved": True,
    }
    assert stats["rows_restamped"] == 8
