"""The round roster is the players alive and armed at a live sample plus the event actors.

Smoke finding D: round 1 of 126 maps did not hold five players per side. A
passive player (alive all round, no kill, damage, flash or economy event, no
player_event_states row) was missing, and a sixth zero-activity member (a coach
or observer listed in player_event_states, never alive) was present.

Spec (silver-data-integrity-spec.md story 32 and investigation D):
a round member is a player alive at some LIVE player_states sample of the round
(side 2 or 3, neither post-round nor in an aborted instance) or an event actor.
A player_event_states-only member that is never alive at a live sample is not a
member. The rule holds for every round, not only round 1. A player who
has a live sample in the round but is dead at every one of them, with no event, is
a member when he is alive at a live sample in ANY round of the map (he died at
once, or was killed before the first sample); coaches and observers are never
alive at a live sample of the map. The existing ghost-row filter (no identity and
no activity) still applies to the roster.

Two follow-up fixes: (a) the ghost-row filter also reads the clan from player_states, so an
unresolved (no HLTV id) passive player with a clan and no event is kept; (b) a coach
is reported alive at a few freeze-time samples but never holds a weapon, so the
membership flag is "alive WITH a weapon in hand at a live sample of the map".

The REAL ``int_player_round_identity.sql`` and ``int_players_in_round.sql`` are
rendered with jinja2 (the real ``gold_scope_predicate`` macro, ``source`` mapped
to ``silver_<table>``, ``ref`` to the table of the same name) and their output
feeds the REAL ``fact_player_round`` ``model(dbt, con)`` entry point on a scratch
in-memory DuckDB (``write_gold_delta`` and the OVH credential lookup stubbed).
Nothing is written anywhere. Expected rosters are written by hand from the rules
above.
"""

from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

import duckdb
import pytest
import yaml
from jinja2 import Environment
from window_macros import install_window, macro_source

pytestmark = pytest.mark.usefixtures("scratch_gold_v2_bucket")

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

MATCH_ID = 1
MAP_PARTITION = 1
MATCH_DATE = "2026-03-10"
T_SIDE, CT_SIDE = 2, 3
WINDOW = {"window_start_date": "2026-03-01", "window_end_date": "2026-03-31"}

TEAM_T = [101, 102, 103, 104, 105]
PASSIVE = 103  # alive at live samples; no event, no boundary state
TEAM_CT = [201, 202, 203, 204]  # fifth slot is held by the bot below
BOT = 0  # a bot that took a disconnected player's slot (steam id 0)
COACH = 301  # boundary state and spawn economy rows, never alive
OBSERVER = 302  # alive samples, but on the spectator side
PRE_LIVE_ONLY = 401  # alive only in an aborted instance
POST_ROUND_ONLY = 402  # alive only after the round ended
FREEZE_COACH = 303  # alive at a live sample without a weapon, never acts


# --------------------------------------------------------------------------
# Harness
# --------------------------------------------------------------------------


def _render(model: str) -> str:
    macros = macro_source("gold_scope_predicate.sql")
    body = (MODELS_DIR / f"{model}.sql").read_text(encoding="utf-8")
    env = Environment()
    env.globals["config"] = lambda **_kw: ""
    env.globals["source"] = lambda _schema, table: f"silver_{table}"
    env.globals["ref"] = lambda name: name
    env.globals["var"] = lambda name, default=None: WINDOW.get(name, default)
    install_window(env, WINDOW)
    return env.from_string(macros + "\n" + body).render()


def _columns_read(model: str, alias: str) -> list[str]:
    body = (MODELS_DIR / f"{model}.sql").read_text(encoding="utf-8")
    body = re.sub(r"\{#.*?#\}", "", body, flags=re.DOTALL)
    return sorted(set(re.findall(rf"\b{alias}\.(\w+)", body)))


TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "tick": "BIGINT",
    "steam_id_64": "BIGINT",
    "player_steam_id": "BIGINT",
    "attacker_steam_id": "BIGINT",
    "victim_steam_id": "BIGINT",
    "flasher_steam_id": "BIGINT",
    "flashed_steam_id": "BIGINT",
    "player_hltv_id": "INTEGER",
    "player_team_hltv_id": "INTEGER",
    "team_id": "INTEGER",
    "is_alive": "BOOLEAN",
    "is_post_round": "BOOLEAN",
    "is_aborted_instance": "BOOLEAN",
    "is_non_player": "BOOLEAN",
}


def _create(con, table: str, columns: dict[str, str], rows: list[dict]) -> None:
    ddl = ", ".join(f'"{name}" {typ}' for name, typ in columns.items())
    con.execute(f'CREATE TABLE "{table}" ({ddl})')
    for row in rows:
        unknown = set(row) - set(columns)
        assert not unknown, f"{table}: undeclared fixture columns {unknown}"
        names = ", ".join(f'"{k}"' for k in row)
        marks = ", ".join("?" for _ in row)
        con.execute(f'INSERT INTO "{table}" ({names}) VALUES ({marks})', list(row.values()))


def _silver_columns(model: str, alias: str) -> dict[str, str]:
    # match_date is read by the scope predicate macro, not by the model text.
    names = set(_columns_read(model, alias)) | {"match_date"}
    return {c: TYPES.get(c, "VARCHAR") for c in sorted(names)}


def _declared_columns() -> dict[str, list[tuple[str, str]]]:
    declared: dict[str, list[tuple[str, str]]] = {}
    for path in sorted(MODELS_DIR.glob("schema_*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for model in doc.get("models", []):
            cols = [(c["name"], c["data_type"]) for c in model.get("columns", []) if "data_type" in c]
            for test in model.get("tests", []) or []:
                if isinstance(test, dict) and "schema_contract" in test:
                    cols = [
                        (c["name"], c["data_type"])
                        for c in test["schema_contract"]["arguments"]["columns"]
                    ]
            if cols:
                declared[model["name"]] = cols
    return declared


DECLARED = _declared_columns()


class _StubDbt:
    def __init__(self, con):
        self._con = con

    def config(self, **_kwargs) -> None:
        return None

    def ref(self, name: str):
        return self._con.table(name)


def _key(round_num: int) -> dict:
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
    }


def _state(
    tick,
    steam,
    team_id,
    *,
    round_num=1,
    alive=True,
    post_round=False,
    aborted=False,
    named=True,
    weapon="Knife",
    hltv=True,
):
    """``named`` gives the player a clan, ``hltv`` an HLTV id (``named=True,
    hltv=False`` is a real player silver could not resolve); ``weapon`` is the
    active weapon, "" for a coach pawn that never holds one."""
    return {
        **_key(round_num),
        "tick": tick,
        "steam_id_64": steam,
        # A silver-resolved identity (HLTV id, clan) for every real player; the
        # bot carries none, as in real silver.
        "player_hltv_id": steam if (named and hltv) else None,
        "clan_name": ("Alpha" if team_id == T_SIDE else "Beta") if named else None,
        "team_id": team_id,
        "team": {T_SIDE: "T", CT_SIDE: "CT", 1: "Spectator"}.get(team_id),
        "active_weapon": weapon,
        "is_alive": alive,
        "is_post_round": post_round,
        "is_aborted_instance": aborted,
    }


def _kill(round_num: int, killer: int, victim: int) -> dict:
    return {
        **_key(round_num),
        "tick": 600,
        "killer_steam_id": killer,
        "victim_steam_id": victim,
        "killer_team_id": T_SIDE if killer in TEAM_T else CT_SIDE,
        "victim_team_id": T_SIDE if victim in TEAM_T else CT_SIDE,
        "killer_team": "T" if killer in TEAM_T else "CT",
        "victim_team": "T" if victim in TEAM_T else "CT",
        "killer_name": "a",
        "victim_name": "b",
    }


def _round_states(round_num: int) -> list[dict]:
    """Ten players alive at live samples, plus the non-members of the round."""
    states = []
    for steam in TEAM_T:
        states.append(_state(500, steam, T_SIDE, round_num=round_num))
    for steam in TEAM_CT:
        states.append(_state(500, steam, CT_SIDE, round_num=round_num))
    states.append(_state(500, BOT, CT_SIDE, round_num=round_num, named=False))
    # A coach: a side and a clan, a state row at every sample, never alive.
    states.append(_state(500, COACH, T_SIDE, round_num=round_num, alive=False))
    states.append(_state(550, COACH, T_SIDE, round_num=round_num, alive=False))
    # A coach that CS2 reports alive at a freeze-time sample, never with a weapon.
    states.append(_state(520, FREEZE_COACH, CT_SIDE, round_num=round_num, weapon=""))
    # An observer: alive samples, but on the spectator side.
    states.append(_state(500, OBSERVER, 1, round_num=round_num))
    # Alive only in an aborted instance, and alive only after the round ended.
    states.append(_state(300, PRE_LIVE_ONLY, T_SIDE, round_num=round_num, aborted=True))
    states.append(_state(900, POST_ROUND_ONLY, CT_SIDE, round_num=round_num, post_round=True))
    return states


def _build_rosters(
    rounds: list[int],
    monkeypatch,
    *,
    states=_round_states,
    bot_dies: bool = False,
    extra_kills: list[dict] | None = None,
    extra_damage: list[dict] | None = None,
    extra_flashes: list[dict] | None = None,
    event_states: list[dict] | None = None,
) -> dict[int, list[dict]]:
    """Run the real int SQL and the real fact_player_round on fixture silver.

    ``states`` builds the player_states rows of one round. ``bot_dies`` adds a
    kill whose victim is the bot (the only event the bot can have).
    ``extra_kills`` adds kill rows (e.g. a kill by a player in a later round),
    ``extra_damage`` rows of int_player_round_damage_events_scoped,
    ``extra_flashes`` rows of int_player_round_flash_events_scoped (both also feed
    the silver source of int_players_in_round).
    ``event_states`` are silver player_event_states rows (``_event_state``) read
    by the real int_map_non_players; none (the default) is a map without
    player_event_states rows, where silver has no non-player flag."""
    path = MODELS_DIR / "fact_player_round.py"
    spec = importlib.util.spec_from_file_location("_roster_fact_player_round", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", WINDOW["window_start_date"])
    monkeypatch.setenv("DBT_WINDOW_END_DATE", WINDOW["window_end_date"])
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kw: None)

    state_rows = [s for r in rounds for s in states(r)]
    kill_rows = [_kill(r, TEAM_T[0], TEAM_CT[0]) for r in rounds]
    if bot_dies:
        kill_rows += [_kill(r, TEAM_T[1], BOT) for r in rounds]
    kill_rows += extra_kills or []
    # Spawn pickup / equip rows exist for every entity of the round, the coach and
    # the observer included (real silver: two rows per round for a coach).
    economy = [
        {**_key(r), "player_steam_id": steam}
        for r in rounds
        for steam in [*TEAM_T, *TEAM_CT, COACH, OBSERVER, FREEZE_COACH]
    ]

    con = duckdb.connect(":memory:")
    try:
        materialized = {"int_player_round_identity", "int_players_in_round", "int_map_non_players"}
        for model, cols in DECLARED.items():
            if model in materialized:
                continue
            ddl = ", ".join(f'"{n}" {t}' for n, t in cols)
            con.execute(f'CREATE TABLE "{model}" ({ddl})')

        def insert(model: str, rows: list[dict]) -> None:
            for row in rows:
                unknown = set(row) - {n for n, _ in DECLARED[model]}
                assert not unknown, f"{model}: undeclared fixture columns {unknown}"
                names = ", ".join(f'"{k}"' for k in row)
                marks = ", ".join("?" for _ in row)
                con.execute(f'INSERT INTO "{model}" ({names}) VALUES ({marks})', list(row.values()))

        # Silver sources read by the two ints.
        _create(con, "silver_player_states", _silver_columns("int_player_round_identity", "ps"), state_rows)
        damage_columns = _silver_columns("int_players_in_round", "de")
        _create(
            con,
            "silver_damage_events",
            damage_columns,
            [{k: v for k, v in row.items() if k in damage_columns} for row in extra_damage or []],
        )
        flash_columns = _silver_columns("int_players_in_round", "fe")
        _create(
            con,
            "silver_flash_events",
            flash_columns,
            [{k: v for k, v in row.items() if k in flash_columns} for row in extra_flashes or []],
        )
        _create(
            con,
            "silver_player_event_states",
            _silver_columns("int_map_non_players", "pes"),
            event_states or [],
        )
        scope = [{**_key(r)} for r in rounds]
        con.execute('DROP TABLE IF EXISTS "int_run_scope"')
        _create(
            con,
            "int_run_scope",
            {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "match_date": "DATE"},
            scope,
        )
        insert("int_kills_clean", kill_rows)
        insert("int_player_round_damage_events_scoped", extra_damage or [])
        insert("int_player_round_flash_events_scoped", extra_flashes or [])
        insert("int_player_round_economy_events_scoped", economy)
        insert(
            "int_round_base",
            [
                {**_key(r), "winner_team_id": T_SIDE, "ct_score": 0, "t_score": 1}
                for r in rounds
            ],
        )
        insert(
            "int_round_capture_status",
            [
                {
                    **_key(r),
                    "event_state_capture_status": "captured",
                    "has_player_event_states": True,
                    "has_team_event_states": False,
                }
                for r in rounds
            ],
        )
        # Boundary states: every real player except the passive one, and the
        # coach. A boundary state alone must not make a player a member.
        boundary = [s for s in [*TEAM_T, *TEAM_CT, COACH, FREEZE_COACH] if s != PASSIVE]
        insert(
            "int_player_round_state",
            [{**_key(r), "player_steam_id": s} for r in rounds for s in boundary],
        )

        for model in ("int_player_round_identity", "int_players_in_round", "int_map_non_players"):
            con.execute(f'CREATE TABLE "{model}" AS {_render(model)}')

        rows = module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()
    by_round: dict[int, list[dict]] = {}
    for row in rows:
        by_round.setdefault(row["round_num"], []).append(row)
    return by_round


def _players(rows: list[dict], side: str | None = None) -> set[int]:
    return {r["player_steam_id"] for r in rows if side is None or r["player_side"] == side}


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------


def test_round_one_has_five_players_per_side(monkeypatch):
    rows = _build_rosters([1], monkeypatch, bot_dies=True)[1]
    assert _players(rows, "T") == set(TEAM_T)
    assert _players(rows, "CT") == {*TEAM_CT, BOT}


def test_a_passive_player_alive_without_an_event_is_a_member(monkeypatch):
    rows = _build_rosters([1], monkeypatch)[1]
    passive = next(r for r in rows if r["player_steam_id"] == PASSIVE)
    assert passive["player_side"] == "T"
    assert (passive["kills"], passive["deaths"]) == (0, 0)


def test_a_coach_with_boundary_state_and_spawn_economy_rows_is_not_a_member(monkeypatch):
    rows = _build_rosters([1], monkeypatch)[1]
    assert COACH not in _players(rows)


def test_a_bot_with_steam_id_zero_that_holds_a_slot_and_acts_is_a_member(monkeypatch):
    rows = _build_rosters([1], monkeypatch, bot_dies=True)[1]
    bot = next(r for r in rows if r["player_steam_id"] == BOT)
    assert bot["player_side"] == "CT"
    assert bot["deaths"] == 1


def test_an_idle_bot_without_identity_is_dropped_by_the_ghost_row_filter(monkeypatch):
    # Spec card section 1: a roster row with no identity and no activity is a ghost
    # row. The bot is alive, but silver resolves no HLTV id for steam id 0.
    rows = _build_rosters([1], monkeypatch)[1]
    assert BOT not in _players(rows)


def test_a_bot_that_is_never_alive_is_not_a_member(monkeypatch):
    def dead_bot(round_num):
        states = [s for s in _round_states(round_num) if s["steam_id_64"] != BOT]
        return [*states, _state(500, BOT, CT_SIDE, round_num=round_num, alive=False, named=False)]

    rows = _build_rosters([1], monkeypatch, states=dead_bot)[1]
    assert BOT not in _players(rows)


def test_alive_samples_on_the_spectator_side_do_not_make_a_member(monkeypatch):
    rows = _build_rosters([1], monkeypatch)[1]
    assert OBSERVER not in _players(rows)


def test_alive_only_in_an_aborted_instance_or_after_the_round_is_not_a_member(monkeypatch):
    rows = _build_rosters([1], monkeypatch)[1]
    assert PRE_LIVE_ONLY not in _players(rows)
    assert POST_ROUND_ONLY not in _players(rows)


def test_the_rule_holds_for_every_round_not_only_round_one(monkeypatch):
    by_round = _build_rosters([1, 2, 17], monkeypatch, bot_dies=True)
    expected = {*TEAM_T, *TEAM_CT, BOT}
    assert {r: _players(rows) for r, rows in by_round.items()} == {1: expected, 2: expected, 17: expected}


def test_a_kill_actor_who_is_never_alive_at_a_live_sample_stays(monkeypatch):
    # The killer is dead at every live sample but has a kill in the round: event
    # actors are members whatever the samples say.
    def killer_never_alive(round_num):
        states = [s for s in _round_states(round_num) if s["steam_id_64"] != TEAM_T[0]]
        return [*states, _state(500, TEAM_T[0], T_SIDE, round_num=round_num, alive=False)]

    rows = _build_rosters([1], monkeypatch, states=killer_never_alive)[1]
    assert TEAM_T[0] in _players(rows)


def _dead_in_round_one(player: int, **dead_kwargs):
    """Round states where ``player`` is dead at every sample of round 1 and alive in
    every later round (``dead_kwargs`` flags the round-1 sample, e.g. post_round)."""

    def states(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != player]
        side = T_SIDE if player in TEAM_T else CT_SIDE
        if round_num == 1:
            return [*rows, _state(500, player, side, round_num=1, alive=False, **dead_kwargs)]
        return [*rows, _state(500, player, side, round_num=round_num)]

    return states


def test_a_player_dead_at_every_sample_of_the_round_but_alive_elsewhere_on_the_map_is_a_member(monkeypatch):
    # No kill, damage or flash in round 1, dead at the only sample.
    dead = TEAM_CT[3]
    by_round = _build_rosters([1, 2], monkeypatch, states=_dead_in_round_one(dead))
    member = next(r for r in by_round[1] if r["player_steam_id"] == dead)
    assert member["player_side"] == "CT"
    assert (member["kills"], member["deaths"], member["damage_dealt"]) == (0, 0, 0)
    assert _players(by_round[1], "CT") == set(TEAM_CT)  # the idle bot is dropped
    assert _players(by_round[1], "T") == set(TEAM_T)


def test_a_player_never_alive_at_a_live_sample_of_the_map_is_not_kept_by_the_map_rule(monkeypatch):
    dead = TEAM_CT[3]

    def never_alive(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != dead]
        return [*rows, _state(500, dead, CT_SIDE, round_num=round_num, alive=False)]

    by_round = _build_rosters([1, 2], monkeypatch, states=never_alive)
    assert all(dead not in _players(rows) for rows in by_round.values())


def test_alive_elsewhere_does_not_keep_a_player_who_has_no_live_sample_in_the_round(monkeypatch):
    # Round 1 holds only a post-round row of the player; alive in round 2.
    dead = TEAM_CT[3]
    by_round = _build_rosters([1, 2], monkeypatch, states=_dead_in_round_one(dead, post_round=True))
    assert dead not in _players(by_round[1])
    assert dead in _players(by_round[2])


def test_a_coach_and_an_observer_stay_out_of_every_round_of_a_map(monkeypatch):
    by_round = _build_rosters([1, 2, 3], monkeypatch)
    for rows in by_round.values():
        assert COACH not in _players(rows)
        assert OBSERVER not in _players(rows)


def test_an_idle_bot_alive_only_in_a_later_round_is_still_dropped_by_the_ghost_row_filter(monkeypatch):
    def bot_dead_in_round_one(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != BOT]
        return [*rows, _state(500, BOT, CT_SIDE, round_num=round_num, alive=round_num != 1, named=False)]

    by_round = _build_rosters([1, 2], monkeypatch, states=bot_dead_in_round_one)
    assert BOT not in _players(by_round[1])
    assert BOT not in _players(by_round[2])


def test_a_coach_alive_at_freeze_time_samples_without_a_weapon_is_not_a_member(monkeypatch):
    # The coach is alive at a live sample of every round (so the
    # rule kept him) but no sample shows a weapon in hand.
    by_round = _build_rosters([1, 2], monkeypatch)
    for rows in by_round.values():
        assert FREEZE_COACH not in _players(rows)
    assert _players(by_round[1], "CT") == set(TEAM_CT)
    assert _players(by_round[1], "T") == set(TEAM_T)


def test_a_player_without_a_weapon_in_one_round_is_kept_by_an_armed_sample_in_another(monkeypatch):
    # Armed at a live sample of ANY round of the map is enough; a blank weapon
    # (a whitespace-only value counts as blank) in this round does not drop him.
    def unarmed_in_round_one(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != PASSIVE]
        weapon = " " if round_num == 1 else "AK-47"
        return [*rows, _state(500, PASSIVE, T_SIDE, round_num=round_num, weapon=weapon)]

    by_round = _build_rosters([1, 2], monkeypatch, states=unarmed_in_round_one)
    assert PASSIVE in _players(by_round[1])
    assert PASSIVE in _players(by_round[2])


def test_a_player_dead_in_the_round_and_armed_only_in_a_later_round_is_a_member(monkeypatch):
    dead = TEAM_CT[3]

    def dead_then_armed(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != dead]
        if round_num == 1:
            return [*rows, _state(500, dead, CT_SIDE, round_num=1, alive=False, weapon="")]
        return [*rows, _state(500, dead, CT_SIDE, round_num=round_num, weapon="M4A1")]

    by_round = _build_rosters([1, 2], monkeypatch, states=dead_then_armed)
    assert dead in _players(by_round[1])


def _unresolved_passive_player(**state_kwargs):
    """Round states where the passive player has a clan but no HLTV id (silver
    could not resolve him)."""

    def states(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != PASSIVE]
        return [*rows, _state(500, PASSIVE, T_SIDE, round_num=round_num, hltv=False, **state_kwargs)]

    return states


def _kill_by_passive_in_round_two() -> list[dict]:
    return [{**_kill(2, PASSIVE, TEAM_CT[1]), "killer_team_id": T_SIDE, "killer_team": "T"}]


def test_an_unresolved_passive_player_with_a_player_states_clan_who_acts_elsewhere_on_the_map_is_a_member(monkeypatch):
    # Case (a): no HLTV id and no event row in round 1, so player_profile has
    # no clan there; the clan comes from player_states because he acts in round 2.
    by_round = _build_rosters(
        [1, 2],
        monkeypatch,
        states=_unresolved_passive_player(),
        bot_dies=True,
        extra_kills=_kill_by_passive_in_round_two(),
    )
    rows = by_round[1]
    passive = next(r for r in rows if r["player_steam_id"] == PASSIVE)
    assert passive["player_side"] == "T"
    assert passive["player_clan_name"] == "Alpha"
    assert (passive["kills"], passive["deaths"], passive["damage_dealt"]) == (0, 0, 0)
    assert _players(rows, "T") == set(TEAM_T)


def test_an_unresolved_player_with_a_clan_who_never_acts_on_the_map_is_a_ghost_row(monkeypatch):
    # An armed, alive player with a clan and no HLTV id who has no event in any
    # round (a stand-in that stands at one spot, an idle bot with a clan) is a
    # ghost row: the player_states clan counts only for players who act.
    rows = _build_rosters([1, 2], monkeypatch, states=_unresolved_passive_player())
    assert PASSIVE not in _players(rows[1])
    assert PASSIVE not in _players(rows[2])


def test_an_unresolved_player_with_a_clan_who_only_takes_damage_on_the_map_is_a_ghost_row(monkeypatch):
    # Being hit is not acting: the ghost-row filter counts kills, deaths, assists and
    # dealt damage, so a stationary stand-in that is only ever shot at stays a ghost
    # (real maps 2390202/2 and 2398020/3).
    hit = {
        **_key(2),
        "attacker_steam_id": TEAM_CT[0],
        "victim_steam_id": PASSIVE,
        "health_damage": 20,
        "is_team_damage": False,
    }
    by_round = _build_rosters(
        [1, 2], monkeypatch, states=_unresolved_passive_player(), extra_damage=[hit]
    )
    assert PASSIVE not in _players(by_round[1])


def test_an_unresolved_passive_player_without_any_clan_is_still_a_ghost_row(monkeypatch):
    def no_clan(round_num):
        rows = [s for s in _round_states(round_num) if s["steam_id_64"] != PASSIVE]
        return [*rows, _state(500, PASSIVE, T_SIDE, round_num=round_num, named=False)]

    by_round = _build_rosters([1, 2], monkeypatch, states=no_clan, extra_kills=_kill_by_passive_in_round_two())
    assert PASSIVE not in _players(by_round[1])


# --------------------------------------------------------------------------
# Silver non-players (spec C)
# --------------------------------------------------------------------------


def _event_state(steam: int, is_non_player, *, round_num: int = 1) -> dict:
    """A silver player_event_states row of ``steam`` carrying the map's non-player flag."""
    return {
        **_key(round_num),
        "steam_id_64": steam,
        "is_non_player": is_non_player,
    }


def _everyone_unflagged(rounds: list[int]) -> list[dict]:
    return [_event_state(s, False, round_num=r) for r in rounds for s in [*TEAM_T, *TEAM_CT]]


def test_a_passive_player_flagged_non_player_is_not_a_member(monkeypatch):
    # Armed and alive at live samples, no event: the passive branch would keep him,
    # silver says he is a non-player of the map.
    flags = [e for e in _everyone_unflagged([1, 2]) if e["steam_id_64"] != PASSIVE]
    flags.append(_event_state(PASSIVE, True, round_num=2))
    by_round = _build_rosters([1, 2], monkeypatch, event_states=flags)
    for rows in by_round.values():
        assert PASSIVE not in _players(rows)
        assert _players(rows, "T") == set(TEAM_T) - {PASSIVE}
        assert _players(rows, "CT") == set(TEAM_CT)


@pytest.mark.parametrize("flag", [None, False], ids=["null_is_unknown", "false_is_player"])
def test_a_passive_player_whose_flag_is_null_or_false_is_a_member(monkeypatch, flag):
    flags = [e for e in _everyone_unflagged([1]) if e["steam_id_64"] != PASSIVE]
    flags.append(_event_state(PASSIVE, flag))
    rows = _build_rosters([1], monkeypatch, event_states=flags)[1]
    assert PASSIVE in _players(rows)
    assert _players(rows, "T") == set(TEAM_T)


def test_a_flagged_event_actor_stays_in_the_round_where_he_acts(monkeypatch):
    # The flagged id is killed in round 1 (an event actor there) and passive in round 2.
    # Round 1 keeps him so team and player death totals agree; round 2 drops him.
    killed = _kill(1, TEAM_CT[1], PASSIVE)
    flags = [*_everyone_unflagged([1, 2]), _event_state(PASSIVE, True)]
    by_round = _build_rosters([1, 2], monkeypatch, event_states=flags, extra_kills=[killed])
    member = next(r for r in by_round[1] if r["player_steam_id"] == PASSIVE)
    assert member["deaths"] == 1
    assert PASSIVE not in _players(by_round[2])


# Smoke round 1 of the epic, user decision 2026-12-03: silver writes
# damage_events rows with a coach as attacker and victim at once (is_self_damage,
# health_damage 0, weapon World or C4), so the coach is an event actor of the round.
# Smoke round 2, user decision 2026-12-03: 9 coach rows of a week were
# still kept by self-damage of 100 (weapon C4, World or the coach's own pistol).
# A flagged id stays in a round only with a kill, a death, an assist, or non-zero damage
# dealt to or taken from ANOTHER player there (attacker and victim known and different);
# any other event (self-damage of any amount, damage without an attacker, zero damage,
# a flash) does not keep him. int_kills_clean drops suicides and World kills, so a death
# by self-damage is no death that keeps him. fact_match_player aggregates
# fact_player_round, so an id with no row left on the map has no fact_match_player row.


def _damage(round_num: int, attacker, victim, health_damage: int) -> dict:
    return {
        **_key(round_num),
        "attacker_steam_id": attacker,
        "victim_steam_id": victim,
        "health_damage": health_damage,
        "is_team_damage": False,
    }


def _flash(round_num: int, flasher, flashed) -> dict:
    return {**_key(round_num), "tick": 400, "flasher_steam_id": flasher, "flashed_steam_id": flashed}


def _flagged_coach(rounds: list[int]) -> list[dict]:
    return [*_everyone_unflagged(rounds), _event_state(COACH, True)]


@pytest.mark.parametrize(
    "extra",
    [
        {"extra_damage": [_damage(1, COACH, COACH, 0)]},
        {"extra_damage": [_damage(1, None, COACH, 0)]},
        {"extra_damage": [_damage(1, COACH, TEAM_CT[1], 0)]},
        {"extra_damage": [_damage(1, COACH, COACH, 100)]},
        {"extra_damage": [_damage(1, None, COACH, 100)]},
        {"extra_flashes": [_flash(1, COACH, TEAM_CT[1])]},
        {"extra_flashes": [_flash(1, TEAM_CT[1], COACH)]},
    ],
    ids=[
        "zero_self_damage",
        "zero_world_damage_taken",
        "zero_damage_dealt",
        "self_damage",
        "world_damage_taken",
        "flasher",
        "flashed",
    ],
)
def test_a_flagged_id_without_a_kill_death_assist_or_damage_with_another_player_has_no_row_on_the_map(
    monkeypatch, extra
):
    rounds = [1, 2]
    by_round = _build_rosters(rounds, monkeypatch, event_states=_flagged_coach(rounds), **extra)
    for round_num in rounds:
        rows = by_round[round_num]
        assert COACH not in _players(rows)
        assert _players(rows, "T") == set(TEAM_T)
        assert _players(rows, "CT") == set(TEAM_CT)


def _coach_kill(round_num: int, killer, victim, assister=None) -> dict:
    row = _kill(round_num, killer, victim)
    for role, steam in (("killer", killer), ("victim", victim)):
        if steam == COACH:
            row[f"{role}_team_id"], row[f"{role}_team"] = T_SIDE, "T"
    if assister is not None:
        row["assister_steam_id"] = assister
    return row


@pytest.mark.parametrize(
    ("extra", "measure", "value"),
    [
        ({"extra_kills": [_coach_kill(1, COACH, TEAM_CT[1])]}, "kills", 1),
        ({"extra_kills": [_coach_kill(1, TEAM_CT[1], COACH)]}, "deaths", 1),
        ({"extra_kills": [_coach_kill(1, TEAM_T[1], TEAM_CT[1], assister=COACH)]}, "assists", 1),
        ({"extra_damage": [_damage(1, COACH, TEAM_CT[1], 12)]}, "damage_dealt", 12),
        ({"extra_damage": [_damage(1, TEAM_CT[1], COACH, 12)]}, "damage_taken", 12),
    ],
    ids=["kill", "death", "assist", "damage_dealt", "damage_taken"],
)
def test_a_flagged_id_with_a_kill_death_assist_or_damage_keeps_that_round_only(
    monkeypatch, extra, measure, value
):
    # Self-damage of 100 in round 2 (the smoke case) does not keep him there.
    extra = {**extra, "extra_damage": [*extra.get("extra_damage", []), _damage(2, COACH, COACH, 100)]}
    by_round = _build_rosters([1, 2], monkeypatch, event_states=_flagged_coach([1, 2]), **extra)
    member = next(r for r in by_round[1] if r["player_steam_id"] == COACH)
    assert member[measure] == value
    assert COACH not in _players(by_round[2])


@pytest.mark.parametrize("health_damage", [0, 100], ids=["zero", "hundred"])
def test_an_unflagged_id_whose_only_event_is_self_damage_keeps_his_row(monkeypatch, health_damage):
    # The rule reads the flag only: without it the event-actor branch is unchanged.
    by_round = _build_rosters(
        [1, 2],
        monkeypatch,
        event_states=_everyone_unflagged([1, 2]),
        extra_damage=[_damage(1, COACH, COACH, health_damage)],
    )
    assert COACH in _players(by_round[1])
    assert COACH not in _players(by_round[2])


def test_a_map_without_player_event_states_rows_keeps_its_roster(monkeypatch):
    # No flag exists on the map: the roster is the one the armed-alive rule gives.
    rows = _build_rosters([1], monkeypatch, event_states=[])[1]
    assert _players(rows, "T") == set(TEAM_T)
    assert _players(rows, "CT") == set(TEAM_CT)


def test_identity_flags_per_round_and_per_map():
    # Round 1 and round 2 of one map. Expected flags are written from the rule:
    # a live sample is side 2 or 3, not post-round, not aborted;
    # alive = alive at a live sample of the round; on_map = alive in any round.
    con = duckdb.connect(":memory:")
    try:
        states = [
            _state(500, 1, T_SIDE),
            _state(500, 2, T_SIDE, alive=False),
            _state(500, 2, T_SIDE, alive=True, post_round=True),
            _state(500, 3, T_SIDE, alive=True, aborted=True),
            _state(500, 4, 1),
            _state(400, 5, T_SIDE, alive=False),
            _state(500, 5, T_SIDE, alive=True),
            # 6: dead at the only live sample of round 1, alive in round 2.
            _state(500, 6, T_SIDE, alive=False),
            _state(500, 6, T_SIDE, round_num=2),
            # 7: only a post-round row in round 1, alive in round 2.
            _state(900, 7, T_SIDE, alive=False, post_round=True),
            _state(500, 7, T_SIDE, round_num=2),
            # 8: alive at live samples of both rounds, never with a weapon (a coach).
            _state(500, 8, T_SIDE, weapon=""),
            _state(500, 8, T_SIDE, round_num=2, weapon=""),
            # 9: unarmed in round 1, armed in round 2.
            _state(500, 9, T_SIDE, weapon=""),
            _state(500, 9, T_SIDE, round_num=2),
            # 10: a weapon only while dead and in an aborted instance; unarmed when alive.
            _state(500, 10, T_SIDE, alive=False),
            _state(400, 10, T_SIDE, aborted=True),
            _state(500, 10, T_SIDE, round_num=2, weapon=""),
        ]
        _create(con, "silver_player_states", _silver_columns("int_player_round_identity", "ps"), states)
        _create(
            con,
            "int_run_scope",
            {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "match_date": "DATE"},
            [_key(1), _key(2)],
        )
        cur = con.execute(_render("int_player_round_identity"))
        cols = [d[0] for d in cur.description]
        got = {
            (r[cols.index("round_num")], r[cols.index("player_steam_id")]): (
                r[cols.index("is_alive_in_live_sample")],
                r[cols.index("has_live_sample")],
                r[cols.index("is_alive_in_live_sample_on_map")],
                r[cols.index("is_armed_alive_in_live_sample")],
                r[cols.index("is_armed_alive_in_live_sample_on_map")],
            )
            for r in cur.fetchall()
        }
    finally:
        con.close()
    # (alive, has live sample, alive on map, armed alive, armed alive on map)
    assert got == {
        (1, 1): (True, True, True, True, True),
        (1, 2): (False, True, False, False, False),  # alive only after the round ended
        (1, 3): (False, False, False, False, False),  # alive only in an aborted instance
        (1, 4): (False, False, False, False, False),  # alive samples on the spectator side
        (1, 5): (True, True, True, True, True),
        (1, 6): (False, True, True, False, True),
        (2, 6): (True, True, True, True, True),
        (1, 7): (False, False, True, False, True),
        (2, 7): (True, True, True, True, True),
        (1, 8): (True, True, True, False, False),  # alive without a weapon in both rounds
        (2, 8): (True, True, True, False, False),
        (1, 9): (True, True, True, False, True),  # armed only in round 2
        (2, 9): (True, True, True, True, True),
        (1, 10): (False, True, True, False, False),  # armed only while dead / aborted
        (2, 10): (True, True, True, False, False),
    }


def test_the_identity_int_declares_the_membership_columns():
    declared = dict(DECLARED["int_player_round_identity"])
    for column in (
        "is_alive_in_live_sample",
        "has_live_sample",
        "is_alive_in_live_sample_on_map",
        "is_armed_alive_in_live_sample",
        "is_armed_alive_in_live_sample_on_map",
    ):
        assert declared[column] == "BOOLEAN"
