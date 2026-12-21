"""int_team_round_state stamps the live instance of a replayed round.

Smoke finding B3: round 13 of 2391989/3, 2392065/1 and 2396390/2 was first
played without the half-time swap (an aborted instance), then replayed swapped.
Silver keeps both instances under round_num 13, the aborted one flagged
(``is_aborted_instance``). The model used to take the tick-earliest
freeze_time_end row and so stamped the aborted, unswapped attempt, while the
player side already ignores aborted rows.

Spec (investigation B3/F4): the identity candidates and the
boundary picks exclude aborted and post-round rows; they fall back to those rows
only when the (round, team) has no live row, as the player side does.

The REAL ``int_team_round_state.sql`` is rendered with jinja2 (the real
``gold_scope_predicate`` macro, ``source`` mapped to ``silver_<table>``, ``ref``
to the table of the same name) and run on a scratch in-memory DuckDB; nothing is
written anywhere. Expected values are written by hand from the rules above.
Ticks, clans and ids of the live/aborted pair follow 2396390/2 round 13 (real
silver: aborted freeze_time_end 105,375, live 112,075; live CT = Arcade 12363).
"""

from __future__ import annotations

import re
from pathlib import Path

import duckdb
import pytest
from jinja2 import Environment
from window_macros import install_window, macro_source

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODEL = GOLD_ROOT / "models" / "marts" / "gold_v2" / "int_team_round_state.sql"

MATCH_ID = 1
MAP_PARTITION = 1
MATCH_DATE = "2026-03-10"
WINDOW = {"window_start_date": "2026-03-01", "window_end_date": "2026-03-31"}
CT, T = 3, 2

# (hltv id, clan) of the two teams
ARCADE = (12363, "Arcade")
WAVES = (13543, "Time Waves")

TES_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "team_id": "INTEGER",
    "team": "VARCHAR",
    "clan_name": "VARCHAR",
    "team_hltv_id": "INTEGER",
    "team_canonical_name": "VARCHAR",
    "team_identity_status": "VARCHAR",
    "money": "INTEGER",
    "equipment_value": "INTEGER",
    "alive_players": "INTEGER",
    "event_id": "BIGINT",
    "tick": "BIGINT",
    "event_type": "VARCHAR",
    "event_subtype": "VARCHAR",
    "is_aborted_instance": "BOOLEAN",
    "is_post_round": "BOOLEAN",
}
TS_TYPES = {k: v for k, v in TES_TYPES.items() if k not in ("event_id", "event_type", "event_subtype")}
FREEZE_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "tick": "BIGINT",
    "old_is_freezetime": "BOOLEAN",
    "new_is_freezetime": "BOOLEAN",
    "is_aborted_instance": "BOOLEAN",
    "is_post_round": "BOOLEAN",
}
SCOPE_TYPES = {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "match_date": "DATE"}
CAPTURE_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "event_state_capture_status": "VARCHAR",
    "has_team_event_states": "BOOLEAN",
}
BASE_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "freeze_start_tick": "BIGINT",
    "freeze_end_tick": "BIGINT",
}


def _render() -> str:
    macros = macro_source("gold_scope_predicate.sql")
    body = MODEL.read_text(encoding="utf-8")
    env = Environment()
    env.globals["config"] = lambda **_kw: ""
    env.globals["source"] = lambda _schema, table: f"silver_{table}"
    env.globals["ref"] = lambda name: name
    env.globals["var"] = lambda name, default=None: WINDOW.get(name, default)
    install_window(env, WINDOW)
    return env.from_string(macros + "\n" + body).render()


def _columns_read(alias: str) -> set[str]:
    body = re.sub(r"\{#.*?#\}", "", MODEL.read_text(encoding="utf-8"), flags=re.DOTALL)
    # derived inside the model, not read from silver
    return set(re.findall(rf"\b{alias}\.(\w+)", body)) - {"is_live_row", "identity_freeze_priority"}


def _create(con, table: str, columns: dict[str, str], rows: list[dict]) -> None:
    ddl = ", ".join(f'"{name}" {typ}' for name, typ in columns.items())
    con.execute(f'CREATE TABLE "{table}" ({ddl})')
    for row in rows:
        unknown = set(row) - set(columns)
        assert not unknown, f"{table}: undeclared fixture columns {unknown}"
        names = ", ".join(f'"{k}"' for k in row)
        marks = ", ".join("?" for _ in row)
        con.execute(f'INSERT INTO "{table}" ({names}) VALUES ({marks})', list(row.values()))


def _team_row(round_num, team_id, team, who, tick, *, aborted=False, post_round=False, **extra):
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "team_id": team_id,
        "team": team,
        "clan_name": who[1],
        "team_hltv_id": who[0],
        "team_canonical_name": who[1],
        "team_identity_status": "resolved",
        "money": 1000,
        "equipment_value": 500,
        "alive_players": 5,
        "tick": tick,
        "is_aborted_instance": aborted,
        "is_post_round": post_round,
        **extra,
    }


def _event(event_id, event_type, round_num, team_id, team, who, tick, **kw):
    return _team_row(round_num, team_id, team, who, tick, event_id=event_id, event_type=event_type, **kw)


def _run(
    *,
    events: list[dict],
    states: list[dict],
    freezes: list[dict] | None = None,
    captured: bool = True,
    base: dict[int, tuple[int, int]] | None = None,
) -> dict[tuple[int, int], dict]:
    """Run the model; result keyed by (round_num, team_id)."""
    rounds = sorted({r["round_num"] for r in events + states})
    con = duckdb.connect(":memory:")
    try:
        _create(con, "silver_team_event_states", TES_TYPES, events)
        _create(con, "silver_team_states", TS_TYPES, states)
        _create(con, "silver_freeze_events", FREEZE_TYPES, freezes or [])
        _create(
            con,
            "int_run_scope",
            SCOPE_TYPES,
            [
                {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": n, "match_date": MATCH_DATE}
                for n in rounds
            ],
        )
        _create(
            con,
            "int_round_capture_status",
            CAPTURE_TYPES,
            [
                {
                    "match_id": MATCH_ID,
                    "map_partition": MAP_PARTITION,
                    "round_num": n,
                    "event_state_capture_status": "captured" if captured else "unavailable",
                    "has_team_event_states": captured,
                }
                for n in rounds
            ],
        )
        _create(
            con,
            "int_round_base",
            BASE_TYPES,
            [
                {
                    "match_id": MATCH_ID,
                    "map_partition": MAP_PARTITION,
                    "round_num": n,
                    "freeze_start_tick": (base or {}).get(n, (0, 0))[0],
                    "freeze_end_tick": (base or {}).get(n, (0, 0))[1],
                }
                for n in rounds
            ],
        )
        cur = con.execute(_render())
        cols = [d[0] for d in cur.description]
        out = [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        con.close()
    keyed = {(r["round_num"], r["team_id"]): r for r in out}
    assert len(keyed) == len(out), "int_team_round_state must stay unique on its grain"
    return keyed


def test_fixture_declares_every_column_the_model_reads() -> None:
    assert _columns_read("tes") <= set(TES_TYPES)
    assert _columns_read("ts") <= set(TS_TYPES)
    assert _columns_read("fe") <= set(FREEZE_TYPES)


def _replayed_round_13(*, aborted_first: bool = True):
    """Round 13 of 2396390/2: aborted unswapped attempt, then the swapped replay.

    Aborted: CT = Time Waves, T = Arcade (the half-time swap did not happen),
    freeze_time_start 104,000, freeze_time_end 105,375.
    Live replay: CT = Arcade, T = Time Waves, freeze_time_start 110,699,
    freeze_time_end 112,075.
    """
    events: list[dict] = []
    eid = 0
    for etype, a_tick, l_tick in (
        ("freeze_time_start", 104_000, 110_699),
        ("freeze_time_end", 105_375, 112_075),
    ):
        for team_id, team, aborted_who, live_who in ((CT, "CT", WAVES, ARCADE), (T, "T", ARCADE, WAVES)):
            eid += 1
            events.append(_event(eid, etype, 13, team_id, team, aborted_who, a_tick, aborted=True))
            eid += 1
            events.append(_event(eid, etype, 13, team_id, team, live_who, l_tick))
    return events


def test_replayed_round_takes_the_live_instances_team_ids() -> None:
    """Acceptance: the aborted unswapped attempt (earlier tick) loses to the replay."""
    got = _run(events=_replayed_round_13(), states=[], base={13: (110_699, 112_075)})

    ct, t = got[(13, CT)], got[(13, T)]
    assert (ct["team"], ct["team_hltv_id"], ct["clan_name"]) == ("CT", ARCADE[0], ARCADE[1])
    assert (t["team"], t["team_hltv_id"], t["clan_name"]) == ("T", WAVES[0], WAVES[1])
    assert ct["fs_exact_tick"] == 110_699
    assert ct["fe_exact_tick"] == 112_075
    assert ct["fe_exact_source"] == "team_event_states.freeze_time_end"
    assert t["fs_exact_tick"] == 110_699
    assert t["fe_exact_tick"] == 112_075


def test_aborted_instance_listed_after_the_live_one_still_loses() -> None:
    """On a split demo the aborted attempt can start at a higher tick (ordinals follow start ticks)."""
    events = [
        e if not e["is_aborted_instance"] else {**e, "tick": e["tick"] + 100_000} for e in _replayed_round_13()
    ]
    got = _run(events=events, states=[], base={13: (110_699, 112_075)})

    assert got[(13, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(13, CT)]["fe_exact_tick"] == 112_075
    assert got[(13, T)]["team_hltv_id"] == WAVES[0]


def test_live_sampled_row_beats_an_aborted_exact_event_row() -> None:
    """The live instance has no freeze_time_end event row (sparse): identity comes from its
    live team_states row, not from the aborted instance's freeze_time_end event row."""
    events = [
        e
        for e in _replayed_round_13()
        if e["is_aborted_instance"] or e["event_type"] == "freeze_time_start"
    ]
    states = [
        _team_row(13, CT, "CT", ARCADE, 112_100),
        _team_row(13, T, "T", WAVES, 112_100),
        _team_row(13, CT, "CT", WAVES, 106_000, aborted=True),
        _team_row(13, T, "T", ARCADE, 106_000, aborted=True),
    ]
    got = _run(events=events, states=states, base={13: (110_699, 112_075)})

    assert got[(13, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(13, T)]["team_hltv_id"] == WAVES[0]
    # exact boundary: the live (round, team) has event rows but no freeze_time_end / round_start
    # row -> 'missing' (consumers fall to the sampled pick), never the aborted row's tick
    assert got[(13, CT)]["fe_exact_source"] == "team_event_states.missing"
    assert got[(13, CT)]["fe_exact_tick"] is None
    # A freeze start counts only at or before the freeze end; this round has no freeze end
    assert got[(13, CT)]["fs_exact_source"] == "team_event_states.missing"
    assert got[(13, CT)]["fs_exact_tick"] is None


def test_sampled_picks_read_live_team_states_only() -> None:
    """Sampled round start and the sampled freeze boundary ignore aborted team_states rows,
    even one that lies after the marker (split-demo tick order)."""
    states = [
        _team_row(13, CT, "CT", WAVES, 104_500, aborted=True),
        _team_row(13, CT, "CT", WAVES, 112_500, aborted=True),
        _team_row(13, CT, "CT", ARCADE, 111_000),
        _team_row(13, CT, "CT", ARCADE, 113_000),
        _team_row(13, T, "T", ARCADE, 104_500, aborted=True),
        _team_row(13, T, "T", WAVES, 111_000),
        _team_row(13, T, "T", WAVES, 113_000),
    ]
    got = _run(events=_replayed_round_13(), states=states, base={13: (110_699, 112_075)})

    ct = got[(13, CT)]
    assert ct["fs_sampled_round_start_tick"] == 111_000
    assert ct["fe_sampled_round_start_tick"] == 111_000
    assert ct["fe_sampled_freeze_tick"] == 113_000  # not the aborted 112,500
    assert ct["fe_sampled_freeze_tick_delta"] == 113_000 - 112_075
    assert ct["fs_sampled_freeze_tick"] == 111_000  # first live tick at or after 110,699
    assert got[(13, T)]["fs_sampled_round_start_tick"] == 111_000


def test_post_round_rows_are_not_picked_while_a_live_row_exists() -> None:
    states = [
        _team_row(5, CT, "CT", WAVES, 500, post_round=True),
        _team_row(5, CT, "CT", ARCADE, 900),
        _team_row(5, T, "T", ARCADE, 500, post_round=True),
        _team_row(5, T, "T", WAVES, 900),
    ]
    got = _run(events=[], states=states, captured=False)

    assert got[(5, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(5, CT)]["fe_sampled_round_start_tick"] == 900
    assert got[(5, T)]["team_hltv_id"] == WAVES[0]


def test_unavailable_capture_round_anchors_on_the_live_freeze_end_marker() -> None:
    """No event-state capture: identity is the first live tick at or after the LIVE freeze_end
    marker (112,075). The aborted marker (105,375) must not make the stale pre-swap tick
    111,000 of the live instance a priority-0 candidate."""
    freezes = [
        {
            "match_id": MATCH_ID,
            "map_partition": MAP_PARTITION,
            "round_num": 13,
            "match_date": MATCH_DATE,
            "tick": tick,
            "old_is_freezetime": True,
            "new_is_freezetime": False,
            "is_aborted_instance": aborted,
            "is_post_round": False,
        }
        for tick, aborted in ((105_375, True), (112_075, False))
    ]
    states = [
        _team_row(13, CT, "CT", WAVES, 106_000, aborted=True),
        _team_row(13, CT, "CT", WAVES, 111_000),  # stale pre-swap stamp of the live instance
        _team_row(13, CT, "CT", ARCADE, 113_000),
        _team_row(13, T, "T", ARCADE, 106_000, aborted=True),
        _team_row(13, T, "T", ARCADE, 111_000),
        _team_row(13, T, "T", WAVES, 113_000),
    ]
    got = _run(events=[], states=states, freezes=freezes, captured=False)

    assert got[(13, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(13, T)]["team_hltv_id"] == WAVES[0]


def test_round_with_only_aborted_rows_keeps_them_as_the_fallback() -> None:
    """A (round, team) without any live row still gets a row: the player side's fallback rule."""
    events = [
        _event(1, "freeze_time_end", 14, CT, "CT", WAVES, 200, aborted=True),
        _event(2, "freeze_time_end", 14, T, "T", ARCADE, 200, aborted=True),
    ]
    got = _run(events=events, states=[], base={14: (150, 200)})

    assert got[(14, CT)]["team_hltv_id"] == WAVES[0]
    assert got[(14, CT)]["fe_exact_tick"] == 200
    assert got[(14, T)]["team_hltv_id"] == ARCADE[0]


@pytest.mark.parametrize("flag", ["is_aborted_instance", "is_post_round"])
def test_null_flags_count_as_live(flag: str) -> None:
    """Silver rows from before the instance columns carry NULL flags; NULL is live."""
    events = [
        {**_event(1, "freeze_time_end", 2, CT, "CT", ARCADE, 100), flag: None},
        {**_event(2, "freeze_time_end", 2, T, "T", WAVES, 100), flag: None},
    ]
    got = _run(events=events, states=[], base={2: (50, 100)})

    assert got[(2, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(2, CT)]["fe_exact_tick"] == 100
