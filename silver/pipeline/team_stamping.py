"""Team stamping for the silver team tables.

A team row (``team_states``, ``team_event_states``) carries the clan of its
starting-side slot. The two slots of a map are "starts as CT" (slot 0) and
"starts as T" (slot 1); the side of a slot in a round follows the swap
schedule (``round_numbering.side_swap_parity_sql``). The engine updates the
clan name of a side late at a side swap, so the first rows of round 13, 28,
34, ... (and, on maps without a decided round 1, pre-live rows) carry the
opponent's clan. The stamp gives every row the majority clan of its slot.

Rules (spec "Team and player stamping"):
- Votes: rows on side CT or T of a round >= 1 with a non-blank clan. The vote
  is per match and map and counts every row of the slot over the whole map.
- A slot without a unique top clan has no majority (a tie is never decided by
  an arbitrary tiebreak); a map is stamped only when both slots have a majority
  and the two majorities differ. Otherwise its rows keep their clans.
- The side of a slot in a round is decided from the players, never from the
  team rows' own labels: per round instance, the players on the
  two sides (``team_side_evidence``: side, majority clan of the player on the
  map) are compared with the two slot clans. When more players stand on the
  side of the other slot than on their own slot's side, the round is off the
  schedule (sides swapped against it, T20 territory) and its rows take the
  clan of the opposite slot. A round without player evidence (or a tie) follows
  the schedule. The decision is made once per map and round instance from the
  same evidence for every team table, so ``team_states`` and
  ``team_event_states`` agree.
- Rows with a third clan (a mid-map rename) and rows without a clan take the
  slot clan, as in the player clan relabel.
- The alias map is read once, on the stamped clan: ``team_hltv_id``,
  ``team_canonical_name`` and ``team_identity_status`` of a row whose clan has
  an alias row come from it, other rows keep the value they had.

A map is expected to sit in one chunk (match_date partition), so the vote
needs no shared state.
"""

from __future__ import annotations

from typing import Callable, List, Optional, Sequence, Tuple

from .identity_resolution import TEAM_IDENTITY_MAP_TABLE, identity_team_alias_normalize_sql
from .round_numbering import side_swap_parity_sql
from .team_side_evidence import EVIDENCE_TABLE

TEAM_STAMP_ENTITIES = frozenset({"team_states", "team_event_states"})
REQUIRED_COLUMNS = frozenset({"match_id", "map_partition", "round_num", "team", "clan_name"})

# Bronze side codes of the team column (enum_mappings.TEAM_MAP).
SIDE_T = 2
SIDE_CT = 3

IDENTITY_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("team_hltv_id", "INTEGER"),
    ("team_canonical_name", "VARCHAR"),
    ("team_identity_status", "VARCHAR"),
)
_ALIAS_MAP_COLUMNS = {
    "team_hltv_id": "CAST(teammap.hltv_team_id AS INTEGER)",
    "team_canonical_name": "teammap.canonical_team_name",
    "team_identity_status": "teammap.status",
}

STATISTIC_COLUMNS = (
    "rows_restamped",
    "rounds_off_schedule",
    "rounds_without_player_evidence",
    "slots_resolved",
)


def applies(entity_name: str, columns: Sequence[str]) -> bool:
    return entity_name in TEAM_STAMP_ENTITIES and REQUIRED_COLUMNS <= set(columns)


def _slot_sql(team: str, round_num: str) -> str:
    """Slot of a row: 0 = starts as CT, 1 = starts as T (side flipped by the swaps so far)."""
    return (
        f"((CASE WHEN {team} = {SIDE_CT} THEN 0 ELSE 1 END) + "
        f"{side_swap_parity_sql(round_num)}) % 2"
    )


def _has_label(column: str) -> str:
    return f"{column} IS NOT NULL AND trim({column}) <> ''"


def build_ctes(
    relation: str,
    columns: set,
    clan_norm_sql: Callable[[str], str],
    alias_map_available: bool,
    with_statistics: bool,
    side_evidence_available: bool = False,
) -> Tuple[List[str], str]:
    """CTEs that stamp ``relation``; returns (ctes, final relation name).

    ``columns`` is the column set of ``relation``; the identity columns are
    added to it when the alias map is available. ``with_statistics`` keeps the
    helper columns ``_team_stamp_*`` in ``_team_stamped`` (the statistics query
    reads them); the final relation never has them. ``side_evidence_available``
    says that the player evidence table (``team_side_evidence``) exists on the
    connection; without it every round follows the schedule.
    """
    slot_expr = _slot_sql("team", "round_num")
    ctes: List[str] = []

    ctes.append(
        f"""_team_slot_votes AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        {slot_expr} AS slot,
        {clan_norm_sql("clan_name")} AS clan_norm,
        clan_name AS clan_raw
    FROM {relation}
    WHERE team IN ({SIDE_T}, {SIDE_CT}) AND round_num >= 1 AND {_has_label("clan_name")}
)"""
    )
    ctes.append(
        """_team_slot_counts AS (
    SELECT
        match_id, map_partition, slot, clan_norm,
        MIN(clan_raw) AS clan_raw,
        COUNT(*) AS n
    FROM _team_slot_votes
    GROUP BY match_id, map_partition, slot, clan_norm
)"""
    )
    ctes.append(
        """_team_slot_majority AS (
    SELECT match_id, map_partition, slot, clan_norm, clan_raw
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER w AS clan_rank,
            LEAD(n) OVER w AS next_n
        FROM _team_slot_counts
        WINDOW w AS (PARTITION BY match_id, map_partition, slot ORDER BY n DESC, clan_norm)
    )
    WHERE clan_rank = 1 AND (next_n IS NULL OR next_n < n)
)"""
    )
    ctes.append(
        """_team_stamp_slots AS (
    SELECT
        s0.match_id, s0.map_partition,
        s0.clan_norm AS clan_norm_0, s0.clan_raw AS clan_raw_0,
        s1.clan_norm AS clan_norm_1, s1.clan_raw AS clan_raw_1
    FROM _team_slot_majority AS s0
    JOIN _team_slot_majority AS s1
        ON s0.match_id = s1.match_id
       AND s0.map_partition = s1.map_partition
       AND s0.slot = 0 AND s1.slot = 1
       AND s0.clan_norm <> s1.clan_norm
)"""
    )
    # Round instances are told apart when the team table carries the instance ordinal.
    by_instance = "round_instance_ordinal" in columns
    instance_group = ", e.round_instance_ordinal" if by_instance else ""
    instance_select = ", round_instance_ordinal" if by_instance else ""
    if side_evidence_available:
        evidence_slot = _slot_sql("e.team", "e.round_num")
        ctes.append(
            f"""_team_side_decision AS (
    SELECT match_id, map_partition, round_num{instance_select},
           (against > with_schedule) AS off_schedule
    FROM (
        SELECT
            e.match_id, e.map_partition, e.round_num{instance_group},
            SUM(CASE WHEN e.clan_norm =
                CASE WHEN {evidence_slot} = 0 THEN s.clan_norm_0 ELSE s.clan_norm_1 END
                THEN e.players ELSE 0 END) AS with_schedule,
            SUM(CASE WHEN e.clan_norm =
                CASE WHEN {evidence_slot} = 0 THEN s.clan_norm_1 ELSE s.clan_norm_0 END
                THEN e.players ELSE 0 END) AS against
        FROM {EVIDENCE_TABLE} AS e
        JOIN _team_stamp_slots AS s
            ON e.match_id = s.match_id AND e.map_partition = s.map_partition
        WHERE e.team IN ({SIDE_T}, {SIDE_CT}) AND e.round_num >= 1
        GROUP BY e.match_id, e.map_partition, e.round_num{instance_group}
    )
    WHERE with_schedule + against > 0
)"""
        )
    else:
        empty_instance = ", CAST(NULL AS SMALLINT) AS round_instance_ordinal" if by_instance else ""
        ctes.append(
            f"""_team_side_decision AS (
    SELECT
        CAST(NULL AS BIGINT) AS match_id, CAST(NULL AS BIGINT) AS map_partition,
        CAST(NULL AS INTEGER) AS round_num{empty_instance},
        CAST(NULL AS BOOLEAN) AS off_schedule
    WHERE FALSE
)"""
        )
    instance_join = (
        "\n       AND src.round_instance_ordinal = dec.round_instance_ordinal" if by_instance else ""
    )

    stamp_cond = (
        f"src.team IN ({SIDE_T}, {SIDE_CT}) AND src.round_num >= 1 "
        "AND st.match_id IS NOT NULL"
    )
    # The slot of a row: the schedule's slot, the other one in a round the players show
    # off the schedule.
    src_slot = (
        f"(({_slot_sql('src.team', 'src.round_num')} "
        "+ CASE WHEN COALESCE(dec.off_schedule, FALSE) THEN 1 ELSE 0 END) % 2)"
    )
    stamped_clan = (
        f"CASE WHEN {stamp_cond} THEN "
        f"CASE WHEN {src_slot} = 0 THEN st.clan_raw_0 ELSE st.clan_raw_1 END "
        "ELSE src.clan_name END"
    )
    helper_sql = ""
    if with_statistics:
        helper_sql = f""",
        ({stamp_cond}
         AND src.clan_name IS DISTINCT FROM
             CASE WHEN {src_slot} = 0 THEN st.clan_raw_0 ELSE st.clan_raw_1 END) AS _team_stamp_changed,
        (st.match_id IS NOT NULL AND COALESCE(dec.off_schedule, FALSE)) AS _team_stamp_off_schedule,
        (st.match_id IS NOT NULL AND src.team IN ({SIDE_T}, {SIDE_CT}) AND src.round_num >= 1
         AND dec.match_id IS NULL) AS _team_stamp_no_evidence,
        (st.match_id IS NOT NULL) AS _team_stamp_slots_known"""
    ctes.append(
        f"""_team_stamped AS (
    SELECT
        src.* REPLACE ({stamped_clan} AS clan_name){helper_sql}
    FROM {relation} AS src
    LEFT JOIN _team_stamp_slots AS st
        ON src.match_id = st.match_id AND src.map_partition = st.map_partition
    LEFT JOIN _team_side_decision AS dec
        ON src.match_id = dec.match_id
       AND src.map_partition = dec.map_partition
       AND src.round_num = dec.round_num{instance_join}
)"""
    )
    current = "_team_stamped"
    if with_statistics:
        # The helper columns stay in _team_stamped for the statistics query only.
        ctes.append(
            """_team_stamp_clean AS (
    SELECT * EXCLUDE (
        _team_stamp_changed, _team_stamp_off_schedule, _team_stamp_no_evidence,
        _team_stamp_slots_known
    )
    FROM _team_stamped
)"""
        )
        current = "_team_stamp_clean"

    if alias_map_available:
        present = [name for name, _ in IDENTITY_COLUMNS if name in columns]
        exclusions = f" EXCLUDE ({', '.join(present)})" if present else ""
        exprs = []
        for name, sql_type in IDENTITY_COLUMNS:
            existing = f"src.{name}" if name in columns else f"CAST(NULL AS {sql_type})"
            exprs.append(
                f"CASE WHEN teammap.raw_name_normalized IS NOT NULL "
                f"THEN {_ALIAS_MAP_COLUMNS[name]} ELSE {existing} END AS {name}"
            )
        ctes.append(
            f"""_team_stamp_identity AS (
    SELECT
        src.*{exclusions},
        {", ".join(exprs)}
    FROM {current} AS src
    LEFT JOIN {TEAM_IDENTITY_MAP_TABLE} AS teammap
        ON src.match_id = teammap.match_id
       AND src.map_partition = teammap.map_partition
       AND {identity_team_alias_normalize_sql("src.clan_name")} = teammap.raw_name_normalized
)"""
        )
        columns.update(name for name, _ in IDENTITY_COLUMNS)
        current = "_team_stamp_identity"
    return ctes, current


def statistics_sql(ctes: Sequence[str]) -> str:
    """Per match and map: stamped rows, rounds off the schedule, rounds decided without
    player evidence, slots resolved.

    ``ctes`` must come from ``build_ctes(..., with_statistics=True)``.
    """
    return (
        "WITH\n"
        + ",\n".join(ctes)
        + """
SELECT
    match_id,
    map_partition,
    COUNT(*) FILTER (WHERE _team_stamp_changed) AS rows_restamped,
    COUNT(DISTINCT round_num) FILTER (WHERE _team_stamp_off_schedule) AS rounds_off_schedule,
    COUNT(DISTINCT round_num) FILTER (WHERE _team_stamp_no_evidence)
        AS rounds_without_player_evidence,
    BOOL_OR(_team_stamp_slots_known) AS slots_resolved
FROM _team_stamped
GROUP BY match_id, map_partition
"""
    )
