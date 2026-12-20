"""Stable per-map team identity key (map-level slot resolution) as DuckDB SQL.

Capability: give every team of one map a key that stays the same for all of the
team's rounds, whatever the per-round HLTV stamps say.

Why not a per-row ``COALESCE('hltv:' || id, clan)``: DuckDB ``CONCAT`` turns a
NULL id into '' so the key became the literal ``'hltv:'`` and the clan fallback
never fired. Stale round-1 stamps and the round-1 pre-live side->clan inversion
then split one team over several keys (a phantom third key per map) and could
give both teams of a round the same key.

Design: the key is resolved per ``(match_id, map_partition, slot)``.

* ``slot`` is the swap-invariant STARTING side of a team (2 = started T,
  3 = started CT): the side id of a round, flipped once per side swap
  (``round_attributes.side_swap_count_sql``). Every map has exactly two slots.
* Per slot the evidence is: round-level HLTV stamps (``team_hltv_id`` of the
  team-round rows), roster stamps (``player_team_hltv_id`` of the player-round
  rows, slot-mapped the same way), the latest non-blank clan name, and the map's
  ``(team1_hltv_id, team2_hltv_id)`` pair with its names.

Rules per map (A, B = the two slots):

  A. Both slots have a majority stamp and the stamps differ: each slot keeps its
     own majority stamp.
  B. Otherwise, if the map pair is complete and its ids differ: pick the pairing
     {A->team1, B->team2} or {A->team2, B->team1} by the first DECISIVE level of
     (1) round-stamp votes, (2) roster votes, (3) clan-to-name containment.
     A level is decisive when the two pairings differ by at least
     ``PAIRING_VOTE_MARGIN`` of the total (a tie is no decision).
  C. Otherwise, if exactly one slot has a majority stamp, that slot keeps it.

Key text: ``'hltv:<id>'`` when the slot has an id; else the slot's clan; when
both slots are unresolved with the same clan, ``'<clan>#<slot>'``; when the clan
is blank, ``'slot:<slot>'``. The literal ``'hltv:'`` cannot occur.

Every window ORDER BY and every tie-break below is a total order, so the result
does not depend on physical row order or thread scheduling.

Callers pass the names of two relations (CTEs or tables) and splice the returned
CTE chain into their own ``WITH`` clause; the chain ends in the relation
``team_identity_keys(match_id, map_partition, slot, team_identity_key)``.
"""

from __future__ import annotations

from fractions import Fraction

from gold_pipeline.round_attributes import side_swap_count_sql

# Judgment value, not a measured constant and not tunable configuration: a
# pairing level (stamps, roster, names) decides only when its two candidate
# pairings differ by at least this fraction of their combined votes. A plain
# "more votes wins" mis-assigned map 2393598/2 (20 vs 21 votes, i.e. 2.4%
# apart); 0.2 separates it cleanly while every genuinely lopsided map stays
# decisive. Kept as an exact fraction so the SQL is integer arithmetic.
PAIRING_VOTE_MARGIN = Fraction(1, 5)

# Minimum length of a normalised clan / team name for the containment match;
# shorter strings ("fc", "5") match too much.
NAME_MATCH_MIN_LENGTH = 3

# Normalisation for the name match: lower-case, keep letters and digits only.
_NAME_NORMALISE_PATTERN = r"[^\p{L}\p{N}]"

# Built-in sides: 2 = T, 3 = CT. Their sum swaps a side id.
_T_SIDE_ID = 2
_CT_SIDE_ID = 3


def starting_side_slot_sql(side_id_col: str, round_num_col: str) -> str:
    """SQL expression: the swap-invariant starting-side slot of a team in a round.

    ``side_id_col`` is the team's side id in that round (2 = T, 3 = CT). The
    result equals the side id on even swap counts and the opposite side id on
    odd ones; ids other than 2 / 3 map to themselves.
    """
    swaps = side_swap_count_sql(round_num_col)
    flipped = (
        f"CASE {side_id_col} WHEN {_T_SIDE_ID} THEN {_CT_SIDE_ID} "
        f"WHEN {_CT_SIDE_ID} THEN {_T_SIDE_ID} ELSE {side_id_col} END"
    )
    return f"CASE WHEN {swaps} % 2 = 0 THEN {side_id_col} ELSE {flipped} END"


def _normalised_name_sql(expr: str) -> str:
    return f"regexp_replace(lower({expr}), '{_NAME_NORMALISE_PATTERN}', '', 'g')"


def _name_match_sql(clan_expr: str, name_expr: str) -> str:
    """SQL expression: 1 when the normalised clan contains / is contained by the name."""
    clan = _normalised_name_sql(clan_expr)
    name = _normalised_name_sql(name_expr)
    return (
        f"CASE WHEN length({clan}) >= {NAME_MATCH_MIN_LENGTH} "
        f"AND length({name}) >= {NAME_MATCH_MIN_LENGTH} "
        f"AND (contains({clan}, {name}) OR contains({name}, {clan})) "
        f"THEN 1 ELSE 0 END"
    )


def _decisive_sql(x_ab: str, x_ba: str) -> str:
    """SQL predicate: pairing evidence exists and the two pairings differ by the margin."""
    num, den = PAIRING_VOTE_MARGIN.numerator, PAIRING_VOTE_MARGIN.denominator
    return (
        f"({x_ab} + {x_ba} > 0 "
        f"AND ABS({x_ab} - {x_ba}) * {den} >= {num} * ({x_ab} + {x_ba}))"
    )


def team_identity_key_ctes(team_round: str, player_round: str) -> str:
    """CTE definitions (comma separated, no leading WITH) ending in ``team_identity_keys``.

    ``team_round`` needs: match_id, map_partition, round_num, team_id (side id),
    team_clan_name, team_hltv_id (the fact's final stamp), team1_hltv_id,
    team2_hltv_id, team1_name, team2_name.
    ``player_round`` needs: match_id, map_partition, round_num, player_team_id
    (side id), player_team_hltv_id.
    """
    team_slot = starting_side_slot_sql("team_id", "round_num")
    player_slot = starting_side_slot_sql("player_team_id", "round_num")
    clan_match_1 = _name_match_sql("s.clan", "mp.name1")
    clan_match_2 = _name_match_sql("s.clan", "mp.name2")
    r_decisive = _decisive_sql("r_ab", "r_ba")
    p_decisive = _decisive_sql("p_ab", "p_ba")
    return f"""
    tik_rounds AS (
        SELECT
            match_id, map_partition, round_num,
            {team_slot} AS slot,
            team_hltv_id,
            NULLIF(TRIM(team_clan_name), '') AS clan,
            team1_hltv_id, team2_hltv_id, team1_name, team2_name
        FROM {team_round}
    ),
    tik_map_pair AS (
        -- (team1, team2) ids and names are constant per map (int_round_base
        -- dedups them per map); MIN / MAX only make that explicit.
        SELECT
            match_id, map_partition,
            MIN(team1_hltv_id) AS id1, MIN(team2_hltv_id) AS id2,
            MIN(team1_name) AS name1, MIN(team2_name) AS name2
        FROM tik_rounds
        GROUP BY match_id, map_partition
    ),
    tik_round_votes AS (
        SELECT match_id, map_partition, slot, team_hltv_id AS id, COUNT(*) AS votes
        FROM tik_rounds
        WHERE team_hltv_id IS NOT NULL
        GROUP BY match_id, map_partition, slot, team_hltv_id
    ),
    tik_roster_votes AS (
        SELECT
            match_id, map_partition,
            {player_slot} AS slot,
            player_team_hltv_id AS id,
            COUNT(*) AS votes
        FROM {player_round}
        WHERE player_team_hltv_id IS NOT NULL
        GROUP BY match_id, map_partition, {player_slot}, player_team_hltv_id
    ),
    tik_majority AS (
        -- Most round-stamp votes per slot; ties -> smaller id (total order:
        -- ids are unique within a slot).
        SELECT match_id, map_partition, slot, id
        FROM (
            SELECT
                match_id, map_partition, slot, id,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id, map_partition, slot
                    ORDER BY votes DESC, id ASC
                ) AS rn
            FROM tik_round_votes
        ) AS ranked
        WHERE rn = 1
    ),
    tik_round_pair_votes AS (
        SELECT
            v.match_id, v.map_partition, v.slot,
            SUM(CASE WHEN v.id = mp.id1 THEN v.votes ELSE 0 END) AS to_id1,
            SUM(CASE WHEN v.id = mp.id2 THEN v.votes ELSE 0 END) AS to_id2
        FROM tik_round_votes AS v
        INNER JOIN tik_map_pair AS mp USING (match_id, map_partition)
        GROUP BY v.match_id, v.map_partition, v.slot
    ),
    tik_roster_pair_votes AS (
        SELECT
            v.match_id, v.map_partition, v.slot,
            SUM(CASE WHEN v.id = mp.id1 THEN v.votes ELSE 0 END) AS to_id1,
            SUM(CASE WHEN v.id = mp.id2 THEN v.votes ELSE 0 END) AS to_id2
        FROM tik_roster_votes AS v
        INNER JOIN tik_map_pair AS mp USING (match_id, map_partition)
        GROUP BY v.match_id, v.map_partition, v.slot
    ),
    tik_slot_clan AS (
        -- Latest non-blank clan of the slot; (round_num, clan) is a total order.
        SELECT
            match_id, map_partition, slot,
            arg_max(clan, (round_num, clan)) FILTER (WHERE clan IS NOT NULL) AS clan
        FROM tik_rounds
        GROUP BY match_id, map_partition, slot
    ),
    tik_slots AS (
        SELECT
            s.match_id, s.map_partition, s.slot, s.clan,
            mj.id AS majority_id,
            COALESCE(rv.to_id1, 0) AS r1, COALESCE(rv.to_id2, 0) AS r2,
            COALESCE(pv.to_id1, 0) AS p1, COALESCE(pv.to_id2, 0) AS p2,
            {clan_match_1} AS n1, {clan_match_2} AS n2
        FROM tik_slot_clan AS s
        INNER JOIN tik_map_pair AS mp USING (match_id, map_partition)
        LEFT JOIN tik_majority AS mj USING (match_id, map_partition, slot)
        LEFT JOIN tik_round_pair_votes AS rv USING (match_id, map_partition, slot)
        LEFT JOIN tik_roster_pair_votes AS pv USING (match_id, map_partition, slot)
    ),
    tik_maps AS (
        -- One row per map; a = starting-T slot (2), b = starting-CT slot (3).
        -- LEFT JOINs keep a map whose rows only cover one slot.
        SELECT
            mp.match_id, mp.map_partition, mp.id1, mp.id2,
            (mp.id1 IS NOT NULL AND mp.id2 IS NOT NULL AND mp.id1 <> mp.id2) AS pair_complete,
            a.clan AS clan_a, b.clan AS clan_b,
            a.majority_id AS major_a, b.majority_id AS major_b,
            -- ab = {{a->team1, b->team2}}, ba = {{a->team2, b->team1}}
            COALESCE(a.r1, 0) + COALESCE(b.r2, 0) AS r_ab,
            COALESCE(a.r2, 0) + COALESCE(b.r1, 0) AS r_ba,
            COALESCE(a.p1, 0) + COALESCE(b.p2, 0) AS p_ab,
            COALESCE(a.p2, 0) + COALESCE(b.p1, 0) AS p_ba,
            COALESCE(a.n1, 0) + COALESCE(b.n2, 0) AS n_ab,
            COALESCE(a.n2, 0) + COALESCE(b.n1, 0) AS n_ba
        FROM tik_map_pair AS mp
        LEFT JOIN tik_slots AS a
            ON a.match_id = mp.match_id AND a.map_partition = mp.map_partition AND a.slot = {_T_SIDE_ID}
        LEFT JOIN tik_slots AS b
            ON b.match_id = mp.match_id AND b.map_partition = mp.map_partition AND b.slot = {_CT_SIDE_ID}
    ),
    tik_pairing AS (
        -- 0 = no pairing used, 1 = ab, 2 = ba.
        SELECT
            *,
            CASE
                WHEN major_a IS NOT NULL AND major_b IS NOT NULL AND major_a <> major_b THEN 0
                WHEN NOT COALESCE(pair_complete, FALSE) THEN 0
                WHEN {r_decisive} THEN CASE WHEN r_ab > r_ba THEN 1 ELSE 2 END
                WHEN {p_decisive} THEN CASE WHEN p_ab > p_ba THEN 1 ELSE 2 END
                WHEN n_ab <> n_ba THEN CASE WHEN n_ab > n_ba THEN 1 ELSE 2 END
                ELSE 0
            END AS pairing
        FROM tik_maps
    ),
    tik_resolved AS (
        SELECT
            match_id, map_partition, clan_a, clan_b,
            CASE
                WHEN major_a IS NOT NULL AND major_b IS NOT NULL AND major_a <> major_b THEN major_a
                WHEN pairing = 1 THEN id1
                WHEN pairing = 2 THEN id2
                WHEN major_a IS NOT NULL AND major_b IS NULL THEN major_a
            END AS id_a,
            CASE
                WHEN major_a IS NOT NULL AND major_b IS NOT NULL AND major_a <> major_b THEN major_b
                WHEN pairing = 1 THEN id2
                WHEN pairing = 2 THEN id1
                WHEN major_b IS NOT NULL AND major_a IS NULL THEN major_b
            END AS id_b
        FROM tik_pairing
    ),
    tik_slot_ids AS (
        SELECT match_id, map_partition, {_T_SIDE_ID} AS slot,
               id_a AS id, clan_a AS clan, id_b AS other_id, clan_b AS other_clan
        FROM tik_resolved
        UNION ALL
        SELECT match_id, map_partition, {_CT_SIDE_ID} AS slot,
               id_b AS id, clan_b AS clan, id_a AS other_id, clan_a AS other_clan
        FROM tik_resolved
    ),
    team_identity_keys AS (
        SELECT
            match_id, map_partition, slot,
            CASE
                WHEN id IS NOT NULL THEN 'hltv:' || CAST(id AS varchar)
                WHEN clan IS NULL THEN 'slot:' || CAST(slot AS varchar)
                WHEN other_id IS NULL AND clan = other_clan THEN clan || '#' || CAST(slot AS varchar)
                ELSE clan
            END AS team_identity_key
        FROM tik_slot_ids
    )
    """
