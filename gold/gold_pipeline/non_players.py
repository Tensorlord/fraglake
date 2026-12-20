"""Silver non-players in a round: when a flagged id is a member of a round.

Capability: decide, for an id that silver flags ``is_non_player = true`` on a
map (``int_map_non_players``: a coach, an observer, an idle stand-in), in which
rounds of that map gold still treats him as a player. ``fact_player_round``
(round roster) and ``fact_clutch`` (clutch roster: alive candidates and the
team default) use this ONE definition, so a flagged id is a clutcher only in a
round where he has a ``fact_player_round`` row.

Rule (spec C of docs/planning/data-quality-followups-spec.md, user decisions
2026-12-03): a flagged id is a member of a round only
when he has there

  * a kill, a death or an assist (``int_kills_clean``: killer, victim,
    assister; that int already drops suicides, team kills and World kills, so
    a death by self-damage or by the World is no death here), or
  * non-zero ``health_damage`` dealt to or taken from ANOTHER player: attacker
    and victim both known and different.

Any other event does not keep him: self-damage of any amount (attacker =
victim; silver writes such rows for coaches with weapon World, C4 or their own
pistol), damage without an attacker (World), zero damage, a flash, an economy
row. Unflagged ids are not affected; NULL and false flag nobody.
"""

from __future__ import annotations

# Round key of a (round, id) membership row.
_ROUND_KEY = ("match_id", "map_partition", "round_num")


def non_player_round_acts_sql(*, kills: str, damage: str, map_non_players: str) -> str:
    """SQL query: the rounds in which a flagged id acts (see the module rule).

    Returns DISTINCT ``(match_id, map_partition, round_num, player_steam_id)``.
    ``kills`` names a relation with the ``int_kills_clean`` killer, victim and
    assister steam ids; ``damage`` one with ``attacker_steam_id``,
    ``victim_steam_id`` and ``health_damage`` per damage event;
    ``map_non_players`` one with the ``int_map_non_players`` keys.
    """
    return f"""
        SELECT DISTINCT a.match_id, a.map_partition, a.round_num, a.player_steam_id
        FROM (
            SELECT match_id, map_partition, round_num, killer_steam_id AS player_steam_id
            FROM {kills}
            UNION ALL
            SELECT match_id, map_partition, round_num, victim_steam_id
            FROM {kills}
            UNION ALL
            SELECT match_id, map_partition, round_num, assister_steam_id
            FROM {kills}
            UNION ALL
            SELECT match_id, map_partition, round_num, attacker_steam_id
            FROM {damage}
            WHERE COALESCE(health_damage, 0) <> 0
                AND attacker_steam_id <> victim_steam_id
            UNION ALL
            SELECT match_id, map_partition, round_num, victim_steam_id
            FROM {damage}
            WHERE COALESCE(health_damage, 0) <> 0
                AND attacker_steam_id <> victim_steam_id
        ) AS a
        INNER JOIN {map_non_players} AS np
            ON np.match_id = a.match_id
            AND np.map_partition = a.map_partition
            AND np.player_steam_id = a.player_steam_id
    """


def is_round_member_sql(alias: str, *, acts: str, map_non_players: str) -> str:
    """SQL predicate: the (round, id) row ``alias`` is a member of the round.

    TRUE when ``alias.player_steam_id`` is not flagged on the map, or acts in
    the round (``acts`` names the result of ``non_player_round_acts_sql``).
    ``alias`` carries the round key and ``player_steam_id``.
    """
    on_map = " AND ".join(f"np.{c} = {alias}.{c}" for c in _ROUND_KEY[:2])
    in_round = " AND ".join(f"act.{c} = {alias}.{c}" for c in _ROUND_KEY)
    return f"""(
            NOT EXISTS (
                SELECT 1
                FROM {map_non_players} AS np
                WHERE {on_map}
                    AND np.player_steam_id = {alias}.player_steam_id
            )
            OR EXISTS (
                SELECT 1
                FROM {acts} AS act
                WHERE {in_round}
                    AND act.player_steam_id = {alias}.player_steam_id
            )
        )"""
