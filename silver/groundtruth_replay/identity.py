"""Identity checks on the team ids stamped in silver (player_event_states.player_team_hltv_id)."""

from __future__ import annotations

from typing import Any, Dict, List

from .session import ReadOnlySession


def _map_list(rows: List[tuple]) -> List[List[int]]:
    return [[int(row[0]), int(row[1])] for row in rows]


def run_identity(session: ReadOnlySession) -> Dict[str, Any]:
    """Stamped team ids against the teams of the match and against the one-id-per-team rule.

    * outside the match: a stamped id is neither team1 nor team2 of the match in match_metadata.
    * on both sides: in one round the same id is stamped on players of both sides.
    * several ids on a side: in one round the players of one side carry more than one id.
    Rows without a stamped id are counted but not judged here.
    """

    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_stamped AS
        SELECT DISTINCT match_id, map_partition, round_num, team_id, player_team_hltv_id
        FROM player_event_states
        ANTI JOIN gt_rej USING (match_id, map_partition)
        WHERE round_num >= 1 AND player_team_hltv_id IS NOT NULL
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_match_teams AS
        SELECT DISTINCT match_id, team1_hltv_id AS team_id FROM match_metadata WHERE team1_hltv_id IS NOT NULL
        UNION
        SELECT DISTINCT match_id, team2_hltv_id FROM match_metadata WHERE team2_hltv_id IS NOT NULL
        """
    )
    outside = session.rows(
        """
        SELECT DISTINCT s.match_id, s.map_partition
        FROM gt_stamped s
        WHERE s.match_id IN (SELECT match_id FROM gt_match_teams)
          AND NOT EXISTS (SELECT 1 FROM gt_match_teams t
                          WHERE t.match_id = s.match_id AND t.team_id = s.player_team_hltv_id)
        ORDER BY 1, 2
        """
    )
    both_sides = session.rows(
        """
        SELECT DISTINCT match_id, map_partition
        FROM (SELECT match_id, map_partition, round_num, player_team_hltv_id
              FROM gt_stamped GROUP BY ALL HAVING count(DISTINCT team_id) > 1)
        ORDER BY 1, 2
        """
    )
    several = session.rows(
        """
        SELECT DISTINCT match_id, map_partition
        FROM (SELECT match_id, map_partition, round_num, team_id
              FROM gt_stamped GROUP BY ALL HAVING count(DISTINCT player_team_hltv_id) > 1)
        ORDER BY 1, 2
        """
    )
    without_match_teams = int(
        session.scalar(
            "SELECT count(*) FROM (SELECT DISTINCT match_id, map_partition FROM gt_stamped "
            "WHERE match_id NOT IN (SELECT match_id FROM gt_match_teams))"
        )
    )
    unstamped = int(
        session.scalar(
            """
            SELECT count(*) FROM (
                SELECT DISTINCT match_id, map_partition FROM player_event_states
                ANTI JOIN gt_rej USING (match_id, map_partition)
                WHERE round_num >= 1 AND player_team_hltv_id IS NULL)
            """
        )
    )
    return {
        "team_id_outside_match_maps": len(outside),
        "team_id_on_both_sides_maps": len(both_sides),
        "multiple_team_ids_per_side_maps": len(several),
        "maps_without_match_teams_not_judged": without_match_teams,
        "maps_with_unstamped_rows_not_judged": unstamped,
        "outside_match": _map_list(outside),
        "on_both_sides": _map_list(both_sides),
        "multiple_per_side": _map_list(several),
    }
