{#
  DQ GATE — Roster-attribution anomaly: too many distinct players per team-round  (WARN)
  ======================================================================================
  Severity: WARN
  Tags: gold, dq

  CONTRACT:
    A CS2 team legitimately fields exactly 5 players per round. In rare cases a
    mid-round tactical substitution yields a 6th distinct player appearing in the
    same team-round. More than 6 distinct players for one team in one round is
    not a game mechanic — it is a data quality anomaly indicating roster-attribution
    has gone wrong.

  THRESHOLD RATIONALE: > 6 (i.e. 5 normal + 1 legit sub = 6 maximum legitimate).

  MEASURED VIOLATIONS (as of 2026-06-17): ~1365 team-rounds exceeded >6 when NULL
    (unresolved) team keys were INCLUDED. This gate EXCLUDES NULL (see SCOPE), so the
    resolved-team-only count is smaller and cleaner — re-measure on next run.

  ROOT CAUSE:
    The dominant cause is the silver player_states per-map identity flicker:
    silver resolves player identity/team per-map, so a
    player's identity columns (including player_team_hltv_id) can flicker between
    NULL and a value, or between two different team IDs, across maps of a series.
    When silver emits multiple rows for the same steam_id with different
    player_team_hltv_id values within a single map, gold fans them out into
    separate logical "players" for the same team-round, inflating the COUNT.
    The DOMINANT cause is this flicker, not the parser round_num collapse. However,
    rounds hit by the round_num collapse (see the round_num continuity gate) MAY ALSO co-fire
    here; that overlap is expected and acceptable for a WARN diagnostic.
    Fix tracked; this gate surfaces the symptom in gold.

  TEAM KEY CHOSEN: player_team_hltv_id
    Rationale: this is the authoritative integer team identity column resolved from
    silver player_states (pis.player_team_hltv_id in gold_player_round_stats). It
    maps directly to the match-level team1_hltv_id / team2_hltv_id keys, making
    violations directly interpretable. player_team_id (raw parser integer) is
    unstable across matches. player_side ('CT'/'T') rotates and would conflate
    both teams onto the same side label — producing false positives.

  COUNT(DISTINCT player_steam_id) usage:
    Dedup-safe against the known 4x row duplication corruption present in gold.
    Even if a player has 4 duplicate rows in a team-round, DISTINCT collapses
    them to 1 before comparing against the threshold.

  SCOPE:
    Rows in gold_player_round_stats with a RESOLVED (non-NULL) player_team_hltv_id,
    grouped by (match_id, map_partition, round_num, player_team_hltv_id). Rows with
    NULL player_team_hltv_id (unresolved identity) are EXCLUDED: a NULL group unions
    unresolved players across BOTH teams (+ spectators/coaches), so a NULL-keyed >6
    hit would conflate two legit 5-player teams rather than signal a single-team
    anomaly. Under-resolution is covered by dq_player_null_needs_review_rate.sql and
    the per-map resolved-count gate, so excluding NULL here loses no coverage and
    yields a clean "one resolved team has >6 players" signal.

  0 rows returned = PASS.  Any rows = WARN.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH players_per_team_round AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        player_team_hltv_id,
        COUNT(DISTINCT player_steam_id) AS distinct_players
    FROM {{ ref('gold_player_round_stats') }}
    -- Exclude unresolved identity: a NULL player_team_hltv_id group unions
    -- unresolved players across BOTH teams (+ spectators/coaches), so a NULL-keyed
    -- >6 hit would conflate two legit 5-player teams, not signal a single-team
    -- anomaly. Under-resolution is covered by dq_player_null_needs_review_rate.
    WHERE player_team_hltv_id IS NOT NULL
    GROUP BY
        match_id,
        map_partition,
        round_num,
        player_team_hltv_id
)

SELECT
    match_id,
    map_partition,
    round_num,
    player_team_hltv_id,
    distinct_players
FROM players_per_team_round
WHERE distinct_players > 6
