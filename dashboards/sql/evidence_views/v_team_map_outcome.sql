create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_team_map_outcome SECURITY DEFINER AS
-- Grain = team x map (match_id, map_partition, team_identity_key). ANCHORED on
-- main.gold.gold_match_team_summary (side-stint grain) summed to MAP grain by
-- team_identity_key -- NOT team_id/team_hltv_id, which fracture identity on a
-- known ~8.65% slice of maps (see the map-rollup comment in v_team_match_summary.sql).
-- Every map is kept (a row is never dropped) -- a per-map team_flicker_flag marks the
-- ~8.65% of maps where COUNT(DISTINCT team_identity_key) <> 2 (n>2 identity flicker,
-- plus the rare n=1 case). The opponent-relative OUTCOME columns (map_won,
-- rounds_against, round_diff, won_first_half, won_second_half,
-- opponent_*) are NULLed on those flagged rows -- per-identity VOLUME columns
-- (rounds_played, rounds_for, economy, pistols_played/won, overtime_rounds_won, overtime_played) stay
-- populated on every map regardless of the flag.
--
-- Half/OT/pistol splits are NOT read off gold_match_team_summary's own
-- side_stint_number/start_round_num/end_round_num boundaries -- a stint ends on
-- every side swap, INCLUDING the round-28 OT side-swap, so stint boundaries do not
-- line up with true halves. Instead a narrow ROUND-GRAIN BRIDGE joins
-- main.gold.gold_team_round_stats to the stint boundaries on
-- (team_side, round_num BETWEEN start_round_num AND end_round_num) to resolve the
-- team_identity_key holding a side for a given round, then splits by ROUND_NUM
-- ARITHMETIC: first half = [1,12], second half = [13,24], overtime = >24 --
-- pistols = round_num IN (1, 13). A small number of already-flagged flicker maps
-- (n_teams=3/4) have overlapping stint boundaries for the same team_side (a data
-- glitch co-occurring with the identity flicker, verified NEVER present on
-- team_flicker_flag=0 maps, see the internal-consistency bridge DQ guard) -- the
-- bridge is deduplicated via ROW_NUMBER() so a round always maps to exactly one
-- team_identity_key.
WITH
  team_map_stints AS (
    SELECT
      s.match_id
    , s.map_partition
    , s.match_key
    , s.match_date
    , s.match_datetime
    , s.map_name
    , s.event_key
    , s.event_name
    , s.team1_key
    , s.team2_key
    , s.team1_name
    , s.team2_name
    , s.team1_hltv_id
    , s.team2_hltv_id
    , s.team_identity_key
    , s.team_hltv_id
    , s.team_canonical_name
    , s.team_identity_status
    , s.team_clan_name
    , s.team_id
    , s.team_side
    , s.side_stint_number
    , s.start_round_num
    , s.end_round_num
    , s.rounds_played
    , s.rounds_won
    , s.kills
    , s.deaths
    , s.trade_kills
    , s.damage_dealt
    , s.team_damage
    , s.plants
    , s.defuse_attempts
    , s.successful_defuses
    , s.opening_kills
    , s.opening_kills_from_events
    , s.rounds_won_after_opening_kill
    , s.eco_rounds
    , s.eco_round_wins
    , s.force_rounds
    , s.force_round_wins
    , s.full_rounds
    , s.full_round_wins
    FROM main.gold.gold_match_team_summary s
  )
, map_team_counts AS (
    SELECT
      t.match_id
    , t.map_partition
    , COUNT(DISTINCT t.team_identity_key) team_counts
    FROM team_map_stints t
    GROUP BY 1, 2
  )
, map_volume AS (
    SELECT
      t.match_id
    , t.map_partition
    , t.match_key
    , MAX(t.match_date) match_date
    , MAX(t.match_datetime) match_datetime
    , MAX(t.map_name) map_name
    , MAX(t.event_key) event_key
    , MAX(t.event_name) event_name
    , MAX(t.team1_key) team1_key
    , MAX(t.team2_key) team2_key
    , MAX(t.team1_name) team1_name
    , MAX(t.team2_name) team2_name
    , MAX(t.team1_hltv_id) team1_hltv_id
    , MAX(t.team2_hltv_id) team2_hltv_id
    , t.team_identity_key
    , MAX(t.team_hltv_id) team_hltv_id
    , MAX(t.team_canonical_name) team_canonical_name
    , MAX(t.team_identity_status) team_identity_status
    , MAX(t.team_clan_name) team_clan_name
    , MAX(t.team_id) team_id
    , CAST(SUM(t.rounds_played) AS BIGINT) rounds_played
    , CAST(SUM(t.rounds_won) AS BIGINT) rounds_for
    , CAST(SUM(t.kills) AS BIGINT) kills
    , CAST(SUM(t.deaths) AS BIGINT) deaths
    , CAST(SUM(t.trade_kills) AS BIGINT) trade_kills
    , CAST(SUM(t.damage_dealt) AS BIGINT) damage_dealt
    , CAST(SUM(t.team_damage) AS BIGINT) team_damage
    , CAST(SUM(t.plants) AS BIGINT) plants
    , CAST(SUM(t.defuse_attempts) AS BIGINT) defuse_attempts
    , CAST(SUM(t.successful_defuses) AS BIGINT) successful_defuses
    , CAST(SUM(t.opening_kills) AS BIGINT) opening_kills
    , CAST(SUM(t.opening_kills_from_events) AS BIGINT) opening_kills_from_events
    , CAST(SUM(t.rounds_won_after_opening_kill) AS BIGINT) rounds_won_after_opening_kill
    , CAST(SUM(t.eco_rounds) AS BIGINT) eco_rounds
    , CAST(SUM(t.eco_round_wins) AS BIGINT) eco_round_wins
    , CAST(SUM(t.force_rounds) AS BIGINT) force_rounds
    , CAST(SUM(t.force_round_wins) AS BIGINT) force_round_wins
    , CAST(SUM(t.full_rounds) AS BIGINT) full_rounds
    , CAST(SUM(t.full_round_wins) AS BIGINT) full_round_wins
    , MAX((CASE WHEN t.end_round_num > 24 THEN 1 ELSE 0 END)) overtime_played
    FROM team_map_stints t
    GROUP BY 1, 2, 3, t.team_identity_key
  )
, round_bridge_raw AS (
    SELECT
      tr.match_id
    , tr.map_partition
    , tr.round_num
    , tr.team_side
    , tr.round_won
    , st.team_identity_key
    , ROW_NUMBER() OVER (
        PARTITION BY tr.match_id, tr.map_partition, tr.round_num, tr.team_side
        ORDER BY st.side_stint_number, st.team_identity_key
      ) bridge_rank
    FROM main.gold.gold_team_round_stats tr
    JOIN team_map_stints st
      ON st.match_id = tr.match_id
     AND st.map_partition = tr.map_partition
     AND st.team_side = tr.team_side
     AND tr.round_num BETWEEN st.start_round_num AND st.end_round_num
  )
, round_bridge AS (
    SELECT
      b.match_id
    , b.map_partition
    , b.round_num
    , b.round_won
    , b.team_identity_key
    FROM round_bridge_raw b
    WHERE b.bridge_rank = 1
  )
, half_pistol_volume AS (
    SELECT
      b.match_id
    , b.map_partition
    , b.team_identity_key
    , CAST(SUM((CASE WHEN b.round_num BETWEEN 1 AND 12 THEN b.round_won ELSE 0 END)) AS BIGINT) first_half_rounds_for
    , CAST(SUM((CASE WHEN b.round_num BETWEEN 1 AND 12 THEN 1 ELSE 0 END)) AS BIGINT) first_half_rounds_played
    , CAST(SUM((CASE WHEN b.round_num BETWEEN 13 AND 24 THEN b.round_won ELSE 0 END)) AS BIGINT) second_half_rounds_for
    , CAST(SUM((CASE WHEN b.round_num BETWEEN 13 AND 24 THEN 1 ELSE 0 END)) AS BIGINT) second_half_rounds_played
    , CAST(SUM((CASE WHEN b.round_num > 24 THEN b.round_won ELSE 0 END)) AS BIGINT) overtime_rounds_for_raw
    , CAST(SUM((CASE WHEN b.round_num IN (1, 13) THEN 1 ELSE 0 END)) AS BIGINT) pistols_played
    , CAST(SUM((CASE WHEN b.round_num IN (1, 13) THEN b.round_won ELSE 0 END)) AS BIGINT) pistols_won
    FROM round_bridge b
    GROUP BY 1, 2, 3
  )
, map_core AS (
    SELECT
      v.match_id
    , v.map_partition
    , v.match_key
    , v.match_date
    , v.match_datetime
    , v.map_name
    , v.event_key
    , v.event_name
    , v.team1_key
    , v.team2_key
    , v.team1_name
    , v.team2_name
    , v.team1_hltv_id
    , v.team2_hltv_id
    , v.team_identity_key
    , v.team_hltv_id
    , v.team_canonical_name
    , v.team_identity_status
    , v.team_clan_name
    , v.team_id
    , COALESCE(v.team_canonical_name, v.team_clan_name, concat('team_', CAST(v.team_id AS varchar))) team_name
    , mtc.team_counts
    , (CASE WHEN mtc.team_counts <> 2 THEN 1 ELSE 0 END) team_flicker_flag
    , v.rounds_played
    , v.rounds_for
    , v.kills
    , v.deaths
    , v.trade_kills
    , v.damage_dealt
    , v.team_damage
    , v.plants
    , v.defuse_attempts
    , v.successful_defuses
    , v.opening_kills
    , v.opening_kills_from_events
    , v.rounds_won_after_opening_kill
    , v.eco_rounds
    , v.eco_round_wins
    , v.force_rounds
    , v.force_round_wins
    , v.full_rounds
    , v.full_round_wins
    , v.overtime_played
    , COALESCE(hp.first_half_rounds_for, 0) first_half_rounds_for
    , COALESCE(hp.first_half_rounds_played, 0) first_half_rounds_played
    , COALESCE(hp.second_half_rounds_for, 0) second_half_rounds_for
    , COALESCE(hp.second_half_rounds_played, 0) second_half_rounds_played
    , COALESCE(hp.overtime_rounds_for_raw, 0) overtime_rounds_for_raw
    , COALESCE(hp.pistols_played, 0) pistols_played
    , COALESCE(hp.pistols_won, 0) pistols_won
    FROM map_volume v
    JOIN map_team_counts mtc
      ON mtc.match_id = v.match_id AND mtc.map_partition = v.map_partition
    LEFT JOIN half_pistol_volume hp
      ON hp.match_id = v.match_id AND hp.map_partition = v.map_partition AND hp.team_identity_key = v.team_identity_key
  )
, opponent AS (
    SELECT
      a.match_id
    , a.map_partition
    , a.team_identity_key
    , b.team_identity_key opponent_team_identity_key
    , b.team_hltv_id opponent_hltv_id
    , b.team_name opponent_name
    , b.rounds_for opponent_rounds_for
    , b.first_half_rounds_for opponent_first_half_rounds_for
    , b.second_half_rounds_for opponent_second_half_rounds_for
    FROM map_core a
    JOIN map_core b
      ON b.match_id = a.match_id
     AND b.map_partition = a.map_partition
     AND b.team_identity_key <> a.team_identity_key
    WHERE a.team_counts = 2
  )
, decided AS (
    SELECT
      c.match_id
    , c.map_partition
    , c.team_identity_key
    , o.opponent_team_identity_key
    , o.opponent_hltv_id
    , o.opponent_name
    , (CASE WHEN c.team_flicker_flag = 0 THEN o.opponent_rounds_for ELSE null END) rounds_against
    , (CASE WHEN c.team_flicker_flag = 0 THEN c.rounds_for - o.opponent_rounds_for ELSE null END) round_diff
    , (CASE
         WHEN c.team_flicker_flag <> 0 THEN null
         WHEN c.rounds_for > o.opponent_rounds_for THEN 1
         WHEN c.rounds_for < o.opponent_rounds_for THEN 0
         ELSE null
       END) map_won
    , (CASE
         WHEN c.team_flicker_flag <> 0 THEN null
         WHEN c.first_half_rounds_for > o.opponent_first_half_rounds_for THEN 1
         WHEN c.first_half_rounds_for < o.opponent_first_half_rounds_for THEN 0
         ELSE null
       END) won_first_half
    , (CASE
         WHEN c.team_flicker_flag <> 0 THEN null
         WHEN c.second_half_rounds_for > o.opponent_second_half_rounds_for THEN 1
         WHEN c.second_half_rounds_for < o.opponent_second_half_rounds_for THEN 0
         ELSE null
       END) won_second_half
    , (CASE WHEN c.team_flicker_flag = 0 THEN c.overtime_rounds_for_raw ELSE null END) overtime_rounds_won
    FROM map_core c
    LEFT JOIN opponent o
      ON o.match_id = c.match_id AND o.map_partition = c.map_partition AND o.team_identity_key = c.team_identity_key
  )
SELECT
  c.match_id
, c.map_partition
, c.match_key
, c.match_date
, c.match_datetime
, c.map_name
, c.event_key
, c.event_name
, c.team1_key
, c.team2_key
, c.team1_name
, c.team2_name
, c.team1_hltv_id
, c.team2_hltv_id
, c.team_identity_key
, c.team_hltv_id
, c.team_canonical_name
, c.team_identity_status
, c.team_clan_name
, c.team_id
, c.team_name
, c.team_counts
, c.team_flicker_flag
, c.rounds_played
, c.rounds_for
, c.kills
, c.deaths
, c.trade_kills
, c.damage_dealt
, c.team_damage
, c.plants
, c.defuse_attempts
, c.successful_defuses
, c.opening_kills
, c.opening_kills_from_events
, c.rounds_won_after_opening_kill
, c.eco_rounds
, c.eco_round_wins
, c.force_rounds
, c.force_round_wins
, c.full_rounds
, c.full_round_wins
, c.overtime_played
, c.first_half_rounds_for
, c.first_half_rounds_played
, c.second_half_rounds_for
, c.second_half_rounds_played
, c.pistols_played
, c.pistols_won
, d.opponent_team_identity_key
, d.opponent_hltv_id
, d.opponent_name
, d.rounds_against
, d.round_diff
, d.map_won
, d.won_first_half
, d.won_second_half
, d.overtime_rounds_won
, (CASE WHEN d.map_won IS NOT NULL THEN 1 ELSE 0 END) map_decided
, (CASE WHEN d.map_won IS NOT NULL THEN c.rounds_for ELSE null END) rounds_for_decided
, (CASE WHEN d.map_won IS NOT NULL THEN d.rounds_against ELSE null END) rounds_against_decided
FROM map_core c
JOIN decided d
  ON d.match_id = c.match_id AND d.map_partition = c.map_partition AND d.team_identity_key = c.team_identity_key
