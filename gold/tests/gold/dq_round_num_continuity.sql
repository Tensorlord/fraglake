{#
  DQ GATE — Round-num collapse detection in gold_player_round_stats  (WARN)
  =========================================================================
  Severity: WARN
  Tags: gold, dq

  CONTRACT:
    CS2 is 5v5. A single round can have AT MOST 10 distinct player steam IDs
    (5 per team). A count of >10 distinct player_steam_id values for a given
    (match_id, map_partition, round_num) is only possible when the demo parser
    failed to advance gs.TotalRoundsPlayed() for some rounds, causing multiple
    real rounds' events to collapse and accumulate under a single round_num
    (typically round_num = 1).

  MEASURED SCOPE (at time of task creation):
    ~26 maps exhibit this signature. Worst observed case: 13 distinct players
    in round_num = 1 for a single map.

  DETECTION:
    Per (match_id, map_partition, round_num), COUNT(DISTINCT player_steam_id) > 10.
    Dedup-safe: uses COUNT(DISTINCT ...), so immune to the known 4x whole-row
    duplicate corruption in gold (each extra copy of the same steam_id does not
    change the distinct count).

  BLIND SPOT:
    A collapse confined to the SAME <=10 steam IDs (e.g. every collapsed round
    uses the identical roster) yields distinct<=10 and is NOT detected here. The
    >10 signature only fires when collapsed rounds introduce NEW steam IDs (subs,
    side-swap churn, reconnects with new accounts). The complementary
    round-num-gap check (a separate signal) covers the same-roster case.

  NON-GOALS (follow-ups):
    - This test only DETECTS collapse — it does not quarantine affected maps.
    - A gold_rejected_maps model (or equivalent exclude-list) that consumes
      these rows and propagates exclusion to downstream marts is a follow-up task.
    - The round-num-gap check (missing consecutive round_nums per map) is a
      separate, complementary signal; not included here per task scope.
    - Parser fix (gs.TotalRoundsPlayed() advancement) is out of scope.

  0 rows returned = PASS.  Any rows = WARN.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH players_per_round AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        round_num,
        COUNT(DISTINCT player_steam_id) AS distinct_players
    FROM {{ ref('gold_player_round_stats') }}
    GROUP BY
        match_id,
        map_partition,
        match_date,
        round_num
)

SELECT
    match_id,
    map_partition,
    match_date,
    round_num,
    distinct_players
FROM players_per_round
WHERE distinct_players > 10
