{#
  DQ GATE 2 — hltv_id → >1 steam_id bounded (WARN)
  ==================================================
  Severity: WARN (legit smurfs exist; hard fail only if count exceeds allowlist size)
  Tags: gold, dq

  CONTRACT:
    Some HLTV player identities legitimately own multiple Steam accounts (smurfs /
    second accounts).  The known allowlist currently has ~31 such hltv_ids per
    docs/identity_dq_and_normalizer_rules.md (PLAYERS section).

    This test WARNS if the count of hltv_ids mapping to >1 steam_id exceeds the
    threshold of 35 (current live count is 31; +4-slot buffer). NOTE: pass/fail is
    the GLOBAL count vs threshold — the per-row in_known_allowlist flag is
    INFORMATIONAL only (surfaced for triage when the gate breaches), it does NOT
    affect the predicate. RECALIBRATION: the 31->35 threshold must be revisited
    each roster cycle as new legit smurfs are confirmed; a complete per-id
    allowlist (to make this a localizing per-row gate) is future work.

    Any violation row carries the hltv_id, its steam_id list, and the
    (informational) allowlist flag.

  KNOWN ALLOWLIST (from docs, not exhaustive — add new confirmed smurfs here):
    9000011, 9000012, 9000013, 9000014, 9000015 (example ids, as in
    docs/identity_dq_and_normalizer_rules.md; replace them with the confirmed
    second accounts of your own data)

  THRESHOLD: 35 distinct hltv_ids with >1 steam.  Breach = WARN.
  0 rows returned = PASS.  Any rows = WARN (not hard fail).
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH confident_rows AS (
    SELECT
        player_hltv_id,
        player_steam_id
    FROM {{ ref('gold_match_player_summary') }}
    WHERE player_identity_status IN ('confirmed', 'auto_confident')
      AND player_hltv_id  IS NOT NULL
      AND player_steam_id IS NOT NULL
),

distinct_pairs AS (
    SELECT DISTINCT
        player_hltv_id,
        player_steam_id
    FROM confident_rows
),

hltv_to_steam_counts AS (
    SELECT
        player_hltv_id,
        COUNT(DISTINCT player_steam_id) AS distinct_steam_ids,
        array_to_string(
            list_sort(list(CAST(player_steam_id AS varchar))),
            ', '
        ) AS steam_id_list
    FROM distinct_pairs
    GROUP BY player_hltv_id
    HAVING COUNT(DISTINCT player_steam_id) > 1
),

{#
  Known documented smurf / 2nd-account hltv_ids.
  Source: docs/identity_dq_and_normalizer_rules.md § PLAYERS DQ guards.
  Update this list whenever player_identity_overrides gains a confirmed new smurf.
  Threshold below (35) = 31 documented + 4-slot buffer.
#}
known_smurf_allowlist (hltv_id) AS (
    VALUES
        (9000011),  -- example id
        (9000012),  -- example id
        (9000013),  -- example id
        (9000014),  -- example id
        (9000015)   -- example id
),

violations_annotated AS (
    SELECT
        htsc.player_hltv_id,
        htsc.distinct_steam_ids,
        htsc.steam_id_list,
        CASE WHEN ksa.hltv_id IS NOT NULL THEN TRUE ELSE FALSE END AS in_known_allowlist
    FROM hltv_to_steam_counts AS htsc
    LEFT JOIN known_smurf_allowlist AS ksa ON htsc.player_hltv_id = ksa.hltv_id
),

summary AS (
    SELECT COUNT(*) AS multi_steam_hltv_count
    FROM violations_annotated
)

-- Return detail rows only when the global count breaches threshold.
-- This means: if ≤35 hltv_ids map to >1 steam (expected normal), 0 rows returned.
-- If >35, ALL violating rows are returned so the orchestrator can triage.
SELECT
    va.player_hltv_id,
    va.distinct_steam_ids,
    va.steam_id_list,
    va.in_known_allowlist,
    s.multi_steam_hltv_count AS total_multi_steam_hltv_ids,
    35 AS threshold
FROM violations_annotated AS va
CROSS JOIN summary AS s
WHERE s.multi_steam_hltv_count > 35
