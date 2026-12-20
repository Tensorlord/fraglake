# Spec card: dim_team_rank_asof

- Target: catalog dim `dim_team_rank_asof` (`gold/catalog/dim_team_rank_asof.yaml`), built by the dbt
  model `gold_v2.platform_pg_team_rank_asof` (`platform_pg_team_rank_asof.py`, tag `gold_v2`). Static
  dbt table from the platform_pg ATTACH; no refs, no `match_date` window, **not** a Delta table under
  `warehouse/gold_v2/`.
- Plan refs: DD4 (graduated as-of band, baked at build), DD21 (catalog dim registration), N10 (the
  `unranked` caveat), locked decision (a) (the tier band is filterable on this dim).
- Registration only: the build already existed and is unchanged; this card and the
  catalog manifest make it a first-class catalog dim. No rebuild, parity untouched.
- Derivation is verbatim from `agent_team_rank_asof.py` steps 1-4 (see the SQL header); the legacy
  Delta stays frozen.

## 1. Grain

One row per `(hltv_team_id, valid_from)`. `valid_from` is a snapshot date from
`platform_pg.hltv_metadata_bronze.fact_team_rankings`; `valid_to` is the same team's next snapshot date,
or the `9999-12-31` sentinel for its latest snapshot (interval-bridge logic, not a data date).
Uniqueness comes from the upstream `uk_fact_team_rankings_snapshot` constraint plus the
`QUALIFY ROW_NUMBER() = 1` dedup in the model.

## 2. As-of semantics

Consumers join `team_hltv_id = hltv_team_id AND valid_from <= match_date AND match_date < valid_to`
(open interval `[valid_from, valid_to)`), i.e. **the latest snapshot with `snapshot_date <=
match_date`; a same-day snapshot is valid**. 1:1 per team because the LEAD chain makes the
intervals contiguous and non-overlapping.

This diverges from the strict-`<` same-day-exclusion used by leakage-sensitive ML feature joins
(`ml/player_strength_rating/docs/hltv_metadata_trino_access.md`). It is a deliberate scope choice
for this BI/agent-facing tier and is safe because the bands are coarse
(top10/top20/top30/top50/ranked_other) and there is no leakage surface. Wording reused from the
`agent_team_rank_asof` docstring.

## 3. Columns

| Column | Catalog name | Notes |
|---|---|---|
| `hltv_team_id INTEGER` | `team` | identity, FK `dim_team`, not null |
| `valid_from DATE` | `valid_from` | not null, inclusive |
| `valid_to DATE` | `valid_to` | not null, exclusive |
| `world_rank INTEGER` | `team_world_rank` | non-additive attribute, nullable |
| `valve_ranking INTEGER` | `valve_ranking` | non-additive attribute, nullable |
| `rank_tier VARCHAR` | `team_tier` | graduated band: `top10` (<=10), `top20` (<=20), `top30` (<=30), `top50` (<=50), `ranked_other`, `unranked` (NULL rank) |

## 4. Tier band as a filter key (decision (a))

`team_tier` is the only band in the catalog and it is **filterable on this dim only**
(`filter_key_allowed: true` here and on `policies.yaml graduated_bands.team_tier`). Lint R10 enforces
the scope: the flag is legal only on the target named by the band's `source_relation`. The four
facts that carry the baked band (`fact_team_round`, `fact_player_round`, `fact_match_team`,
`fact_match_player`) keep `filter_key_allowed: false`; shared `filter_scopes` never list the band.

Filter semantics = **as of the match date**: a filter on this dim selects teams in a band during a
snapshot interval, and per-match membership resolves through the as-of join above. It never means
"current tier". Facts' `team_tier` / `team_world_rank` declare `provenance: team_rank_asof_bake`,
whose `source_relation` is this dim (lint R11 checks it resolves to a catalog target).

## 5. Coverage cliff (probed live 2026-08-24; not re-probed in WP0.3)

Source `platform_pg.hltv_metadata_bronze.fact_team_rankings`:

- 30 snapshots, 2026-01-26 -> 2026-08-24; 7,380 rows; 425 distinct teams.
- Cadence is weekly-Monday plus 2 off-cycle snapshots (Tue 2026-02-10, Thu 2026-07-30); skipped
  Mondays 2026-02-02, 2026-02-09, 2026-07-27. Gaps != 7 days: 15d, 6d, 10d (2026-07-20 ->
  2026-07-30, `known_deltas` cluster C), 4d. A match can carry a band up to 15 days old.
- Only matches on 2026-01-24/25 (and any team before its first snapshot) resolve to `unranked`.
- `unranked` conflates *no snapshot*, *no identity* (NULL `team_hltv_id`) and *genuinely unranked*
  (NULL `world_rank`), per the N10 caveat. Facts compute `COALESCE(rank_tier, 'unranked')`.

Reproduce (bounded, read-only aggregate on the platform_pg ATTACH):

```sql
SELECT count(*) AS rows_total,
       count(DISTINCT snapshot_date) AS snapshots,
       count(DISTINCT hltv_team_id)  AS teams,
       min(snapshot_date) AS first_snapshot,
       max(snapshot_date) AS last_snapshot
FROM platform_pg.hltv_metadata_bronze.fact_team_rankings;

SELECT snapshot_date,
       snapshot_date - lag(snapshot_date) OVER (ORDER BY snapshot_date) AS gap_days
FROM (SELECT DISTINCT snapshot_date FROM platform_pg.hltv_metadata_bronze.fact_team_rankings)
ORDER BY snapshot_date;
```

## 6. Out of scope

- `opponent_tier` denormalization onto facts (separate, gated follow-up).
- Any change to the `platform_pg_team_rank_asof` build or a rebuild of gold_v2.
- Materializing a Delta copy for external readers: today the dim exists as a dbt table in the build
  DuckDB only (open question for the Rill/agent readiness work).
