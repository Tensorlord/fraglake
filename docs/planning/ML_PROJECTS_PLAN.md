# CS Esports ML Projects Plan (Silver + Postgres Metadata)

## 1) Scope and confirmed assumptions

### Data scope
- Focus is **pro-level match analytics only**.
- Primary event source is Databricks silver layer in `Demoinfocs/databricks_cs_transformations/silver_schema.sql`.
- Secondary enrichment source is Postgres HLTV metadata in `Demoinfocs/databricks_cs_transformations/postgres_schema.sql`.

### Confirmed assumptions from domain owner
- `round_time_from_freeze_end` is in seconds and is consistent across tables.
- `game_time` is in seconds from server init to server shutdown; it should be de-prioritized for modeling.
- Team side IDs are stable and should be used:
  - `2 = T`
  - `3 = CT`
- `player_states.inventory` is JSON string (example with `weapons`, ammo, and item names).
- Initial modeling focus is high-grain outcomes:
  - map-level
  - half-level
  - score prediction
  - player performance at map/half/match level
- Round-level micro models will be handled later.

## 2) Constraints and modeling guardrails

- Avoid leakage:
  - Use only features available up to prediction cutoff (pre-match, halftime, early rounds).
  - Do not use future-round aggregates for earlier checkpoints.
- Time-aware validation:
  - Split train/validation/test chronologically by `match_datetime`.
  - Keep latest period as holdout.
- Identity consistency:
  - Prefer HLTV IDs (`*_hltv_id`) when joining between silver and Postgres.
- Match/map granularity:
  - A single `match_id` may contain multiple map partitions; modeling rows must include `map_partition`.
- Missing data:
  - Postgres snapshots can be sparse/irregular (for player metrics/rankings); enforce as-of joins.
- Interpretability:
  - Start with tree-based tabular models to keep feature importance and calibration manageable.

## 3) Should features be SQL views?

Yes. Use a layered feature strategy with SQL views first, then materialize training snapshots.

### Recommended pattern
1. `v_*_base` views:
   - Clean, standardized keys and timestamps from silver tables.
2. `v_*_features` views:
   - Aggregations at target grain (map, half, player-half).
3. `v_*_labels` views:
   - Explicit label construction from `round_events` and score outcomes.
4. Materialized training tables:
   - Freeze reproducible datasets per training run (Delta table or versioned table).

### Why views first
- Faster iteration on feature logic.
- Shared definitions for BI + ML.
- Easier governance and review for leakage.

## 4) Project 1: Map and Half Win Probability

### Objective
Predict:
- `P(map_win)` for each team-map row
- `P(half_win)` for each team-half row

### Labels
- From `main.silver.round_events`:
  - map winner (derived from final map score)
  - half winner (round subsets by half)

### Feature candidates
- Team strength and context:
  - historical map win rate, side-specific win rate (T/CT via `team_id`)
  - opponent-adjusted recent form
- Economy/tempo:
  - team economy aggregates from `team_states` and `economy_events`
  - opening duel conversion from `kill_events`
- Utility usage:
  - flash effectiveness from `flash_events`
  - grenade usage patterns from `grenade_events`
- Metadata enrichments from Postgres:
  - `fact_team_rankings` (rank, points, roster snapshot)
  - `dim_events` / `dim_matches` (event tier/context)

### Baseline model
- LightGBM/XGBoost binary classifier with probability calibration (Platt or isotonic).

### Metrics
- LogLoss
- Brier score
- Calibration curve / ECE
- AUC (secondary)

## 5) Project 2: Map Scoreline / Margin Forecast

### Objective
Predict final map score characteristics:
- winner
- score margin bucket (close, medium, stomp)
- optional exact score regression target

### Labels
- Final map scores and margin from aggregated `round_events`.

### Feature candidates
- Early-map momentum:
  - first N rounds win/loss pattern
  - opening kill and trade rates
- Damage and efficiency:
  - ADR-like features from `damage_events`
  - equipment efficiency from `economy_events` and `team_states`
- Tactical profile:
  - utility usage tempo and post-plant success proxies
- Postgres enrichments:
  - ranking differential (`fact_team_rankings`)
  - veto/map context (`fact_match_veto_process`)

### Baseline model
- Two-stage:
  - classifier for winner
  - regressor/classifier for margin

### Metrics
- Winner accuracy / F1
- Margin MAE
- Bucket accuracy/confusion matrix

## 6) Project 3: Player Performance Prediction (Half/Map/Match)

### Objective
Predict player performance band (`star`, `average`, `underperform`) for map/half/match.

### Labels
- Composite performance index from silver:
  - kills/deaths from `kill_events`
  - damage contribution from `damage_events`
  - utility/flash impact from `flash_events` and `grenade_events`
- Optional external alignment:
  - `player_match_performances.rating` from Postgres as benchmark/auxiliary target.

### Feature candidates
- Combat profile:
  - opening duel participation/success
  - headshot and multi-kill tendencies
- Positioning/role proxies:
  - heatmap aggregates from `player_states.position`
  - weapon class usage from `weapon_fire_events` + `kill_events`
- Economy context:
  - buy quality and inventory value from `economy_events`
  - parse `player_states.inventory` JSON for weapon/loadout features
- Player priors from Postgres:
  - `fact_player_metrics_snapshot` (firepower, entrying, clutching, sniping, etc.)

### Baseline model
- CatBoost or LightGBM multiclass.

### Metrics
- Macro F1
- Per-class precision/recall
- Stability by map and event period

## 7) Postgres data usage strategy (beyond rankings)

Use Postgres as enrichment, not primary labels, via as-of joins on `match_datetime`:

- Team-level:
  - `fact_team_rankings`: rank/points/regional signal and roster continuity.
  - `dim_teams`: geography/region for coarse priors.
- Player-level:
  - `fact_player_metrics_snapshot`: role and profile stats as priors.
  - `bridge_team_players`: active roster/bench/loan status around match date.
- Match context:
  - `dim_events`, `dim_event_stages`: tournament context and stage pressure.
  - `fact_match_veto_process`: map selection process features.

## 8) Retraining and model freshness strategy

### Cadence
- Weekly retraining for win-probability and scoreline models.
- Bi-weekly or monthly retraining for player performance model (depends on label drift).

### Triggered retraining
- Trigger early retrain if:
  - calibration drift exceeds threshold,
  - event/tournament shift causes metric degradation,
  - ranking/roster volatility spikes.

### Data windows
- Rolling training window (example: last 6-12 months), with recency weighting.
- Keep fixed holdout for latest period to monitor real-world generalization.

### Deployment and rollback
- Register model versions (MLflow recommended).
- Promote only if:
  - quality gates pass vs current production model,
  - calibration is not worse,
  - no severe segment regressions (specific maps/events).
- Keep previous production model as immediate rollback target.

### Monitoring
- Online/serving:
  - prediction distribution shift
  - feature null/out-of-range checks
- Offline:
  - weekly backtest metrics by map, team tier, event tier.

## 9) Initial implementation plan

1. Build map/half feature and label views in SQL. The first `gold_ml` map-half views and their retraining runbook were removed: the views did not run on current silver and were never built.
2. Add Postgres enrichment view for team ranking + roster continuity.
3. Train Project 1 baseline and publish calibration report.
4. Reuse feature backbone for Project 2 (scoreline).
5. Add player feature views (including JSON inventory parsing) for Project 3.
6. Set retraining DAG (scheduled + drift-triggered).

## 10) Known open decisions

- Exact definition of half boundaries and overtime handling in labels.
- Final player performance label formula (internal-only vs alignment to HLTV rating).
- Minimum sample thresholds for player-level training eligibility.
- Final checkpoint policy for inference time:
  - pre-match only,
  - halftime only,
  - multiple checkpoints.
