# Sniper Feature SQL Migration Plan

## Scope

This migration standardizes sniper feature SQL assets to governed schemas and consistent source references.

- Source standard: `main.silver.*`
- Target schema: `main.gold_ml.*`
- Temporary objects: removed from production-target SQL assets

## Canonical Objects

The canonical governed objects are:

- `main.gold_ml.gold_sniper_awp_acquired_in_or_after_freeze`
- `main.gold_ml.gold_sniper_had_awp_round_start`
- `main.gold_ml.gold_sniper_map_specific_form_prev_maps`
- `main.gold_ml.gold_sniper_recent_form_l5_maps`
- `main.gold_ml.gold_sniper_role_share_prev_maps`
- `main.gold_ml.gold_sniper_team_economy_prev_maps`

## Downstream Dependency Migration

1. Update consumers that previously read from `main.silver.gold_sniper_*` to read from `main.gold_ml.gold_sniper_*`.
2. Update consumers of `gold_sniper_map_specific_form_prev_maps_silver` to `gold_sniper_map_specific_form_prev_maps`.
3. Apply a temporary compatibility alias only when needed during cutover:

```sql
CREATE OR REPLACE VIEW main.gold_ml.gold_sniper_map_specific_form_prev_maps_silver AS
SELECT *
FROM main.gold_ml.gold_sniper_map_specific_form_prev_maps;
```

4. After all consumers move to canonical names, remove compatibility aliases.

## Parity Validation and Retirement Timeline

Parity checks and compatibility gates are documented in:

- `pipeline/sql/sniper_feature_parity_validation.sql`
- `pipeline/SNIPER_PARITY_RECONCILIATION.md`

Legacy sniper object retirement schedule:

1. March 15, 2026: parity sign-off and migration freeze.
2. April 15, 2026: soft deprecation of legacy `main.silver.gold_sniper_*` reads.
3. May 31, 2026: remove legacy sniper objects after zero active consumers are confirmed.

If parity or compatibility checks fail, defer retirement until checks pass on the next validation run.

## Lineage Notes

- Internal sniper view dependencies are fully qualified to `main.gold_ml.*`.
- Model registry dependencies in `pipeline/config_local.yaml` declare explicit lineage from:
  - `gold_sniper_awp_acquired_in_or_after_freeze`
  - to map/role/recent sniper derived views.
