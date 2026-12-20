# Data History Constraints (map_prediction_model v2)

Status: documented constraint. Backfilling earlier history is not
currently feasible (data availability); this records the floor and its modeling
implications so feature behavior isn't misread.

## The history floor

As of 2026-06-01 the trainable match history spans:

- **Window:** `2026-01-24 .. 2026-06-01` — **~128 days (~4.2 months)**
- **Matches:** ~4,900 (`hltv_metadata_bronze.dim_matches`)
- **Ranked teams:** ~370 of ~601 (~38% of all teams in `dim_teams` are unranked)

`2026-01-24` is a hard lower bound (no earlier HLTV history is ingested). The floor
extends naturally as new matches accrue; it is **not** something the model code can fix —
deepening it is an upstream ingestion/backfill effort and is currently not feasible.

## Why this matters for the features

1. **`_all` (career) features are NOT lifetime — they are "all available (≤~4.2mo)".**
   Because the whole window is only ~4 months, the career (`_all`) rates and the
   90-day (`_90d`) rates **overlap heavily and are strongly correlated**. For older
   matches in the window, `_all` aggregates very little history. Do not interpret an
   `_all` feature as long-run/lifetime form; treat it as medium-horizon at best.

2. **Per-team history is thin → per-team rates are noisy.** Many teams have only a
   handful of prior matches at prediction time, so the raw per-team ban/pick/win rates
   are high-variance. The model mitigates this three ways:
   - **Bayesian smoothing** (`prior_strength = 5`) on the smoothed ban/pick/leftover
     rates — sparse teams shrink toward the leakage-safe global prior.
   - **Missingness indicators** (`add_indicator`) — e.g. `is_unranked`,
     no-history map/h2h flags — so absence is an explicit signal, not a median guess.
   - For very sparse teams the prediction effectively backs off toward the global /
     popularity prior (which the popularity-baseline gate now measures).

3. **Cold-start is common, not an edge case.** ~38% of teams are unranked and many are
   new, so the unranked / no-history slice is a material fraction of inference.

## Practical guidance

- **Don't over-trust long-horizon features.** Within this window, long-horizon and
  90-day features carry nearly the same information; the structural model's lift over
  raw map popularity is real but capped by how little team-specific history exists.
- **Optional feature pruning:** the `_all` features that are near-duplicates of their
  `_90d` counterparts add little here and could be dropped/de-emphasized to reduce
  multicollinearity. This is an optimization, not a correctness fix — measure ECE /
  logloss (and the unranked slice) before/after; do not assume improvement.
- **Revisit when history materially exceeds ~6–9 months.** At that point `_all` and
  `_90d` diverge meaningfully, long-horizon features gain real value, and per-team
  rates stabilize enough that the smoothing/missingness reliance can be relaxed.
- **Highest-leverage data improvement** would be backfilling pre-2026-01-24 HLTV
  history (deepens every per-team feature at once) — currently blocked on availability.

## Related work
- Missingness-aware imputation (`is_unranked`, structural-NULL indicators).
- Per-map popularity baseline gate (quantifies real signal vs popularity).
- Ranking-feature freshness (snapshots now track match dates).
