# Ranking Experiments -- Evaluation Results

> **Canonical location**: `experiments/eval/RESULTS.md` (not `tmp/...`).
> This file is a **clean-script artifact** — regenerate by running
> `PYTHONPATH=. python experiments/eval/predictive_backtest.py`.
> Do NOT hand-edit numbers or rows.  Consumed by downstream synthesis tasks.

Held-out backtest metrics for all ranking candidates. All candidates use the same
temporal 80/20 split (train < cutoff datetime < test). Leakage assertion present
and passing. Baseline config_hash: `550312aa...` (live canonical baseline).

## Decisions
- **Overall source**: `neon.hltv_ml.v_player_strength_ratings_history` (component='overall')
  -- uses the SQL view's pre-computed weighted rollup (combat .5, opening .2, trading .15,
  utility .05, clutch .1; sniping excluded). Bit-identical to published dashboard ratings.
- **As-of logic**: strict `prior.match_datetime < current.match_datetime AND prior.match_id
  <> current.match_id`; cold-start mu=25.0/sigma=8.333.
- **Win label**: `rounds_won` column in `gold_match_player_summary` is constant for all
  players on the same team within a map; the team with the higher value wins. Ties (exact
  equal rounds) are dropped (very rare OT/draw cases). Sanity assertion: exactly 2 teams
  per map after tie removal.
- **Team aggregation**: mean of as-of overall mu for the 5 (+/-) players on each side.
  Feature = team_A_mean - team_B_mean. Team A/B orientation randomized with seed=42
  to avoid systematic base-rate bias (targets 50% base rate).
- **Temporal split**: 80/20 on unique match_datetimes. Train strictly precedes test (asserted).
- **Target (a) is the HEADLINE predictive-validity signal** for the epic: map-outcome
  AUC/log-loss/Brier from a logistic regression on the as-of rating difference. Higher
  AUC above 0.5 = rating predicts match winners. All experiments should beat this baseline.
- **Target (b) PRIMARY signal**: Spearman/Pearson corr between the as-of rating and the
  NEXT match's dashboard_rating (feature match M, target match M+1 via per-player shift).
  Expected POSITIVE. NOTE: this is dominated by **rating persistence / mu autocorrelation
  (~0.9 across consecutive matches)**, since dashboard_rating is a monotone transform of mu;
  the +0.89 figure is therefore a sanity FLOOR (the rating is self-consistent over time),
  NOT independent predictive validity. Target (a) is the validity headline. Reported SIGNED.
- **Target (b) SECONDARY (mean-reversion diagnostic)**: Spearman/Pearson corr between
  as-of mu and the NEXT match's Kalman innovation_z = (next_mu - next_asof_mu) / next_asof_sigma.
  NOTE: a positive number here does NOT mean the rating predicts future skill; innovation
  is mechanically anti-correlated with the prior rating (regression-to-the-mean). The
  expected direction is NEGATIVE. Reported SIGNED for honest diagnostics.
- **Team rank as-of join**: strict snapshot_date < match_date (allow_exact_matches=False),
  consistent with production observation SQL.
- **Tier**: player median own-team HLTV rank over >=10 matches, joined as-of via
  `neon.hltv_metadata_bronze.fact_team_rankings` (strict snapshot_date < match_date).

## Results Table

| candidate | held-out log-loss | AUC | Brier | next-match Spearman (next_dr, signed) | next-match MAE | innovation Spearman (signed) | %top-10 | %top-30 | Elite | Tail | notes |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| baseline (config_hash 550312aa...) | 0.6861 | 0.5595 | 0.2466 | +0.8896 | 1.5395 | -0.1232 | 8.0% | 16.0% | 2 | 13 | train<2026-05-09; 1852 test maps |
