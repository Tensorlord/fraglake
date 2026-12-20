# Deploy runbook — `traded_death_rate` direction flip (bundle with the dup-fix republish)

**Status:** staged, NOT applied. This is the executable plan for flipping `traded_death_rate`
and republishing. It is deliberately a runbook, not a code commit, because the flip changes
`config_hash` and the repo enforces **hash lockstep** (see "Why not a standalone commit").

## What & why
- **Change:** `player_strength_rating/registry.py` — `traded_death_rate` `direction="lower_is_better"` → `"higher_is_better"` (one line).
- **Evidence (A/B 2026-07-03, read-only):** the metric = `got_traded_rounds/deaths` (fraction of your deaths a teammate avenged) is a POSITIVE outcome. Validated vs held-out HLTV 3.0 trading bucket + real win outcomes (n=1,654, ≥10 maps): the trading component under the CURRENT sign correlates +0.309 with HLTV-trading and **+0.027** with winning (≈ zero); FLIPPED it is **+0.393 / +0.333**. Anchor `opening_death_rate` (correctly `lower_is_better`) is −0.28 vs HLTV-opening while `traded_death_rate` is +0.10 → opposite sign ⇒ higher-is-better. It is 6.75% of overall, currently sign-flipped and cancelling `trade_kill_conversion_rate`.
- **Impact:** trading-component leaderboard reshuffles ~30%; overall leaderboard moves only marginally (combat dominates at 0.50). Not an emergency; ship with the next republish.

## New config_hash
Flipping changes the computed hash:
- OLD (live): `550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e`
- NEW:        `a748378732d5e88e937502a68fc92de9c65a2c4e86386d74f0f04f1666630475`

## Why not a standalone commit
The regression suite (`tests/test_config_hash_regression.py`, `tests/test_engine_vectorization_equality.py`)
enforces that the computed hash, every template-rendered SQL, and every checked-in artifact all agree on
ONE hash. Flipping alone fails 6 of those guardrails by design. Bumping the *live-coupled* refs early
(`player_strength_views_platform_pg.sql`) would point the live platform database
views at a hash with no data → **consumers read zero rows**. So the flip must be applied atomically WITH the
rebuild+publish, in one session.

## Atomic republish procedure (bundled with the engine dup-fix already on this branch)
Run from the CS_ML main checkout, in order:

1. **Flip** `registry.py` `traded_death_rate` → `higher_is_better`.
2. **Bump all 15 hash sites** `550312aa…705e` → `a748378732…630475` (11 files):
   - config-derived: `registry.py` (via step 1), `scripts/run_duckdb_fullhistory.py` (`EXPECTED_CONFIG_HASH`), `tests/test_config_hash_regression.py` (`LIVE_CONFIG_HASH`), `tests/test_engine_vectorization_equality.py`, `tests/test_player_strength_publish_platform_pg_swap.py`, `scripts/spike_duckdb_pipeline.py`
   - live-coupled (safe to bump here because we publish in the same session): `player_strength_views_platform_pg.sql` (×3), `experiments/eval/{baseline_manifest,predictive_backtest,validate_ordering_hltv3}.py`
   - Find them all: `grep -rl 550312aab3a6a0000c5f6ea6 --include=*.py --include=*.sql --include=*.yaml .`
3. **Re-render the template SQL** (they carry the hash): `player_strength_metric_observations.sql` and `player_strength_views.sql` — regenerate via `observations.write_player_strength_metric_observations_sql()` / `views.write_player_strength_rating_views_sql()`; do NOT hand-edit.
4. **Verify green:** `pytest tests/test_config_hash_regression.py tests/test_engine_vectorization_equality.py tests/test_player_strength_rating_engine.py -q` (all pass; the regression suite now enforces a748).
5. **Rebuild + publish** (~50 min; engine dup-fix + flip both active): `python scripts/run_duckdb_fullhistory.py --window-end latest-gold`. Expect it to print `config_hash: OK (a748378732…)` and publish a748-tagged data + a748-filtering views (no zero-rows window).
6. **VALIDATION GATE (fail → rollback, do not keep):**
   - Zero duplicate grains (engine fix): 0 rows where `(player_steam_id,match_key,event_key,component)` count > 1; leaderboard `v_..._current_ranked` rows == distinct players.
   - `config_hash` in the published table == `a748378732…`; views return rows.
   - **Retrodictive A/B** vs the `550312aa` baseline: trading-component next-match AUC **improves** and overall AUC does **not** regress (this is the ship-gate for the flip). Plus external-truth Spearman holds/improves.
7. If the gate passes → done (live is now a748). If it fails → restore from the backup table (see below) and report.

## Safety net / rollback
- Back up live first: `CREATE TABLE hltv_ml.player_strength_rating_history_bak_<date> AS SELECT * FROM hltv_ml.player_strength_rating_history;` (a clean `..._bak_20260702` already exists = current live 269,946 @ 550312aa).
- Rollback = TRUNCATE + INSERT from the backup (keeps the table OID so views stay valid), same as the 2026-07-02 rollback.

## Notes
- This bundles TWO changes into ONE new-hash artifact: the engine snapshot-key dup-fix (this branch, config-hash-neutral) + the traded flip (new hash). One rebuild, one validation cycle.
- Related follow-up (audit): centralize the `config_hash` literal (17 sites is why this is a runbook, not a one-liner) — memory `ranking_system_audit_2026_07`.
