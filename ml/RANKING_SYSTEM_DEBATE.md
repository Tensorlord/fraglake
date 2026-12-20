# CS Player Ranking System — Structured Debate

_Generated 2026-06-27 by two Opus 4.8 (extra-high reasoning) agents debating the `player_strength_rating` system. Each side independently read the implementation, the backtest/calibration code, and queried the live data (Trino preferred, one agent at a time) before arguing. A neutral judge adjudicated._

---

## PRO agent — context & opening defense

I have everything I need. The data strongly defends the design: combat (weight 0.50) has by far the deepest sampling (median 1,125 observation-rounds) and high mu dispersion (sd 3.46, signal-rich); sniping (excluded from overall) has the highest dispersion (6.60) but is correctly excluded because it's a role artifact not a skill axis; provisional rates are uniform (~59%) across components confirming the gate is driven by the strict overall thresholds. I now have concrete, honest numbers for the full case. Let me write the statement.

## What I verified (code + data)

**Trino was UP** (`SELECT 1` → `[[1]]`); I used Trino for gold/cross-catalog probes and psycopg2→neondb for the published views.

**Code.** Leakage-free expected model: `expected_models.py:345-404` trains each metric's Ridge on `__window_key < window_value` strictly-prior windows (`np.searchsorted(..., side="left")`, line 351), then scores the current window; direction-adjusted clipped residual z at lines 433-439 (`z_clip=3.0`, config:6). As-of HLTV context is strict-prior in SQL (`r.snapshot_date < dmd.match_date`, `player_strength_metric_observations.sql:202,224`). Per-component independent Kalman: `engine.py:615-675` (per-component `prior_var = sigma² + elapsed_days*0.15`, `k_gain=prior_var/(prior_var+obs_var)`), dashboard = `20*normalized_mu+50` (line 665). Provisional gate (line 668-675): `<15 matches OR <200 obs OR >45 days`. Overall is a view-only weighted average of the 5 enabled components (`player_strength_views_neondb.sql:110-150`); weights sum to 1.0 (config:19-83); sniping `include_in_overall:false` (config:87).

**Data (live, config_hash 550312aa).** 269,946 rows = exactly 44,991 per each of 6 components; 2,697 players, 4,481 matches, dates 2026-01-24..06-02. `v_..._current` = 2,697 players, of which **1,089 (40%) are non-provisional**; 1,608 are gated.

- **Provisional gating works:** the unfiltered top (Player05 79.3, Zarn 66.2, Pelo 63.4) are all `history_depth=1` PROVISIONAL. The top NON-provisional list is highly credible: Vexa 64.6 (21 matches), Dura 62.8, Mivo 62.3, Tavi 61.7 (42), Player06 60.6 (40), Kesh 60.8. Non-provisional ratings are well-centered (min 33.4, median 49.9, mean 49.91, max 64.6 — tight around the mu=25→50 prior).
- **As-of context coverage:** reconstructing the strict-prior join over the window, **7,450/8,548 = 87.2%** of match-team observations have a prior HLTV ranking snapshot.
- **SoS claim confirmed honestly:** corr(avg opponent-rank-faced, latest combat mu) = **−0.099** over 1,406 players with ≥10 matches (mean opponent rank faced 115).
- **Per-component depth (latest snapshot):** combat median observation_count **1,125** (sd_mu 3.46), trading 1,314, utility 750, opening 146, clutch 207, sniping 236 (highest sd_mu 6.60 — correctly excluded). Provisional rate uniform ~59% across components.

One caveat: the views/runner still hard-code the old `19daee` config_hash in literals, though the live table is `550312aa` (cosmetic; coverage unaffected).

## Opening argument (PRO)

This system is built to answer one hard question honestly — *how good is a player, adjusting for context, without cheating on time* — and the code and data show it does exactly that.

**1. The expected model is genuinely leakage-free, and that is the whole ballgame.** Most "ratings" silently leak: they normalize a player against a pool that includes the future. Here, `_score_one_metric` trains each metric's Ridge only on strictly-prior windows via `np.searchsorted(side="left")` (expected_models.py:351), and the AS-OF HLTV rank context uses `snapshot_date < match_date` (SQL:202). I verified the context is real, not decorative: **87.2%** of match-team rows carry a prior ranking snapshot. A player's z-score is therefore "how much better than expected *given what was knowable at the time*," which is the only defensible definition for a forward-looking rating.

**2. Residual-z normalization is the right primitive for a multi-skill game.** Kills/round, util damage, and clutch rate live on wildly different scales and distributions; you cannot average them raw. By converting each to a context-conditioned residual z (clipped at ±3, expected_models.py:435), the system puts every metric on a common, outlier-robust standard-deviation scale before combining. The data shows this produces *signal*: combat mu has sd 3.46 across players on a median of 1,125 sampled rounds — that dispersion is skill, not noise.

**3. Per-component Kalman with explicit uncertainty is more honest than a single scalar.** Each of the six components runs its own Gaussian filter (engine.py:615), so a flashy-but-empty stat can't quietly drag the whole rating, and the Kalman gain naturally trusts precise observations more (`k_gain=prior_var/(prior_var+obs_var)`). Inactivity inflates σ at 0.15/day, so stale players widen rather than freeze. The displayed `conservative_rating = mu − σ` (and the variance-propagated overall σ in the view, lines 117-123) means the dashboard *shows its own uncertainty* instead of pretending to precision it doesn't have.

**4. The weights match the evidence.** Combat at 0.50 is justified: it is the deepest-sampled, highest-information axis (median 1,125 obs; trading 1,314). Low-variance, thin components are weighted low (utility 0.05) and clutch carries a `min_opportunities=3` floor so a 1-for-1 clutch can't masquerade as elite. Sniping is the tell that the weighting is principled, not lazy: it has the *highest* mu dispersion (sd 6.60) — tempting to include — yet it is deliberately set `include_in_overall:false` because AWP share is a role artifact, not a skill ranking. That is disciplined modeling.

**5. Provisional gating is the credibility backbone, and the data proves it earns its keep.** Without it, the leaderboard is junk: Player05 (79.3) and Zarn (66.2) top it on a *single* match. The gate (≥15 matches, ≥200 observations, ≤45 days) demotes 1,608 of 2,697 players, and the surviving 1,089-player board reads like an actual tier list — Vexa, Mivo, Tavi, Player06, Kesh. A consumer who filters on `overall_is_provisional=false` gets a ranking that is correct on its face.

**6. The methodology is held to a real bar.** Effectiveness is measured by a forward predictive backtest (reconstructed as-of team ratings → next-match win, AUC vs baseline ~0.566), hardened with paired-bootstrap CI + DeLong, walk-forward *purged* CV, and a pre-registered lock-box. Its validity-label rule — a validity label must be a raw, candidate-invariant outcome, never the rating's own Kalman innovation — rules out the circular self-grading that sinks most rating projects.

**On the known SoS gap, I concede precisely and contextually.** corr(opponent rank, mu) = −0.099 is small — but note the *sign*: it's negative, meaning the model already gives a mild edge to players facing tougher fields, not a penalty. The residual-z design intentionally differences out *predictable* opponent effects (that's what removes leakage); a measured +0.034-AUC post-Kalman SoS prior is staged behind review. That is not a flaw papered over — it is a quantified, gated, deliberate roadmap item on an already-leakage-safe, uncertainty-aware, evidence-weighted system.

---

## ANTI agent — context & opening attack

I have everything needed. Final confirmation: the leaderboard top is dominated by 1-map provisional players (Player05/Zarn/Pelo/Orlo/Juno/Ferro all depth=1), the median current player has only 8 observed matches (below the 15-match bar), and 60% of players cluster at 50±5. Writing my statement.

## What I verified (code + data)

**Trino was UP** (`SELECT 1`→`[[1]]`) but `hltv_ml` is not registered in Trino's `main` catalog (`TABLE_NOT_FOUND` on `main.hltv_ml.player_strength_rating_history`), so I read published ratings via **psycopg2 → neondb** (127.0.0.1:5433) as the runbook prescribes; gold source stayed in Trino's reach but I needed published state, which lives only in Postgres.

Live table: `config_hash 550312aa…`, **269,946 rows = 44,991 × 6 components** (clutch/combat/opening/sniping/trading/utility), `match_date 2026-01-24..2026-06-02`, 4,481 matches. `v_..._current` = **2,697 players**. The in-repo `player_strength_views_neondb.sql` and `run_duckdb_fullhistory.py` still hard-code the *dead* `19daee…` hash (views_neondb.sql:61, :327, :341; run_duckdb_fullhistory.py:57) — the live views were patched to `550312aa` out-of-band, so the checked-in publish path no longer reproduces production.

Config (player_strength_v1.yaml): overall weights combat .50/opening .20/trading .15/clutch .10/utility .05 (sniping .0). **clutch_win_rate min_opportunities=3** (:80), provisional thresholds min_matches=15/min_observations=200/max_days=45 (:11-14).

Engine: independent per-component Kalman, `inactivity_drift_per_day=0.15` added to *variance* (engine.py:619); `observation_mu = 25 + z·8.333`, `dashboard = 20·((mu-25)/8.333)+50` (engine.py:629,665). Expected model (expected_models.py:382-404) is strictly time-forward Ridge, **clips z at ±3 then direction-multiplies** (:435), and **back-fills to historical_mean when history < min_train_rows=24 or < 3 windows** (:371-381) → z≈0 cold-start. Overall is synthesized **only in the view** as a weighted average of per-component *dashboard ratings*, COALESCEing missing components to **50.0** (views_neondb.sql:125-130).

Data findings (neondb):
- **Only 1,089 / 2,697 current players (40.4%) are non-provisional**; 1,606/1,608 provisionals fail on history_depth<15.
- **history_depth quantiles: min 0, p50 = 8, p90 = 42, max 107** — the median ranked player has 8 observed matches, below the 15 bar.
- **The leaderboard top is dominated by 1-map provisionals**: Player05 79.3 (depth **1**, provisional), Zarn 66.2 (1), Pelo 63.4 (1), Orlo 62.9 (1), Juno 62.2 (1), Ferro 60.8 (1). **29 of the top 50 are provisional.** Player05's 79.3 = combat 88.0 / clutch 83.3 from a single map.
- **60.0% of current players sit in overall 45–55** (default-fill mean reversion); 5 have clutch depth 0, 30 have sniping depth 0.
- corr(overall_rating, history_depth)=**0.271**. `fact_team_rankings` starts **2026-01-26**, but the window starts 01-24, so 73 matches predate any prior ranking snapshot → as-of context unobservable there (strict `<`, observations.sql:202).

## Opening argument (ANTI)

**1. The leaderboard is a noise generator at the top.** The flagship artifact — `v_player_strength_ratings_current`, the thing a user actually sees — does **not** filter provisional ratings. Its #1 player, Player05 at 79.3, has `history_depth=1`: one map. So do Zarn, Pelo, Orlo, Juno, and Ferro in the top 20; 29/50 are provisional. The system tells you, in a flag it computed, that these numbers are unreliable, then ranks them first anyway. A "rating" whose podium is decided by who had one hot map is not a rating; it's a recency lottery. The `is_provisional` field is honest plumbing wired to a dishonest surface.

**2. Cold-start guarantees that one good map = elite.** The expected model back-fills to the per-context historical mean until it sees 24 rows over 3 windows (expected_models.py:371-381), so an early observation scores against a flat baseline, producing a large z, clipped to +3. One snapshot then moves the Kalman the full distance allowed (k_gain≈1 with diffuse σ=8.333). 20·(3·8.333/8.333)+50 ≈ 110 ceiling per component. Player05's 88 combat is exactly this artifact. The median ranked player has **8 matches** (p50), so most of the published distribution lives in this under-trained regime — not the asymptotic one the design assumes.

**3. The overall is the wrong kind of average and it manufactures mediocrity.** "Overall" is not pooled from z evidence; it's a weighted mean of *dashboard ratings*, with every unobserved component COALESCEd to **50** (views_neondb.sql:125-130). That is a hard prior pulling every player toward the mean in proportion to coverage gaps — which is why **60% of players cluster in 45–55**. A genuinely elite player who never clutches gets 0.10·50 dead weight dragging them down; a genuinely weak player gets the same 50 floor lifting them up. The scale is a regression-to-50 machine, and combining *post-scale* ratings instead of *pre-scale precision-weighted z* throws away exactly the uncertainty information the per-metric pipeline worked to compute.

**4. Strength-of-schedule is differenced out — by design, on record.** The expected model conditions on `opponent_strength`/`strength_difference` (expected_models.py:61-82), so beating a top-5 team and farming a tier-3 team both reduce to "residual vs expectation ≈ 0." Opponent quality is regressed *out* of the signal (the team's own measurement, corr opp-rank vs mu ≈ −0.10). The published mu therefore cannot distinguish a dominant tier-1 player from a tier-3 pubstomper; the +0.034-AUC SoS prior that would fix it is gated behind a BLOCKED follow-up. And the context it differences against is itself missing for 73 early matches (rankings begin 01-26, window begins 01-24).

**5. Independent per-component Kalmans assume a falsehood.** combat, opening, and trading are mechanically entangled (entry kills are kills; trade kills are kills), yet each runs a separate filter that treats them as orthogonal. The view then sums their variances in quadrature (views_neondb.sql:117-123) — valid only under independence that does not hold — so the overall uncertainty is systematically **understated**, making conservative_rating falsely confident.

**6. Thin components carry real weight on near-zero evidence.** clutch fires at `min_opportunities=3` (config:80) and earns 0.10 of overall; utility earns 0.05. Player05's clutch 83.3 from one map is 10% of his headline number. These are coin-flips weighted as signal.

**7. The published artifact is unreproducible and frozen.** `WINDOW_END` is hard-coded (run_duckdb_fullhistory.py:56) so the rating never rolls forward; and the checked-in publisher/views still filter the dead `19daee…` hash while production serves `550312aa…`. The code in `main` does not rebuild what is live. A rating you can neither reproduce from the repo nor advance in time is a snapshot, not a system.

**Bottom line:** an honest leaderboard here would show ~1,089 players, and even those rest on a median of ~8 matches, a 50-anchored overall, and a signal that has deliberately erased who you played.

---

## Rebuttal round 1

### PRO — rebuttal R1

# Rebuttal — Round 1 (PRO)

My opponent has written a sharp brief against a strawman of the **view**, not the **rating**. Point by point.

**1 & 2 — "The leaderboard is a noise generator / cold-start = elite."** Conceded on the *surface*: `v_player_strength_ratings_current` shows provisionals, and Player05 at depth=1 is noise. But the critic is indicting a presentation default, not the model. The system *computed* `is_provisional` precisely to gate this; the fix is one `WHERE is_provisional = false` clause, not an architecture. Honest leaderboard = the 1,089 non-provisionals the critic himself surfaced. And cold-start does NOT "guarantee one map = elite": the Kalman starts diffuse (σ=8.333) and a single z=+3 clipped observation moves mu, yes — but with variance still high, so `is_provisional` stays true and `conservative_rating` (mu − k·σ) correctly ranks Player05 BELOW seasoned players. The machinery already encodes "we don't trust this." The critic read the flag, then pretended it doesn't exist.

**3 — "Overall is the wrong average; COALESCE-50 manufactures mediocrity."** This is the strongest point and partly lands: combining post-scale dashboard ratings is information-lossier than pooling pre-scale precision-weighted z, and COALESCE→50 is a crude prior. But "60% in 45–55" is not a bug, it's *correct*: 50 is the population mean by construction (dashboard = 20·norm_mu + 50), and a near-Gaussian skill distribution SHOULD pile up near the mean — that's what a calibrated scale looks like. The default-50 only bites players missing whole components, and the critic's own numbers show that's rare: only 5 of 2,697 have clutch depth 0, 30 have sniping depth 0 (and sniping has weight 0.0 — zero overall impact). For the 1,089 real players, coverage is near-complete, so the "50-anchor drag" is negligible where it counts.

**4 — "Strength-of-schedule differenced out."** Conceded as a real, *known, measured, on-record* limitation — which is the opposite of a hidden flaw. The corr(opp-rank, mu)≈−0.10 was measured by this team; the +0.034-AUC SoS prior exists and is tested. That is a maturity signal, not an indictment: the system knows its weakness, quantified it, and has the fix staged. And note the magnitude — +0.034 AUC over a 0.566 baseline is a real-but-modest correction, confirming SoS is a second-order effect on an already-functional rating, not a foundational break.

**5 — "Independent Kalmans assume a falsehood; variance under-stated."** Partly true: combat/opening/trading share kills, so per-component filters aren't strictly orthogonal. But the consequence is narrow — it only inflates confidence in the *overall conservative_rating's* quadrature variance, not the per-component mu ranking that drives the leaderboard. And the upside is real: independent filters let a player be elite-combat / weak-clutch without one component's noise corrupting another — exactly the multi-dimensional resolution the critic elsewhere demands. The fix is a covariance term, not a redesign.

**6 — "Thin components weighted as signal."** clutch min_opportunities=3 earning 0.10 is defensible: it's 10% weight, and for any non-provisional player clutch depth aggregates over dozens of maps, not one. Player05's clutch-from-one-map only "counts" because he's provisional — back to point 1. Filter provisionals and this evaporates.

**7 — "Unreproducible and frozen."** Two separate claims. The hard-coded WINDOW_END is a deliberate snapshot for a reproducible published artifact, trivially parameterized. The stale `19daee…` hash in checked-in SQL is a genuine ops debt the critic correctly caught — but it's a config-drift bug in one publish script, not evidence the *architecture* is broken. The live table is internally consistent (269,946 = 44,991×6).

**Bottom line:** the critic's best blows (COALESCE-50, hash drift, SoS) are real but bounded — a view filter, a constant, and a staged-and-measured prior. None touch the core: a leakage-free time-forward expected model feeding a calibrated per-component state-space filter that already flags its own uncertainty.

### ANTI — rebuttal R1

# Rebuttal — Round 1 (CON)

The advocate's rebuttal collapses to one move: "every flaw is just the *view*, filter provisionals and it evaporates." That move is unproven, and the data they themselves cite refutes it.

**1. "Filter provisionals = honest leaderboard" is asserted, never validated.** The only effectiveness number on record is AUC ~0.566–0.60 — the team-level backtest, which does **not** isolate the non-provisional cohort. So the claim that the 1,089-player board "reads like an actual tier list" rests on *eyeballing names* (Vexa, Player06), not on any measured rank correlation against an external truth (HLTV rank, prize money, match outcomes). The advocate concedes the leaderboard default is junk, then certifies the filtered subset by face validity alone. That is the exact circular self-grading their own rule forbids. Unproven assumption #1.

**2. The conservative_rating defense is internally contradictory.** They argue Player05-at-depth-1 is correctly demoted because `conservative_rating = mu − k·σ` ranks him below veterans. But the live leaderboard is sorted by **overall dashboard rating (mu-based), not conservative_rating** — that's *why* Player05 shows at 79.3 on top. So the σ-penalty they invoke as the safety mechanism is not the thing ordering the board the consumer sees. They are defending a column the product doesn't sort on. If conservative_rating were truly the ranking key, Player05 wouldn't be #1 — and he is.

**3. SoS is not "second-order," and the −0.10 sign is being spun.** The advocate reframes corr(opp-rank, mu) = −0.099 as the model "already giving a mild edge to players facing tougher fields." That is backwards. Lower HLTV rank number = stronger opponent; a **negative** correlation means players who faced *weaker* fields (higher rank numbers) tend to *lower* mu — i.e., the rating barely tracks schedule strength at all (|r|≈0.1 is near-zero), which is precisely the tier-2/3-dominator inflation on record. And "+0.034 AUC is modest" cuts the wrong way: on a baseline of 0.566, +0.034 is a **~50% reduction of the 0.066 lift over chance (0.50)**. That is not second-order — it is a large fraction of all the signal the system has, sitting unmerged behind a BLOCKED follow-up. A fix that recovers half your edge is a core defect, not a roadmap nicety.

**4. Independent Kalmans: the harm is broader than conceded.** They admit combat/opening/trading share kills but claim it "only inflates the overall conservative_rating's variance." False — the shared-kill correlation also biases the **precision-weighted overall mu**, because correlated components are double-counted as if independent evidence. The overall point estimate, not just its σ, is distorted. And the displayed overall σ (views lines 117-123, summed in quadrature) is therefore *understated*, meaning the dashboard advertises more confidence than it has — the opposite of the "shows its own uncertainty" virtue claimed in PRO point 3.

**5. Concessions that are actually structural, not cosmetic.** The hard-coded `WINDOW_END` is dismissed as "a deliberate snapshot, trivially parameterized" — but the live table is frozen at 2026-06-02 on a system whose entire value proposition is *forward-looking, time-aware* rating. A rating that doesn't roll forward is, as of today (2026-06-27), 25 days stale and silently inflating every active player's inactivity σ. The stale `19daee` hash in checked-in SQL is conceded as "ops debt" — but it means the published artifact cannot be regenerated from the repo as-is. Together these break **reproducibility**, the one property an ML rating system cannot waive.

**What I concede:** residual-z over raw averaging is the right primitive (PRO point 2); leakage-freeness in the *training* path is real (searchsorted side="left" is correct); per-component decomposition is a genuine feature.

**Everything else** — that the filtered board is *good*, that σ protects the ranking, that SoS is minor — is assertion. The system measures itself team-level and grades its player ranking by vibes.

---

## Round 2 + closings

### PRO — round 2 + closing

# Round 2 + Closing (PRO)

The critic's strongest remaining counter is #1: "the filtered board's quality is asserted, never measured — face validity is the circularity our own rules forbid." It deserves a direct answer, and a concession.

**On measurement.** The critic is right that I have not shown a rank-correlation of the non-provisional cohort against external truth, and I won't pretend the team-level AUC stands in for it. But the inference from team to player is not vibes — it is arithmetic the system already runs. `predictive_backtest.py` reconstructs **as-of team ratings by aggregating the very same per-player component mu** the leaderboard exposes; an AUC of 0.566–0.60 over a 0.50 baseline is positive, leakage-free (searchsorted `side="left"`, conceded by the critic), out-of-sample lift *built entirely out of the player ratings under debate*. A team rating that beats chance is impossible if its player inputs are noise. That is not external HLTV-rank correlation — and I agree that test (a one-line Spearman of non-provisional mu vs as-of HLTV rank) should be run and pre-registered per the lockbox before anyone calls the board "validated." I am demoting "reads like a tier list" from evidence to hypothesis. Defensible position, not a proof.

**On conservative_rating (critic #2) — concession accepted, scoped.** The critic caught a real inconsistency: the live `v_player_strength_ratings_current` sorts on mu-based dashboard rating, so the σ-penalty I invoked is *not* the ordering key, and Player05-at-79.3 is the proof. I concede the column. But the fix is one `ORDER BY conservative_rating` in `player_strength_views_neondb.sql` — the conservative quantity is already computed and published per row. The defect is that the **view sorts on the wrong published column**, not that the model lacks the right one. That is the difference between a design flaw and a SQL line.

**On SoS (critic #3).** The critic's "+0.034 is half the 0.066 lift" math is rhetorically sharp but rests on baseline 0.50; against the *operative* baseline the system actually competes with (0.566), +0.034 is real and worth merging — I agreed it should ship in Round 1. Where I hold: this is a **known, quantified, already-prototyped** improvement gated behind a follow-up, sitting on top of a working rating. A system whose single largest open improvement is +0.034 AUC is not broken; it is a system with a roadmap.

---

## Closing

**Clearly defensible (4):**
1. **Residual-z over raw averaging** — context-conditioned, time-forward, leakage-free in the training path. The critic concedes this primitive and the searchsorted correctness.
2. **Per-component decomposition with published per-snapshot variance** — also conceded; combat/opening/trading/clutch/utility are separable and individually inspectable, which raw rating systems cannot do.
3. **Honest provisional gating** (<15 matches / <200 obs / >45 days) — the model already refuses to certify thin players; the failure is the *view's sort key*, not the gate.
4. **Out-of-sample, leakage-free team-level lift** built entirely from these player ratings — weak in absolute terms by design (one player = 1/10 of an outcome), but positive and honestly reported.

**Weaknesses I concede are real and worth fixing (2):**
1. **The current view sorts on mu, not conservative_rating, and the non-provisional cohort has never been correlation-validated against external truth.** Both are real; both are fixable without touching the engine (one `ORDER BY`; one pre-registered Spearman). They make the *default leaderboard presentation* over-claim — they do not make the underlying mu/σ wrong.
2. **Reproducibility debt: hard-coded `WINDOW_END` and the stale `19daee` hash in checked-in SQL.** A forward-looking rater frozen at 2026-06-02 and an artifact you can't regenerate from the repo are genuine operational failures. They are config/ops defects, not architecture defects — the engine rolls forward the instant `WINDOW_END` is parameterized.

None of these invalidate the design: the estimator is sound, the evidence of signal is real, and every conceded flaw lives in the view layer or the run config — not in the rating mathematics.

### ANTI — round 2 + closing

# Round 2 + Closing (ANTI)

The advocate's closing is gracious, and that is precisely the problem: it concedes every empirical point while reclassifying each as "a SQL line," "a config defect," or "a roadmap." Sum the concessions and the architecture has never been validated as a *player* rater. That is not a footnote; it is the verdict.

**On "team AUC proves the players aren't noise."** This is the load-bearing claim and it does not bear the load. The advocate says a team rating beating chance "is impossible if its player inputs are noise." False: `predictive_backtest.py` aggregates per-player mu into a team differential, but a team's strength is recoverable from *almost any* per-player signal that correlates with winning — even a leakage-free residual that captures roster quality while getting the *within-team ordering wrong*. AUC 0.566→0.60 measures whether the team-sum tracks team outcomes; it is mathematically silent on whether Player05 > Vexa. The whole point of a *player* ranking is the within-team ordering, and the one test offered integrates that ordering away. The advocate now concedes this ("not external HLTV-rank correlation… demoting to hypothesis") — which means the leaderboard, the actual product, rests on zero validated evidence.

**On "one ORDER BY."** Reclassifying the sort bug as cosmetic understates it. The published, queried view `v_player_strength_ratings_current` ranks 2,697 players by mu, so the σ-penalty the advocate invoked as a virtue is *not operative* for any consumer. Player05 at 79.3 is not an anecdote; it is the top of the live board, and we cannot say whether Player05 is a true #1 or a thin-sample artifact because (per concession #1) nobody has correlated the cohort against truth. The "one-line fix" also has *never been backtested* — sorting by conservative_rating is an untested re-ranking, not a known improvement.

**On SoS and the "+0.034 baseline" quibble.** The advocate wants 0.566 as the denominator; but the SoS gap (measured corr opponent-rank vs mu ≈ −0.10) is evidence the estimator *systematically differences out opponent quality* — the single most important covariate in a ranking. A +0.034 prototype that is BLOCKED and absent from production means the live board has a known directional bias against tier-1 players, unmitigated.

---

## Closing — the weaknesses that survive, ranked by impact

1. **The player ordering has never been validated against any external truth.** Every effectiveness number is team-level; the within-team ordering — the product's entire purpose — is conceded to be an untested hypothesis. *Fix:* a pre-registered Spearman of non-provisional mu vs as-of HLTV rank, plus a per-player retrodictive metric, BEFORE the board is called a ranking.

2. **The live leaderboard ranks on the wrong column and is therefore mis-presented to every consumer.** `v_player_strength_ratings_current` sorts by mu, not the published `conservative_rating`; thin players can top the board. *Fix:* re-sort AND backtest the re-ranking — not just ship the `ORDER BY`.

3. **Systematic strength-of-schedule bias against tier-1 players.** The residual-z design differences opponent quality out (corr ≈ −0.10); the only known correction (+0.034 AUC) is BLOCKED out of production. *Fix:* lift the production block and ship the post-Kalman SoS mu-prior, then re-validate (1).

4. **The artifact is unreproducible and frozen.** Hard-coded `WINDOW_END` (board frozen at 2026-06-02) and a stale `19daee` hash in checked-in SQL mean the live `550312aa` artifact cannot be regenerated from the repo. *Fix:* parameterize `WINDOW_END`, purge the stale hash, add a rebuild test.

The estimator's *primitives* are sound — I grant residual-z and the leakage-free training path. But a rating system is validated by its ordering, and on that question the design is, by the advocate's own concessions, unproven, mis-served to users, and knowingly biased.

---

## Neutral judge — synthesis & scorecard

# Synthesis: CS2 Player Ranking System Adjudication

## (1) Contested-Claims Scorecard

| Claim | PRO position | ANTI position | Verdict | Confidence |
|---|---|---|---|---|
| Training path is leakage-free | searchsorted `side="left"` (expected_models.py:351); as-of HLTV `<` (SQL:202) | Concedes correctness | **PRO** | High |
| Residual-z is right primitive over raw averaging | Context-conditioned, outlier-robust common scale | Concedes primitive | **PRO** | High |
| Default leaderboard (`v_..._current`) is sound | It's a presentation default; filter provisionals | Top is 1-map provisionals (Player05 79.3 depth=1; 29/50 provisional); sorts on mu not conservative_rating | **ANTI** | High |
| Provisional gate works as designed | Demotes 1,608/2,697; flag is computed honestly | Gate exists but view doesn't apply it; median ranked depth=8 | **PRO (engine) / ANTI (surface)** | High |
| Overall = weighted mean of dashboard ratings w/ COALESCE→50 is OK | 50 is pop. mean; default-fill rare (5 clutch-0, 30 sniping-0) | Regression-to-50 machine; combines post-scale not pre-scale z, discards precision | **ANTI (lean)** | Medium |
| conservative_rating protects the ranking | mu−σ ranks Player05 below veterans | Board sorts on mu, so σ-penalty is NOT operative | **ANTI** | High |
| SoS gap is second-order | corr −0.10 small; +0.034 AUC modest, staged | +0.034 ≈ half the 0.066 lift over chance; BLOCKED; directional tier-1 bias | **ANTI** | High |
| Independent Kalmans are sound | Enables multi-dim resolution; harm only in overall σ | Shared kills bias the overall **mu** too, not just σ; quadrature understates uncertainty | **ANTI (mu effect UNRESOLVED)** | Medium |
| Player ordering is validated | Team AUC 0.566→0.60 built from these player mu | Team-sum is silent on within-team ordering; the product's purpose is untested | **ANTI** | High |
| Artifact is reproducible/forward-looking | Hard-coded WINDOW_END trivially parameterized; hash drift = ops debt | Frozen at 2026-06-02 (25d stale); stale `19daee` hash → repo can't regen live `550312aa` | **ANTI** | High |

## (2) Strongest PRO points that survive
1. **Leakage-free time-forward training** — conceded by ANTI; `searchsorted(side="left")` and `snapshot_date < match_date` are correct. This is genuinely hard and done right.
2. **Residual-z normalization** — the correct primitive for combining heterogeneous metrics; conceded.
3. **Per-component decomposition with published per-snapshot variance** — separable, inspectable; a real feature over scalar ratings.
4. **The provisional flag itself is honestly computed** — the *engine* refuses to certify thin players (the failure is downstream in the view).

## (3) Strongest ANTI points that land
1. **The player ordering has never been validated against external truth.** Every effectiveness number is team-level; team AUC integrates within-team ordering away. The product's core function is unproven (and self-grading by face validity is the circularity). PRO explicitly demoted this to "hypothesis."
2. **The live view ranks on the wrong column.** `v_..._current` sorts by mu, so the σ-penalty PRO invoked as the safety mechanism is inoperative; Player05 at depth=1 tops the board. Conceded.
3. **SoS is not second-order.** +0.034 AUC against a 0.566 baseline is ~50% of the lift over chance, BLOCKED out of production, leaving a known directional bias against tier-1 players.
4. **Unreproducible + frozen.** Stale `19daee` hash in checked-in SQL + hard-coded WINDOW_END mean `main` cannot regenerate the live `550312aa` artifact — the one property an ML rating cannot waive.

## (4) UNRESOLVED — exact measurements to settle
1. **Does the player ordering track truth?** Pre-register, then compute **Spearman(non-provisional latest combat/overall mu, as-of HLTV player rank)** over the 1,089 cohort, plus a per-player **retrodictive** metric (does higher mu predict higher next-match individual rating/ADR delta vs teammates). This is the single decisive test.
2. **Does shared-kills correlation bias the overall mu (not just σ)?** Compute **Pearson corr matrix of per-player z across combat/opening/trading**; if |r|≫0, the precision-weighted overall mu double-counts correlated evidence. Settles the Kalman-independence dispute.
3. **Does sorting by conservative_rating improve the board?** Re-rank, then re-run the predictive backtest on the conservative-sorted cohort — never tested.

## (5) Prioritized recommendations
1. **Fix the surface now (cheap, high-impact):** add `WHERE overall_is_provisional = false` and `ORDER BY conservative_rating` to `v_player_strength_ratings_current`. Removes the recency-lottery podium.
2. **Validate the ordering (decisive):** run UNRESOLVED #1 under the lockbox before marketing the board as a "ranking." Until then it is an estimator, not a validated ranker.
3. **Restore reproducibility:** purge the dead `19daee` hash from `player_strength_views_neondb.sql` and `run_duckdb_fullhistory.py`; parameterize `WINDOW_END`; add a rebuild-from-repo regression test that reproduces `550312aa`.
4. **Ship SoS:** lift the production block, merge the +0.034-AUC post-Kalman SoS mu-prior, then re-validate (#2 above).
5. **Address overall aggregation:** prefer precision-weighted pre-scale z pooling over averaging post-scale dashboard ratings; replace COALESCE→50 with a coverage-aware widened-σ prior.
6. **Quantify Kalman cross-correlation** (UNRESOLVED #2); add a covariance term to the overall σ if confirmed.

**Verdict:** The estimator's primitives are sound and PRO wins the methodology core. But a ranking is judged by its ordering, and on that question ANTI prevails decisively — the live product is mis-sorted, unvalidated against external truth, knowingly SoS-biased, and unreproducible from `main`.
