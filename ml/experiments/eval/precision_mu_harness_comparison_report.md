# Precision-weighted-COMPONENT mu vs Fixed-weight mu — Harness Comparison

**Config hash:** `550312aa`  |  **As-of:** 2026-06-03  |  **Seed:** 42

Addresses Opus review REQUEST-CHANGES MAJOR #1: TEST the precision-weighted-
COMPONENT-mu variant through the validity harness rather than declining it by
assertion. Both variants run the SAME harness path (compute_asof_ratings
-> build_player_centric_features -> evaluate_player_centric_validity).

## Decision

**KEEP fixed-weight mu (precision variant not clearly better)**

retrodictive delta-AUC=-0.0028 CI=[-0.0057,-0.0001] (SIGNIFICANT); Spearman delta=-0.0089. Not better beyond noise -> keep the byte-stable, validated fixed-weight mu.

## 1. Spearman(overall mu, HLTV 3.0)

| Variant | Spearman rho | n cohort | p |
|---------|-------------|----------|---|
| Fixed-weight (deployed) | 0.7268 | 1079 | 6.26e-178 |
| Precision-weighted-component | 0.7179 | 1079 | 1.30e-171 |
| **delta (PW - fixed)** | **-0.0089** | | |

## 2. Retrodictive next-match AUC

| Variant | CV AUC | Lockbox AUC | CV Spearman | n CV test | n lockbox |
|---------|--------|-------------|-------------|-----------|-----------|
| Fixed-weight | 0.5454 | 0.5240 | 0.0786 | 6,235 | 4,533 |
| Precision-weighted | 0.5426 | 0.5209 | 0.0737 | 6,235 | 4,533 |

### Paired CI (PW candidate vs fixed baseline, CV test)

- delta-AUC (PW - fixed): **-0.0028**
- 95% bootstrap CI: [-0.0057, -0.0001]
- p-value: 0.0458  [SIGNIFICANT]

## 3. Pooling formula tested

```
z_i        = (mu_i - 25) / 8.333                 # pre-scale normalized signal
prec_i     = w_i / max(sigma_i, 0.1)^2           # configured weight x precision
z_overall  = sum(prec_i * z_i) / sum(prec_i)     # over contributing components
mu_overall = 25 + 8.333 * z_overall              # back to mu space
```
