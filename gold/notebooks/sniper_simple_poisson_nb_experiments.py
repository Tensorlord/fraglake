# Databricks notebook source
# ============================================================================
# LEGACY / REFERENCE-ONLY — DATABRICKS/SPARK NOTEBOOK, CANNOT EXECUTE TODAY
# ============================================================================
# The active cs-platform data stack is DuckDB + Trino;
# Databricks/Spark is legacy. There is no surviving Databricks workspace or
# `spark` session available to run this notebook, and nothing in this repo
# schedules or invokes it (verified via a preflight grep across
# pipeline/, gold/, ml/ for this filename and its module name — the only
# reference is the parity contract test in
# gold/tests/test_sniper_parity_validation.py, which checks that this
# legacy notebook still references the CURRENT governed view names below,
# not that it is a live consumer of them).
#
# Kept in-place as historical/reference documentation of the sniper Poisson
# / Negative Binomial experimentation approach and of the governed
# `main.gold_ml` view names it was written against. Do not attempt to run
# this as a live job; do not treat its presence as evidence of a live
# Databricks consumer.
# ============================================================================

# MAGIC %md
# MAGIC # Sniper Performance - Simple Experiments (Poisson + Negative Binomial)
# MAGIC
# MAGIC This notebook expects your sniper feature views to exist in `main.gold_ml`:
# MAGIC - `gold_sniper_recent_form_l5_maps`
# MAGIC - `gold_sniper_team_economy_prev_maps`
# MAGIC - `gold_sniper_role_share_prev_maps`
# MAGIC - `gold_sniper_map_specific_form_prev_maps`

# COMMAND ----------
# MAGIC %pip install -q statsmodels==0.14.6 scikit-learn==1.7.2

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1) Session Setup

# COMMAND ----------
# If your workspace uses a different catalog/schema, adjust these two values.
FEATURE_CATALOG = "main"
FEATURE_SCHEMA = "gold_ml"
FEATURE_NAMESPACE = f"{FEATURE_CATALOG}.{FEATURE_SCHEMA}"

spark.sql(f"USE CATALOG {FEATURE_CATALOG}")
spark.sql(f"USE SCHEMA {FEATURE_SCHEMA}")

print("Current catalog/schema:")
spark.sql("SELECT current_catalog(), current_schema()").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2) Imports and Config

# COMMAND ----------
import numpy as np
import pandas as pd
import statsmodels.api as sm
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, mean_poisson_deviance

TRAIN_QUANTILE = 0.8
MAX_ROWS_FOR_PANDAS = 300000
RANDOM_SEED = 42

SKILL_FEATURES = [
    "recent_awp_kills_per_opportunity_prev_maps",
    "player_awp_kpo_same_map_prev_maps",
    "effective_map_specific_awp_kpo_prev_maps",
    "global_awp_kpo_prev_maps",
]

ECONOMY_FEATURES = [
    "own_full_buy_rate_prev_maps",
    "enemy_full_buy_rate_prev_maps",
    "econ_advantage_rate_prev_maps",
    "avg_equipment_delta_prev_maps",
]

ROLE_FEATURES = [
    "player_awp_opportunity_share_prev_maps",
    "player_awp_kill_share_prev_maps",
]

ALL_FEATURES = SKILL_FEATURES + ECONOMY_FEATURES + ROLE_FEATURES

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3) Validate Feature Views

# COMMAND ----------
required_views = [
    "gold_sniper_recent_form_l5_maps",
    "gold_sniper_team_economy_prev_maps",
    "gold_sniper_role_share_prev_maps",
    "gold_sniper_map_specific_form_prev_maps",
]

existing = {r.viewName for r in spark.sql(f"SHOW VIEWS IN {FEATURE_NAMESPACE}").collect()}
missing = [v for v in required_views if v not in existing]

if missing:
    raise ValueError(
        f"Missing views in {FEATURE_NAMESPACE}: {', '.join(missing)}\n"
        "Create them first, then rerun this notebook."
    )

print(f"All required views are available in {FEATURE_NAMESPACE}.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4) Build Modeling Dataset (next-map label)

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW sniper_model_dataset_v1 AS
WITH base AS (
  SELECT
    ms.match_id,
    ms.map_partition,
    ms.match_datetime,
    ms.match_date,
    ms.map_name,
    ms.player_steam_id,
    ms.player_name,

    -- Skill / map-fit
    rf.recent_awp_kills_per_opportunity_prev_maps,
    ms.player_awp_kpo_same_map_prev_maps,
    ms.effective_map_specific_awp_kpo_prev_maps,
    ms.global_awp_kpo_prev_maps,

    -- Economy context
    te.own_full_buy_rate_prev_maps,
    te.enemy_full_buy_rate_prev_maps,
    te.econ_advantage_rate_prev_maps,
    te.avg_equipment_delta_prev_maps,

    -- Role share
    rs.player_awp_opportunity_share_prev_maps,
    rs.player_awp_kill_share_prev_maps,

    -- Current-map realized values for next-map label creation
    ms.awp_kills_map AS current_map_awp_kills,
    ms.awp_opportunity_rounds_map AS current_map_awp_opportunities

  FROM {FEATURE_NAMESPACE}.gold_sniper_map_specific_form_prev_maps ms
  INNER JOIN {FEATURE_NAMESPACE}.gold_sniper_recent_form_l5_maps rf
    ON ms.match_id = rf.match_id
   AND ms.map_partition = rf.map_partition
   AND ms.player_steam_id = rf.player_steam_id
  INNER JOIN {FEATURE_NAMESPACE}.gold_sniper_team_economy_prev_maps te
    ON ms.match_id = te.match_id
   AND ms.map_partition = te.map_partition
   AND ms.player_steam_id = te.player_steam_id
  INNER JOIN {FEATURE_NAMESPACE}.gold_sniper_role_share_prev_maps rs
    ON ms.match_id = rs.match_id
   AND ms.map_partition = rs.map_partition
   AND ms.player_steam_id = rs.player_steam_id
),
labeled AS (
  SELECT
    b.*,
    LEAD(b.current_map_awp_kills, 1) OVER (
      PARTITION BY b.player_steam_id
      ORDER BY b.match_datetime, b.match_id, b.map_partition
    ) AS next_map_awp_kills,
    LEAD(b.current_map_awp_opportunities, 1) OVER (
      PARTITION BY b.player_steam_id
      ORDER BY b.match_datetime, b.match_id, b.map_partition
    ) AS next_map_awp_opportunities
  FROM base b
)
SELECT
  *,
  CASE
    WHEN next_map_awp_opportunities > 0
      THEN CAST(next_map_awp_kills AS DOUBLE) / CAST(next_map_awp_opportunities AS DOUBLE)
    ELSE 0.0
  END AS next_map_awp_kpo
FROM labeled
WHERE next_map_awp_kills IS NOT NULL
""")

spark.sql("SELECT COUNT(*) AS n_rows FROM sniper_model_dataset_v1").show()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5) Pull to pandas + Time Split

# COMMAND ----------
sdf = spark.table("sniper_model_dataset_v1")
row_count = sdf.count()

if row_count > MAX_ROWS_FOR_PANDAS:
    frac = MAX_ROWS_FOR_PANDAS / float(row_count)
    sdf = sdf.sample(withReplacement=False, fraction=frac, seed=RANDOM_SEED)

pdf = sdf.select(
    "match_datetime",
    "player_steam_id",
    *ALL_FEATURES,
    "next_map_awp_kills",
    "next_map_awp_kpo",
).toPandas()

pdf["match_datetime"] = pd.to_datetime(pdf["match_datetime"])
pdf = pdf.dropna(subset=ALL_FEATURES + ["next_map_awp_kills"]).copy()
pdf = pdf.sort_values("match_datetime")

cutoff = pdf["match_datetime"].quantile(TRAIN_QUANTILE)
train = pdf[pdf["match_datetime"] <= cutoff].copy()
valid = pdf[pdf["match_datetime"] > cutoff].copy()

print(f"Total rows: {len(pdf):,}")
print(f"Train rows: {len(train):,}")
print(f"Valid rows: {len(valid):,}")
print(f"Cutoff timestamp (q={TRAIN_QUANTILE}): {cutoff}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6) Fit Poisson and Negative Binomial

# COMMAND ----------
X_train = train[ALL_FEATURES].astype(float)
X_valid = valid[ALL_FEATURES].astype(float)
y_train = train["next_map_awp_kills"].astype(float)
y_valid = valid["next_map_awp_kills"].astype(float)

scaler = StandardScaler()
X_train_scaled = scaler.fit_transform(X_train)
X_valid_scaled = scaler.transform(X_valid)

X_train_sm = sm.add_constant(X_train_scaled, has_constant="add")
X_valid_sm = sm.add_constant(X_valid_scaled, has_constant="add")

poisson_model = sm.GLM(y_train, X_train_sm, family=sm.families.Poisson()).fit()
poisson_pred = np.clip(poisson_model.predict(X_valid_sm), 0, None)

# NB can fail under severe collinearity; keep graceful fallback.
try:
    nb_model = sm.NegativeBinomial(y_train, X_train_sm).fit(disp=False)
    nb_pred = np.clip(nb_model.predict(X_valid_sm), 0, None)
    nb_fit_ok = True
except Exception as e:
    print(f"Negative Binomial fit failed: {e}")
    nb_model = None
    nb_pred = None
    nb_fit_ok = False

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7) Metrics

# COMMAND ----------
def eval_count_model(y_true, y_pred, name):
    rmse = mean_squared_error(y_true, y_pred, squared=False)
    mae = mean_absolute_error(y_true, y_pred)
    mpd = mean_poisson_deviance(np.maximum(y_true, 1e-9), np.maximum(y_pred, 1e-9))
    return pd.DataFrame([
        {"model": name, "rmse": rmse, "mae": mae, "mean_poisson_deviance": mpd}
    ])

metrics = [eval_count_model(y_valid.values, poisson_pred, "Poisson")]
if nb_fit_ok:
    metrics.append(eval_count_model(y_valid.values, nb_pred, "NegativeBinomial"))

metrics_df = pd.concat(metrics, ignore_index=True)
print("Validation metrics")
display(metrics_df)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8) Feature Importance (standardized coefficients)

# COMMAND ----------
def coef_importance(result, feature_names, model_name):
    params = result.params
    pvals = result.pvalues
    rows = []
    for i, fname in enumerate(feature_names, start=1):
        beta = float(params[i])
        rows.append({
            "model": model_name,
            "feature": fname,
            "beta_std": beta,
            "abs_beta_std": abs(beta),
            "irr_exp_beta": float(np.exp(beta)),
            "p_value": float(pvals[i]) if len(pvals) > i else np.nan,
        })
    return pd.DataFrame(rows).sort_values("abs_beta_std", ascending=False)

importance_frames = [coef_importance(poisson_model, ALL_FEATURES, "Poisson")]
if nb_fit_ok:
    importance_frames.append(coef_importance(nb_model, ALL_FEATURES, "NegativeBinomial"))

all_imp = pd.concat(importance_frames, ignore_index=True)
print("Top features by |standardized coefficient|")
display(all_imp)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9) Group-level importance (Skill vs Economy vs Role)

# COMMAND ----------
feature_group = {}
for f in SKILL_FEATURES:
    feature_group[f] = "skill"
for f in ECONOMY_FEATURES:
    feature_group[f] = "economy"
for f in ROLE_FEATURES:
    feature_group[f] = "role"

group_imp = (
    all_imp
    .assign(group=lambda d: d["feature"].map(feature_group))
    .groupby(["model", "group"], as_index=False)["abs_beta_std"]
    .sum()
    .sort_values(["model", "abs_beta_std"], ascending=[True, False])
)

print("Importance by feature group")
display(group_imp)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 10) Notes
# MAGIC - This is the simple interpretable baseline.
# MAGIC - Keep time split (no random split) to reduce leakage risk.
# MAGIC - Next step for robustness: tree model + permutation importance/SHAP.
