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
# gold/tests/test_sniper_parity_validation.py).
#
# Kept in-place as historical/reference documentation of the sniper
# Negative Binomial training approach against
# `main.experiments_s3a.sniper_model_dataset_v2`. Do not attempt to run this
# as a live job; do not treat its presence as evidence of a live Databricks
# consumer.
# ============================================================================

# MAGIC %md
# MAGIC # Sniper Next-Map Kills - Negative Binomial (v2 dataset)
# MAGIC
# MAGIC Trains a Negative Binomial regression model on:
# MAGIC - `main.experiments_s3a.sniper_model_dataset_v2`
# MAGIC
# MAGIC Target:
# MAGIC - `next_map_awp_kills`
# MAGIC
# MAGIC Exposure (offset):
# MAGIC - `expected_next_map_awp_opportunities`

# COMMAND ----------
# MAGIC %pip install -q statsmodels==0.14.6 scikit-learn==1.7.2 joblib==1.5.1

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1) Setup

# COMMAND ----------
import json
import os

import joblib
import numpy as np
import pandas as pd
import statsmodels.api as sm
from sklearn.metrics import mean_absolute_error, mean_squared_error, mean_poisson_deviance
from sklearn.preprocessing import StandardScaler

SOURCE_TABLE = "main.experiments_s3a.sniper_model_dataset_v2"
TIME_COL = "match_datetime"
TARGET_COL = "next_map_awp_kills"
EXPOSURE_COL = "expected_next_map_awp_opportunities"

TRAIN_QUANTILE = 0.8
MAX_ROWS_FOR_PANDAS = 300000
RANDOM_SEED = 42
MIN_EXPOSURE = 1e-6

MODEL_DIR = "/dbfs/FileStore/models/sniper_nb_v2"

FEATURE_COLS = [
    "recent_awp_kills_per_opportunity_prev_maps",
    "player_awp_kpo_same_map_prev_maps",
    "effective_map_specific_awp_kpo_prev_maps",
    "global_awp_kpo_prev_maps",
    "own_full_buy_rate_prev_maps",
    "enemy_full_buy_rate_prev_maps",
    "econ_advantage_rate_prev_maps",
    "avg_equipment_delta_prev_maps",
    "player_awp_opportunity_share_prev_maps",
    "player_awp_kill_share_prev_maps",
    "player_baseline_kpo_prior",
    "player_same_map_baseline_kpo_prior",
]

PREDICTION_REQUIRED_COLUMNS = FEATURE_COLS + [EXPOSURE_COL]

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2) Validate Source Table and Columns

# COMMAND ----------
if not spark.catalog.tableExists(SOURCE_TABLE):
    raise ValueError(
        f"Missing source table: {SOURCE_TABLE}. Build it first via sniper_model_dataset_v2.sql."
    )

table_cols = set(spark.table(SOURCE_TABLE).columns)
required_cols = set([TIME_COL, TARGET_COL, EXPOSURE_COL] + FEATURE_COLS)
missing = sorted(required_cols - table_cols)
if missing:
    raise ValueError(
        "Missing required columns in source table:\n"
        + "\n".join(missing)
    )

print("Source table and required columns are available.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3) Load Data + Time Split

# COMMAND ----------
sdf = spark.table(SOURCE_TABLE).select(
    "match_id",
    "map_partition",
    "player_steam_id",
    TIME_COL,
    TARGET_COL,
    EXPOSURE_COL,
    *FEATURE_COLS,
)

row_count = sdf.count()
if row_count > MAX_ROWS_FOR_PANDAS:
    frac = MAX_ROWS_FOR_PANDAS / float(row_count)
    sdf = sdf.sample(withReplacement=False, fraction=frac, seed=RANDOM_SEED)

pdf = sdf.toPandas()
pdf[TIME_COL] = pd.to_datetime(pdf[TIME_COL])

pdf = pdf.dropna(subset=[TIME_COL, TARGET_COL, EXPOSURE_COL] + FEATURE_COLS).copy()
pdf[EXPOSURE_COL] = np.maximum(pdf[EXPOSURE_COL].astype(float), MIN_EXPOSURE)
pdf[TARGET_COL] = pdf[TARGET_COL].astype(float)
pdf = pdf.sort_values(TIME_COL).reset_index(drop=True)

cutoff = pdf[TIME_COL].quantile(TRAIN_QUANTILE)
train = pdf[pdf[TIME_COL] <= cutoff].copy()
valid = pdf[pdf[TIME_COL] > cutoff].copy()

print(f"Total rows: {len(pdf):,}")
print(f"Train rows: {len(train):,}")
print(f"Valid rows: {len(valid):,}")
print(f"Cutoff timestamp (q={TRAIN_QUANTILE}): {cutoff}")

if len(train) < 100 or len(valid) < 50:
    raise ValueError("Too few rows after filtering/split. Check source dataset volume.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4) Fit Negative Binomial (NB2 with offset)

# COMMAND ----------
X_train = train[FEATURE_COLS].astype(float)
X_valid = valid[FEATURE_COLS].astype(float)
y_train = train[TARGET_COL].astype(float).values
y_valid = valid[TARGET_COL].astype(float).values

exposure_train = train[EXPOSURE_COL].astype(float).values
exposure_valid = valid[EXPOSURE_COL].astype(float).values
offset_train = np.log(np.maximum(exposure_train, MIN_EXPOSURE))
offset_valid = np.log(np.maximum(exposure_valid, MIN_EXPOSURE))

scaler = StandardScaler()
X_train_scaled = scaler.fit_transform(X_train)
X_valid_scaled = scaler.transform(X_valid)

X_train_sm = sm.add_constant(X_train_scaled, has_constant="add")
X_valid_sm = sm.add_constant(X_valid_scaled, has_constant="add")

nb_fit_status = "nb2_discrete"
try:
    nb_model = sm.NegativeBinomial(
        y_train,
        X_train_sm,
        loglike_method="nb2",
        offset=offset_train,
    ).fit(disp=False, maxiter=300)
    valid_pred = np.clip(nb_model.predict(X_valid_sm, offset=offset_valid), 0, None)
except Exception as err:
    nb_fit_status = f"glm_nb_fallback ({type(err).__name__})"
    mean_y = float(np.mean(y_train))
    var_y = float(np.var(y_train, ddof=1))
    alpha_mom = max((var_y - mean_y) / max(mean_y ** 2, 1e-9), 1e-6)
    nb_model = sm.GLM(
        y_train,
        X_train_sm,
        family=sm.families.NegativeBinomial(alpha=alpha_mom),
        offset=offset_train,
    ).fit()
    valid_pred = np.clip(nb_model.predict(X_valid_sm, offset=offset_valid), 0, None)

print(f"NB fit status: {nb_fit_status}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5) Validation Metrics

# COMMAND ----------
rmse = mean_squared_error(y_valid, valid_pred, squared=False)
mae = mean_absolute_error(y_valid, valid_pred)
mpd = mean_poisson_deviance(np.maximum(y_valid, 1e-9), np.maximum(valid_pred, 1e-9))

metrics_df = pd.DataFrame([
    {
        "model": "NegativeBinomial_v2",
        "fit_status": nb_fit_status,
        "rows_train": len(train),
        "rows_valid": len(valid),
        "rmse": rmse,
        "mae": mae,
        "mean_poisson_deviance": mpd,
        "actual_mean_valid": float(np.mean(y_valid)),
        "pred_mean_valid": float(np.mean(valid_pred)),
    }
])

display(metrics_df)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6) Coefficients (standardized features)

# COMMAND ----------
params = nb_model.params
pvals = getattr(nb_model, "pvalues", None)

coef_rows = []
for i, f in enumerate(FEATURE_COLS, start=1):
    beta = float(params[i])
    coef_rows.append(
        {
            "feature": f,
            "beta_std": beta,
            "abs_beta_std": abs(beta),
            "irr_exp_beta": float(np.exp(beta)),
            "p_value": float(pvals[i]) if pvals is not None and len(pvals) > i else np.nan,
        }
    )

coef_df = pd.DataFrame(coef_rows).sort_values("abs_beta_std", ascending=False)
display(coef_df)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7) Save Model Artifacts

# COMMAND ----------
os.makedirs(MODEL_DIR, exist_ok=True)

joblib.dump(scaler, os.path.join(MODEL_DIR, "feature_scaler.joblib"))
joblib.dump(nb_model, os.path.join(MODEL_DIR, "negative_binomial_model.joblib"))

metadata = {
    "source_table": SOURCE_TABLE,
    "target_col": TARGET_COL,
    "exposure_col": EXPOSURE_COL,
    "time_col": TIME_COL,
    "feature_cols": FEATURE_COLS,
    "prediction_required_columns": PREDICTION_REQUIRED_COLUMNS,
    "train_quantile": TRAIN_QUANTILE,
    "fit_status": nb_fit_status,
    "rows_total": int(len(pdf)),
    "rows_train": int(len(train)),
    "rows_valid": int(len(valid)),
}

with open(os.path.join(MODEL_DIR, "metadata.json"), "w", encoding="utf-8") as f:
    json.dump(metadata, f, indent=2)

print(f"Saved artifacts to: {MODEL_DIR}")
print(json.dumps(metadata, indent=2))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8) Prediction Contract (Required Input Data)

# COMMAND ----------
prediction_contract_df = pd.DataFrame(
    [{"required_column": c} for c in PREDICTION_REQUIRED_COLUMNS]
)
display(prediction_contract_df)

print("Prediction requirements:")
print("- Provide all columns above.")
print(f"- `{EXPOSURE_COL}` must be > 0 (will be clipped at {MIN_EXPOSURE} minimum).")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9) Reusable Scoring Function

# COMMAND ----------
def score_new_data(input_pdf: pd.DataFrame) -> pd.DataFrame:
    missing_cols = [c for c in PREDICTION_REQUIRED_COLUMNS if c not in input_pdf.columns]
    if missing_cols:
        raise ValueError(f"Missing required columns for prediction: {missing_cols}")

    work = input_pdf.copy()
    work[EXPOSURE_COL] = np.maximum(work[EXPOSURE_COL].astype(float), MIN_EXPOSURE)
    X = work[FEATURE_COLS].astype(float)
    X_scaled = scaler.transform(X)
    X_sm = sm.add_constant(X_scaled, has_constant="add")
    offsets = np.log(work[EXPOSURE_COL].values)

    pred_kills = np.clip(nb_model.predict(X_sm, offset=offsets), 0, None)
    pred_kpo = pred_kills / np.maximum(work[EXPOSURE_COL].values, MIN_EXPOSURE)

    out = work.copy()
    out["pred_next_map_awp_kills"] = pred_kills
    out["pred_next_map_awp_kpo"] = pred_kpo
    return out

# Example scoring on a small sample from source table
sample_input = (
    spark.table(SOURCE_TABLE)
    .select(*PREDICTION_REQUIRED_COLUMNS)
    .limit(5)
    .toPandas()
)

sample_scored = score_new_data(sample_input)
display(sample_scored)
