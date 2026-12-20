# Generated Model Artifacts

This directory is reserved for local or CI-generated model outputs.

Production inference resolves active v2 models from the MLflow registry. Do not
commit `.joblib` model binaries, generated `training_report.json` files, or
metadata sidecars here. Use `MAP_MODEL_REPORT_PATH` and the explicit local model
path overrides only for debug or test-only artifact runs.

Historical legacy metadata retained during the v2 cutover lives under
`map_prediction_model/reports/archive/legacy_retired_artifacts_2026_05_21/`.
