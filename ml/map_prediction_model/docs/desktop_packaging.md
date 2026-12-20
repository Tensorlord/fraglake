# Desktop Packaging MVP

Build the Windows desktop app from `map_prediction_model` with:

```powershell
python -m pip install -r .\map_prediction_model\requirements.txt
python .\map_prediction_model\scripts\validate_runtime_dependencies.py --requirements .\map_prediction_model\requirements.txt --profile desktop-runtime
python .\map_prediction_model\scripts\build_desktop_package.py --version 0.1.0
```

The same requirements install is required for source launches because the desktop entrypoint imports PySide6 directly:

```powershell
python -m pip install -r .\map_prediction_model\requirements.txt
python .\map_prediction_model\scripts\validate_runtime_dependencies.py --requirements .\map_prediction_model\requirements.txt --profile desktop-runtime
python -m map_prediction_model.desktop_app.main --check-config --config .\map_prediction_model\docs\desktop_app.config.example.json
```

The script writes a PyInstaller onedir package to `dist\desktop\CSMapPredictor` and fails the build if any `.joblib` model artifact is copied into the package. The normal model source remains the MLflow Production registry exposed through the v2 inference service.

Runtime configuration is external JSON. The packaged app requires one of these locations:

- `CS_MAP_PREDICTOR_CONFIG` pointing at a JSON file
- `desktop_app.config.json` beside `CSMapPredictor.exe`
- `config\desktop_app.config.json` beside `CSMapPredictor.exe`
- `%APPDATA%\CSMapPredictor\desktop_app.config.json`

Minimal example:

See `docs/desktop_app.config.example.json`.

Operators can override the service endpoint without rebuilding by setting `CS_MAP_PREDICTOR_SERVICE_URL`. Existing service env vars such as `MAP_MODEL_MLFLOW_TRACKING_URI`, `MAP_MODEL_MLFLOW_REGISTRY_URI`, `MAP_MODEL_REGISTRY_STAGE`, and `MAP_MODEL_INFER_DB_URL` also override the JSON file at launch.

For local pre-promotion smoke against the current v2 release candidates, pin the Staging registry references explicitly:

```powershell
$env:MAP_MODEL_MLFLOW_TRACKING_URI = "<remote MLflow server URL>"
$env:MAP_MODEL_MLFLOW_REGISTRY_URI = "<remote MLflow server URL>"
$env:MAP_MODEL_REGISTRY_STAGE = "Staging"
$env:MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_UNORDERED_V2 = "4"
$env:MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_ORDERED_V2 = "2"
$env:MAP_MODEL_REGISTRY_VERSION_LEFTOVER_V2 = "3"
$env:MAP_MODEL_INFER_DB_URL = "postgresql+psycopg2://map_model_infer_ro:<secret>@<host>:5432/<db>"
$env:MAP_MODEL_INFER_DB_ROLE = "map_model_infer_ro"
```

After manual Production promotion, remove the Staging pins and return to `MAP_MODEL_REGISTRY_STAGE=Production`.
When running with `MAP_MODEL_INFERENCE_MODEL_SOURCE=registry`, the service does not require a generated local
`artifacts\training_report.json` for active v2 predictions. It resolves the pinned/Production MLflow model version and
downloads `reports/training_report.json` from that model version's run for feature and preprocessing contract checks.

Local artifact mode is not exposed in the UI. It is debug-only and requires both `"allow_local_artifacts_debug": true` in the config and `CS_MAP_PREDICTOR_ENABLE_LOCAL_ARTIFACTS_DEBUG=1` in the environment.

Packaged-app smoke checklist:

```powershell
.\dist\desktop\CSMapPredictor\CSMapPredictor.exe --check-config --config .\desktop_app.config.json
.\dist\desktop\CSMapPredictor\CSMapPredictor.exe
```

- Launch: start `CSMapPredictor.exe` from the package and confirm the window opens without a console traceback.
- Config load: run `--check-config --config .\desktop_app.config.json` and confirm it prints `config=`, `service_base_url=`, `registry_stage=Production`, and build metadata.
- Sample prediction: with the configured v2 inference service available, run one prediction for each desktop mode: `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`; confirm results populate the table and model metadata shows the MLflow registry source/version.
- Error display: point `CS_MAP_PREDICTOR_SERVICE_URL` at an unavailable local port, launch the app, run a sample prediction, and confirm the inline error area shows a user-facing service/configuration message without a stack trace.
- V2-only controls: confirm the Mode selector contains exactly `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`.

Running with no config in packaged mode exits with a first-run configuration error that names the supported config locations. The app support panel shows package version, commit, build time, config path, and active service URL.
