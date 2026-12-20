FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY ml/map_prediction_model/requirements.txt /app/requirements.txt
RUN pip install --upgrade pip && pip install -r /app/requirements.txt

COPY common/ /tmp/cs-platform-common/
RUN pip install /tmp/cs-platform-common && rm -rf /tmp/cs-platform-common

COPY ml/map_prediction_model/ /app/
# retrain_job.py derives REPO_ROOT = <script>/../.. (expects <repo>/map_prediction_model/
# scripts/retrain_job.py). The image flattens map_prediction_model/ -> /app, so REPO_ROOT
# resolves to "/" and its "map_prediction_model/..." and "/map_prediction_model/reports/..."
# paths break. This symlink makes them resolve back to /app (incl. the mounted reports dir).
RUN ln -s /app /map_prediction_model
RUN python /app/scripts/validate_runtime_dependencies.py --requirements /app/requirements.txt --profile registry-runtime

EXPOSE 8080

CMD ["uvicorn", "service_app:app", "--host", "0.0.0.0", "--port", "8080"]
