# Image of the match predictions API. Build context: the repository root; Dockerfile.dockerignore next to this file limits the context to the two source trees below.
# The image holds no configuration: mount the directory with match_predictions_api.yaml and name it in
# CS_PLATFORM_CONFIG_DIR (compose.yaml does both).
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY ml/match_predictions_api/requirements.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt
# cs_platform_common is used for its redaction helpers only (stdlib-only modules); it is copied, not installed.
COPY common/src/cs_platform_common /app/cs_platform_common
COPY ml/match_predictions_api /app/match_predictions_api
WORKDIR /app
USER 65534:65534
ENTRYPOINT ["python", "-m", "match_predictions_api"]
