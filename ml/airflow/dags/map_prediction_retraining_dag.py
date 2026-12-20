"""Map-prediction v2 retraining DAG (Airflow 3.0.2).

Replaces the retired GitHub Actions workflow
``.github/workflows/map_prediction_retraining.yml``.

Design (see ``airflow/README.md`` and the epic plan):

* The retrain runs inside a CS_ML container (image ``cs-map-prediction:latest``
  built from ``map_prediction_model/Dockerfile``) via ``DockerOperator``. The
  pinned scientific stack (numpy 2.4.4 / scikit-learn 1.5.2 / mlflow 3.10.1 /
  xgboost / catboost) MUST NOT run in the Airflow worker python, so the worker
  only orchestrates, reads JSON, and mirrors reports.
* The container joins the shared ``esports_default`` docker network and reaches
  Postgres / MLflow by IN-NETWORK service names (NOT localhost). The default MLflow is
  the compose ``mlflow`` service (artifacts proxied by the server, no object store).
* Endpoints and secrets are sourced from Airflow Variables / Connections at
  parse/runtime; nothing is hardcoded. The durable report mirror writes to the OVH
  lake bucket through ``cs_platform_common.lake_access`` (``OVH_S3_*`` environment of
  the worker), not through an Airflow connection.
* Promotion is double-gated (``promote_command_allowed`` from the release bundle
  AND the operator-supplied ``confirm_promote`` param). Scheduled runs leave
  ``confirm_promote=False`` and therefore never auto-promote.

Inside the container the image lays the project out at ``/app`` (the Dockerfile
does ``COPY map_prediction_model/ /app/``), so paths are ``/app/scripts/...``,
``/app/config/...`` and ``/app/reports/...`` (NOT ``/app/map_prediction_model/...``).
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.trigger_rule import TriggerRule
from docker.types import Mount

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Static contract
# --------------------------------------------------------------------------- #
DAG_ID = "map_prediction_retraining"
SCHEDULE = "0 8 * * 1"  # Mondays 08:00 UTC.
IMAGE = "cs-map-prediction:latest"

ALL_V2 = "all_v2"
V2_TARGETS = ("team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2")
TARGET_CHOICES = [ALL_V2, *V2_TARGETS]
TRIGGER_REASONS = ["scheduled", "backfill", "map_pool_change", "incident"]

# In-container project layout (Dockerfile COPYs map_prediction_model/ -> /app).
CONTAINER_APP_DIR = "/app"
CONTAINER_REPORTS_DIR = f"{CONTAINER_APP_DIR}/reports"
CONFIG_PATH = f"{CONTAINER_APP_DIR}/config/retraining.yaml"
MLFLOW_CONFIG_PATH = f"{CONTAINER_APP_DIR}/config/mlflow.yaml"
# retrain_job.py was split into a scripts/retrain_job/ package (a
# module directory can't coexist with a same-named .py file), so the
# retrain container invokes it as `python -m scripts.retrain_job` (see the
# `retrain` DockerOperator's `command` below) with working_dir=/app instead
# of a file path.
RETRAIN_MODULE = "scripts.retrain_job"
VALIDATE_SCRIPT = f"{CONTAINER_APP_DIR}/scripts/validate_runtime_dependencies.py"
PROMOTE_SCRIPT = f"{CONTAINER_APP_DIR}/scripts/promote_v2_model.py"
REQUIREMENTS_PATH = f"{CONTAINER_APP_DIR}/requirements.txt"


# --------------------------------------------------------------------------- #
# Runtime config resolution (NO parse-time Airflow metadata-DB access)
# --------------------------------------------------------------------------- #
# Airflow warns against top-level ``Variable.get()`` because the @dag body runs
# at every dag-processor parse, firing a metadata-DB query per Variable even
# when the DAG never runs. We avoid that two ways:
#
#  * Container ENV values are passed as Jinja ``{{ var.value.<name> }}``
#    templates. ``environment`` IS in ``DockerOperator.template_fields``
#    (providers-docker 4.4.0 in cs-map-prediction:latest), so Airflow renders
#    them at RUNTIME -- no Variable.get at parse, and secrets (DB URL / AWS
#    keys) are never materialized into the parsed DAG (mask-eligible).
#  * The two non-templated DockerOperator fields that need deploy-time infra
#    values (``network_mode`` and the bind-mount source) are resolved from
#    process ENV with safe defaults. ENV reads are plain ``os.environ`` lookups,
#    NOT metadata-DB queries, so they don't trip the top-level-Variable warning
#    and a bare parse with no Variables/connections set still succeeds.
#
# No ``Variable.get()`` runs anywhere in this module: the Variables are read only
# through the runtime Jinja templates above, and ``publish_reports`` (an @task)
# reads the OVH lake settings from the worker environment at runtime.

# Jinja default applied when the matching Airflow Variable is unset. No server by
# that name runs (the local compose service was removed): set the
# Variables to the remote MLflow server.
_DEFAULT_MLFLOW_URI = "http://mlflow:5000"

# Key prefix of the report mirror inside the OVH lake bucket (the bucket itself
# comes from OVH_S3_BUCKET through lake_access).
REPORT_MIRROR_PREFIX = "map_prediction/retraining_runs"


def _jinja_var(name: str, default: str = "") -> str:
    """Build a Jinja expression resolving an Airflow Variable at RUNTIME.

    Rendered by DockerOperator's templated ``environment`` field; no
    Variable.get runs at parse. ``default`` is applied when the Variable is
    unset so a fresh deploy still produces in-network endpoints.
    """
    safe_default = default.replace("'", "\\'")
    return f"{{{{ var.value.get('{name}', '{safe_default}') }}}}"


def _docker_network() -> str:
    """Docker network for the task containers (deploy-time ENV, no DB query)."""
    return os.environ.get("MAP_RETRAIN_DOCKER_NETWORK", "esports_default")


def _docker_url() -> str:
    """Local Docker daemon socket the DockerOperator talks to (the worker mounts
    /var/run/docker.sock). Overridable via ENV; default matches the operator's."""
    return os.environ.get("MAP_RETRAIN_DOCKER_URL", "unix://var/run/docker.sock")


def _reports_host_path() -> str:
    """Absolute host path the docker daemon binds for the reports volume.

    The daemon resolves bind sources on the host (on Docker Desktop for Windows
    that is a Windows path such as ``C:/path/to/reports``; a WSL-style
    ``/mnt/<drive>/...`` source does NOT exist for that daemon). Must match the
    same host dir the worker mounts at ``/opt/airflow/csml-reports`` so the
    retrain container and the worker @tasks see the same files. Forward slashes
    are accepted. Required: set ``MAP_RETRAIN_REPORTS_HOST_PATH``; there is no
    default, and DAG parsing fails loudly without it.
    """
    value = os.environ.get("MAP_RETRAIN_REPORTS_HOST_PATH", "").strip()
    if not value:
        raise RuntimeError(
            "MAP_RETRAIN_REPORTS_HOST_PATH is not set: set it to the host directory "
            "the docker daemon binds as the retrain reports volume (see ml/airflow/README.md)."
        )
    return value


def _retrain_environment() -> Dict[str, str]:
    """Templated environment for the retrain/validate/promote containers.

    Every value is a Jinja ``{{ var.value.* }}`` expression rendered at RUNTIME
    by the templated ``environment`` field -- nothing is resolved at parse, and
    secrets are not materialized into the parsed DAG. In-network service names
    (NOT localhost) are the defaults; secrets default to empty.
    """
    return {
        # Training DB (Postgres reachable in-network as esports-postgres-1).
        "MAP_MODEL_TRAIN_DB_URL": _jinja_var("map_model_train_db_url", ""),
        "MAP_MODEL_TRAIN_DB_ROLE": _jinja_var("map_model_train_db_role", "map_model_train_rw"),
        "MAP_MODEL_ALLOW_LEGACY_DB_ENV": "false",
        # MLflow tracking + registry: the remote server the Variables name. The server proxies
        # artifacts, so no S3 endpoint or AWS key reaches the container.
        "MAP_MODEL_MLFLOW_TRACKING_URI": _jinja_var("map_model_mlflow_tracking_uri", _DEFAULT_MLFLOW_URI),
        "MAP_MODEL_MLFLOW_REGISTRY_URI": _jinja_var("map_model_mlflow_registry_uri", _DEFAULT_MLFLOW_URI),
    }


def _docker_kwargs(environment: Dict[str, str], *, with_reports_mount: bool) -> Dict[str, Any]:
    """Shared DockerOperator kwargs (Airflow 3.0.2 / providers-docker)."""
    kwargs: Dict[str, Any] = {
        "image": IMAGE,
        # Talk to the local daemon via the mounted socket. NOT docker_conn_id:
        # providers-docker treats docker_conn_id as a REGISTRY login, and
        # docker_default is a daemon-socket conn with no username -> it raises
        # "No Docker Registry username provided". The image is local, so no
        # registry auth is needed.
        "docker_url": _docker_url(),
        "network_mode": _docker_network(),
        "auto_remove": "success",  # providers-docker>=3 uses a str enum, not bool
        "mount_tmp_dir": False,
        "environment": environment,  # templated -> Jinja var.value rendered at runtime
        "working_dir": CONTAINER_APP_DIR,
        "retrieve_output": False,
        "tty": False,
    }
    if with_reports_mount:
        kwargs["mounts"] = [
            Mount(
                source=_reports_host_path(),
                target=CONTAINER_REPORTS_DIR,
                type="bind",
                read_only=False,
            )
        ]
    return kwargs


# --------------------------------------------------------------------------- #
# Helpers shared by the worker-side @task functions
# --------------------------------------------------------------------------- #
def _resolved_targets(target: str) -> List[str]:
    return list(V2_TARGETS) if target == ALL_V2 else [target]


def _host_reports_dir() -> str:
    return _reports_host_path()


# --------------------------------------------------------------------------- #
# DAG
# --------------------------------------------------------------------------- #
@dag(
    dag_id=DAG_ID,
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    # Slightly above the 3h per-task execution_timeout so a stuck/queued run
    # can't linger indefinitely; the whole dag_run is bounded.
    dagrun_timeout=timedelta(hours=4),
    start_date=datetime(2026, 6, 1, tzinfo=timezone.utc),
    tags=["map_prediction", "retraining", "mlflow", "v2"],
    default_args={
        "owner": "map_prediction",
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(hours=3),
    },
    doc_md=__doc__,
    params={
        "target": Param(
            ALL_V2,
            type="string",
            enum=TARGET_CHOICES,
            title="V2 retraining target",
            description="all_v2 runs all three targets; a single target runs just that one.",
        ),
        "trigger_reason": Param(
            "scheduled",
            type="string",
            enum=TRIGGER_REASONS,
            title="Trigger reason",
            description="scheduled for the weekly cron; backfill/map_pool_change/incident for manual ops.",
        ),
        "backfill_window_start_utc": Param(
            "",
            type="string",
            title="Backfill window start (UTC ISO-8601)",
            description="Optional, e.g. 2026-05-01T00:00:00Z. If set, end is required too.",
        ),
        "backfill_window_end_utc": Param(
            "",
            type="string",
            title="Backfill window end (UTC ISO-8601)",
            description="Optional, e.g. 2026-05-08T00:00:00Z. If set, start is required too.",
        ),
        "map_pool_change_id": Param(
            "",
            type="string",
            title="Map-pool change id",
            description="Optional reference for trigger_reason=map_pool_change.",
        ),
        "incident_id": Param(
            "",
            type="string",
            title="Incident id",
            description="Optional reference for trigger_reason=incident.",
        ),
        "operator_note": Param(
            "",
            type="string",
            title="Operator note",
            description="Optional short note recorded with the run metadata / MLflow tags.",
        ),
        "confirm_promote": Param(
            False,
            type="boolean",
            title="Confirm promote",
            description=(
                "Second gate for promotion. Even when the run is promotable "
                "(promote_command_allowed=true), promotion only runs when this "
                "is true AND target is a single v2 target. Scheduled runs leave "
                "this false (never auto-promote)."
            ),
        ),
    },
)
def map_prediction_retraining():
    # 1) validate_deps -------------------------------------------------------- #
    validate_deps = DockerOperator(
        task_id="validate_deps",
        command=[
            "python",
            VALIDATE_SCRIPT,
            "--requirements",
            REQUIREMENTS_PATH,
            "--profile",
            "registry-runtime",
        ],
        **_docker_kwargs(_retrain_environment(), with_reports_mount=False),
    )

    # 2) retrain -------------------------------------------------------------- #
    # All 7 GH workflow_dispatch inputs are templated from params. Empty
    # strings are passed through; retrain_job.py normalizes empty optionals.
    retrain = DockerOperator(
        task_id="retrain",
        command=[
            "python",
            "-m",
            RETRAIN_MODULE,
            "--config",
            CONFIG_PATH,
            "--target",
            "{{ params.target }}",
            "--trigger-reason",
            "{{ params.trigger_reason }}",
            "--backfill-window-start-utc",
            "{{ params.backfill_window_start_utc }}",
            "--backfill-window-end-utc",
            "{{ params.backfill_window_end_utc }}",
            "--map-pool-change-id",
            "{{ params.map_pool_change_id }}",
            "--incident-id",
            "{{ params.incident_id }}",
            "--operator-note",
            "{{ params.operator_note }}",
        ],
        # execution_timeout comes from default_args (3h); not duplicated here.
        **_docker_kwargs(_retrain_environment(), with_reports_mount=True),
    )

    # 3) parse_handoff -------------------------------------------------------- #
    @task(task_id="parse_handoff")
    def parse_handoff(params: Dict[str, Any]) -> Dict[str, Any]:
        """Read each target's report_bundle.json and extract the handoff.

        Pure-python; runs in the worker. Reads off the mounted reports volume
        at the WORKER-visible path (the same host dir is bound into the
        retrain container). The worker sees it via the compose reports mount
        described in airflow/README.md.
        """
        worker_reports_dir = os.environ.get(
            "MAP_RETRAIN_WORKER_REPORTS_DIR", "/opt/airflow/csml-reports"
        )
        bundle_root = PurePosixPath(worker_reports_dir) / "v2_release_bundles"
        targets = _resolved_targets(str(params["target"]))

        per_target: Dict[str, Any] = {}
        any_promotable = False
        retrain_run_id: Optional[str] = None
        for target in targets:
            bundle_path = bundle_root / target / "report_bundle.json"
            try:
                with open(bundle_path, "r", encoding="utf-8") as handle:
                    bundle = json.load(handle)
            except FileNotFoundError:
                logger.warning("No report_bundle.json for target %s at %s", target, bundle_path)
                per_target[target] = {
                    "found": False,
                    "promote_command_allowed": False,
                    "action": None,
                    "gate_decision": None,
                }
                continue

            # The retrain's OWN run_id (a top-level bundle key, == the
            # reports/retraining_runs/<run_id>/ dir name) -- distinct from the
            # Airflow dag_run id. publish_reports scopes its report mirror to
            # exactly this run so history isn't re-uploaded every week.
            bundle_run_id = bundle.get("run_id")
            if bundle_run_id and retrain_run_id is None:
                retrain_run_id = str(bundle_run_id)

            handoff = bundle.get("promotion_handoff") or {}
            summary = bundle.get("promotion_summary") or {}
            comparison = bundle.get("promotion_comparison") or {}
            promote_allowed = bool(handoff.get("promote_command_allowed"))
            any_promotable = any_promotable or promote_allowed
            entry = {
                "found": True,
                "promote_command_allowed": promote_allowed,
                "action": handoff.get("action"),
                "status": handoff.get("status"),
                "gate_decision": summary.get("gate_decision"),
                "recommendation": summary.get("recommendation"),
                "candidate_version": summary.get("candidate_registered_model_version"),
                "previous_version": comparison.get("current_production_or_baseline_version"),
                "release_bundle_container_path": (
                    f"{CONTAINER_REPORTS_DIR}/v2_release_bundles/{target}/report_bundle.json"
                ),
            }
            per_target[target] = entry
            logger.info(
                "Handoff %s: gate_decision=%s action=%s promote_command_allowed=%s",
                target,
                entry["gate_decision"],
                entry["action"],
                promote_allowed,
            )

        if retrain_run_id is None:
            logger.warning(
                "parse_handoff: no run_id found in any report_bundle.json; "
                "publish_reports will fall back to mirroring the newest run dir."
            )
        result = {
            "targets": targets,
            "per_target": per_target,
            "any_promote_command_allowed": any_promotable,
            "retrain_run_id": retrain_run_id,
        }
        return result

    handoff = parse_handoff()

    # 4) promote_gate (ShortCircuit) + promote (DockerOperator) --------------- #
    @task.short_circuit(task_id="promote_gate")
    def promote_gate(handoff_result: Dict[str, Any], params: Dict[str, Any]) -> bool:
        """Double gate: confirm_promote AND a single, promotable target.

        promote_v2_model.py promotes exactly one target, so promotion is only
        attempted for a single-target run. all_v2 runs always skip.
        """
        if not bool(params.get("confirm_promote")):
            logger.info("promote_gate: confirm_promote is false; skipping promote.")
            return False
        target = str(params["target"])
        if target == ALL_V2:
            logger.info(
                "promote_gate: target=all_v2 cannot promote (one target per "
                "promote); rerun a single target with confirm_promote to promote."
            )
            return False
        entry = (handoff_result.get("per_target") or {}).get(target) or {}
        if not entry.get("promote_command_allowed"):
            logger.info(
                "promote_gate: promote_command_allowed is false for %s "
                "(gate_decision=%s); skipping promote.",
                target,
                entry.get("gate_decision"),
            )
            return False
        if not entry.get("candidate_version") or not entry.get("previous_version"):
            logger.warning(
                "promote_gate: missing candidate/previous version for %s; skipping promote.",
                target,
            )
            return False
        logger.info("promote_gate: gate open for %s; promote will run.", target)
        return True

    gate = promote_gate(handoff)

    promote = DockerOperator(
        task_id="promote",
        command=[
            "python",
            PROMOTE_SCRIPT,
            "--mlflow-config",
            MLFLOW_CONFIG_PATH,
            "--actor",
            "airflow:{{ params.operator_note or 'map_prediction_retraining' }}",
            "promote",
            "--target",
            "{{ params.target }}",
            "--candidate-version",
            "{{ ti.xcom_pull(task_ids='parse_handoff')['per_target'][params.target]['candidate_version'] }}",
            "--previous-version",
            "{{ ti.xcom_pull(task_ids='parse_handoff')['per_target'][params.target]['previous_version'] }}",
            "--release-bundle",
            "{{ ti.xcom_pull(task_ids='parse_handoff')['per_target'][params.target]['release_bundle_container_path'] }}",
            "--approver-note",
            "Promoted via Airflow map_prediction_retraining (confirm_promote=true). {{ params.operator_note }}",
        ],
        **_docker_kwargs(_retrain_environment(), with_reports_mount=True),
    )

    # 5) publish_reports ------------------------------------------------------ #
    @task(task_id="publish_reports", trigger_rule=TriggerRule.ALL_DONE)
    def publish_reports(handoff_result: Dict[str, Any]) -> Dict[str, Any]:
        """Mirror ONLY this run's reports to the OVH lake bucket for durability.

        Scopes the upload to the retrain's own run via the run_id surfaced by
        parse_handoff (the top-level ``run_id`` of each report_bundle.json, which
        also names ``reports/retraining_runs/<run_id>/``). Uploads:

        * ``reports/retraining_runs/<run_id>/**`` (includes that run's own
          ``v2_release_bundles/``, ``model_card.md``, ``challenger_vs_prod.json``)
        * the top-level ``model_card.md`` / ``challenger_vs_prod.json`` (latest
          pointers the retrain overwrites each run)

        Uploaded to ``s3://<OVH_S3_BUCKET>/<REPORT_MIRROR_PREFIX>/<run_id>/...``
        with the client from ``cs_platform_common.lake_access``. This avoids the
        previous behaviour of re-walking the WHOLE retraining_runs/ and
        v2_release_bundles/ trees every week (unbounded O(runs^2) growth).

        Best-effort: never fails the DAG (TriggerRule.ALL_DONE).

        The lake settings are read at RUNTIME (inside the @task) from the worker's
        ``OVH_S3_*`` environment -- no parse-time access, no Airflow Variable or
        connection.
        """
        worker_reports_dir = os.environ.get(
            "MAP_RETRAIN_WORKER_REPORTS_DIR", "/opt/airflow/csml-reports"
        )

        retrain_run_id = (handoff_result or {}).get("retrain_run_id")
        runs_root = os.path.join(worker_reports_dir, "retraining_runs")

        # Resolve the run dir to mirror. Prefer the surfaced run_id; if absent
        # (e.g. no bundle written), fall back to the newest run dir so we still
        # mirror exactly ONE run rather than the whole history.
        run_dir: Optional[str] = None
        if retrain_run_id:
            candidate = os.path.join(runs_root, str(retrain_run_id))
            if os.path.isdir(candidate):
                run_dir = candidate
            else:
                logger.warning(
                    "publish_reports: run_id %s has no dir at %s; falling back to newest.",
                    retrain_run_id,
                    candidate,
                )
        if run_dir is None and os.path.isdir(runs_root):
            subdirs = [
                os.path.join(runs_root, d)
                for d in os.listdir(runs_root)
                if os.path.isdir(os.path.join(runs_root, d))
            ]
            if subdirs:
                run_dir = max(subdirs, key=os.path.getmtime)
                retrain_run_id = os.path.basename(run_dir)

        if run_dir is None:
            logger.warning(
                "publish_reports: no retraining run dir found under %s; nothing to mirror.",
                runs_root,
            )
            return {"uploaded_count": 0, "uploaded": [], "run_id": retrain_run_id}

        run_key = str(retrain_run_id or os.path.basename(run_dir))

        uploaded: List[str] = []
        try:
            import boto3  # runtime imports; @task body is runtime
            from cs_platform_common.lake_access import LakeSettings, boto3_client_kwargs

            lake = LakeSettings.from_environment()
            s3_client = boto3.client("s3", **boto3_client_kwargs(lake))

            # 1) Everything under THIS run's dir (scoped, bounded per run).
            candidates: List[str] = []
            for dirpath, _dirs, files in os.walk(run_dir):
                for fname in files:
                    candidates.append(os.path.join(dirpath, fname))

            # 2) The top-level "latest" pointers the retrain overwrites in place.
            for latest in ("model_card.md", "challenger_vs_prod.json"):
                latest_path = os.path.join(worker_reports_dir, latest)
                if os.path.isfile(latest_path):
                    candidates.append(latest_path)

            for local in candidates:
                if not os.path.isfile(local):
                    continue
                rel = os.path.relpath(local, worker_reports_dir).replace(os.sep, "/")
                key = f"{REPORT_MIRROR_PREFIX}/{run_key}/{rel}"
                s3_client.upload_file(local, lake.bucket, key)
                uploaded.append(f"s3://{lake.bucket}/{key}")
            logger.info(
                "publish_reports: uploaded %d report files for run %s to the OVH lake bucket.",
                len(uploaded),
                run_key,
            )
        except Exception as exc:  # noqa: BLE001 - durability mirror is best-effort
            logger.warning("publish_reports: report mirroring skipped/failed: %s", exc)

        return {"uploaded_count": len(uploaded), "uploaded": uploaded, "run_id": run_key}

    published = publish_reports(handoff)

    # Wiring ------------------------------------------------------------------ #
    validate_deps >> retrain >> handoff >> gate >> promote
    retrain >> published
    promote >> published


map_prediction_retraining()
