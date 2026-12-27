"""CS2 demo processing DAG for match-batch bronze ingestion.

Architecture:
- Metadata tracking in PostgreSQL (`hltv_metadata_bronze`).
- Event data written as Delta tables in MinIO/S3 (`s3://{S3_BUCKET_BRONZE}/{S3_BRONZE_PREFIX}/{table_name}`).
- One DAG run per payload with one or more `matches[]` groups.
- Parse/enrich executed per map via dynamic task mapping.
- Per-table outputs merged once per DAG run before Delta writes.

Write contract:
- Bronze Delta writes are idempotent per match slice: before each table's
  append, the exact (match_id, map_partition) slice being written is deleted
  from the target table, so retries and force_reprocess reruns replace the
  slice instead of duplicating it.
- Physical Delta partitioning is `match_date` only.
- `match_id` and `map_partition` remain regular columns for downstream filtering.
- A match in which two demos resolve to one `map_partition` is not parsed: each of
  its demos fails with the reason, and the other matches of the run go on.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shlex
import subprocess
import uuid
from datetime import datetime, timedelta
from pathlib import PurePosixPath, Path
from typing import Any, Callable, Dict, List

from airflow.sdk import dag, task
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models.param import Param
try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # pragma: no cover - Airflow 2 compatibility
    from airflow.operators.bash import BashOperator

# S3 + Delta Lake integration tasks
from tasks.demo_processing_tasks_s3 import (
    enrich_and_clean_parquet_with_postgres,
    update_processing_ops_success_s3 as update_processing_ops_success,
    update_processing_ops_failure_s3 as update_processing_ops_failure,
)

# Parquet conversion tasks
from tasks.parquet_conversion_tasks import (
    merge_match_tables,
    refuse_duplicate_demos,
    upload_parquet_to_minio,  # For AWS S3 / MinIO
    cleanup_local_staging_dir,
)
from tasks.landing_check_contract import LANDING_CHECK_TASK_ID
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure
from tasks.demo_batch_context import (
    build_demo_feedback_request,
    build_run_observability_artifact,
    build_demo_download_status_updates,
    build_status_update_payload_bundle,
    derive_dem_file_key,
    normalize_demo_map_partition,
    evaluate_final_outcome_mode,
    every_demo_already_processed,
    enforce_run_fanout_guardrails,
    flatten_match_batches,
    force_reprocess_requested,
    group_demos_by_match_id,
    normalize_match_batches,
    filter_unprocessed_demos,
    partition_split_routed_status_updates,
    reject_shared_map_partitions,
    summarize_multi_match_run_outcomes,
    summarize_match_map_results,
)
from tasks.parser_payload_contract import (
    build_main_parser_failure_payload,
    evaluate_main_parser_output_payload as evaluate_main_parser_payload_contract,
    parse_parser_version_output,
)
from cs_data_pipeline.config.local_bronze_writer_gate import (
    assert_local_bronze_writes_enabled,
)
from cs_data_pipeline.config.required_env import require_env

logger = logging.getLogger(__name__)

BRONZE_PREFIX = os.getenv("S3_BRONZE_PREFIX", "bronze").strip("/") or "bronze"
PARSER_TIMEOUT = int(os.getenv("PARSER_TIMEOUT", "600"))
MAX_ACTIVE_RUNS = max(1, int(os.getenv("CS2_DEMO_MAX_ACTIVE_RUNS", "8")))
MAX_ACTIVE_TASKS = max(1, int(os.getenv("CS2_DEMO_MAX_ACTIVE_TASKS", "8")))
MAX_DEMOS_PER_RUN = max(1, int(os.getenv("CS2_DEMO_MAX_DEMOS_PER_RUN", "300")))
MAX_MATCHES_PER_RUN = max(1, int(os.getenv("CS2_DEMO_MAX_MATCHES_PER_RUN", "60")))
WARN_DEMOS_PER_MATCH = max(0, int(os.getenv("CS2_DEMO_WARN_DEMOS_PER_MATCH", "8")))
MAX_SERIALIZED_PAYLOAD_BYTES = max(
    0,
    int(os.getenv("CS2_DEMO_MAX_SERIALIZED_PAYLOAD_BYTES", "0")),
)
FINAL_OUTCOME_MODE = (
    os.getenv("CS2_DEMO_FINAL_OUTCOME_MODE", "best_effort").strip().lower() or "best_effort"
)
if FINAL_OUTCOME_MODE not in {"best_effort", "strict"}:
    raise ValueError(
        "Invalid CS2_DEMO_FINAL_OUTCOME_MODE. Expected one of: best_effort, strict"
    )


def _default_mapped_task_parallelism() -> int:
    """Default mapped task concurrency: min(4, available scheduler task slots)."""
    return max(1, min(4, MAX_ACTIVE_TASKS))


DEFAULT_MAPPED_TASK_PARALLELISM = _default_mapped_task_parallelism()
PARSER_MAX_ACTIVE_TIS = max(
    1,
    int(
        os.getenv(
            "CS2_DEMO_PARSER_MAX_ACTIVE_TIS",
            str(DEFAULT_MAPPED_TASK_PARALLELISM),
        )
    ),
)
MINIO_UPLOAD_MAX_ACTIVE_TIS = max(1, int(os.getenv("CS2_DEMO_MINIO_UPLOAD_MAX_ACTIVE_TIS", "2")))
PARSER_QUEUE = os.getenv("CS2_DEMO_DEFAULT_QUEUE", "demo_parsing")
UPLOAD_QUEUE = os.getenv("CS2_DEMO_UPLOAD_QUEUE", "demo_upload")
PARSER_BINARY = os.getenv("PARSER_BINARY_PATH", "/opt/airflow/parsers/parser.exe")
_PARSER_VERSION_PROBE_TIMEOUT_SECONDS = 10
# The mapped parser task of a rejected demo still runs: a failed instance would stop the whole batch.
_REJECTED_DEMO_PARSER_COMMAND = "echo 'Demo rejected before parsing: the parser is not run'"
PARSER_LOCAL_BASE_DIR = os.getenv(
    "PARSER_LOCAL_BASE_DIR",
    "/opt/airflow/CS_data_pipeline/temp/demo_parsing",
)
PARSER_SAMPLING_RATE = require_env("PARSER_SAMPLING_RATE")
PARSER_WEAPON_FIRE_SAMPLE = os.getenv("PARSER_WEAPON_FIRE_SAMPLE", "1")
PARSER_OUTPUT_FORMAT = os.getenv("PARSER_OUTPUT_FORMAT", "parquet").strip().lower()
PARSER_SUPPORTED_OUTPUT_FORMATS = {"json", "parquet", "both"}
PARSER_ENABLE_GAME_FLOW_EVENTS = os.getenv("PARSER_ENABLE_GAME_FLOW_EVENTS", "false").strip().lower() == "true"
PARSER_ENABLE_MATCH_METADATA = os.getenv("PARSER_ENABLE_MATCH_METADATA", "false").strip().lower() == "true"
if PARSER_OUTPUT_FORMAT not in PARSER_SUPPORTED_OUTPUT_FORMATS:
    supported = ", ".join(sorted(PARSER_SUPPORTED_OUTPUT_FORMATS))
    raise ValueError(
        f"Invalid PARSER_OUTPUT_FORMAT '{PARSER_OUTPUT_FORMAT}'. Expected one of: {supported}"
    )
PARSER_REQUIRED_JSON_FILES = [
    "round_events.json",
    "weapon_fire_events.json",
    "player_states.json",
    "flash_events.json",
    "economy_events.json",
    "bomb_events.json",
    "kill_events.json",
    "freeze_time_changed_events.json",
    "grenade_events.json",
    "event_index.json",
    "player_event_states.json",
    "team_states.json",
    "team_event_states.json",
    "damage_events.json",
]
if PARSER_ENABLE_GAME_FLOW_EVENTS:
    PARSER_REQUIRED_JSON_FILES.append("game_flow_events.json")
if PARSER_ENABLE_MATCH_METADATA:
    PARSER_REQUIRED_JSON_FILES.append("match_metadata.json")
PARSER_REQUIRED_JSON_FILES = [
    name.strip()
    for name in os.getenv(
        "PARSER_REQUIRED_JSON_FILES",
        ",".join(PARSER_REQUIRED_JSON_FILES),
    ).split(",")
    if name.strip()
]
PARSER_REQUIRED_PARQUET_FILES = [
    f"{Path(name).stem}.parquet"
    for name in PARSER_REQUIRED_JSON_FILES
]
PARSER_REQUIRED_PARQUET_FILES = [
    name.strip()
    for name in os.getenv(
        "PARSER_REQUIRED_PARQUET_FILES",
        ",".join(PARSER_REQUIRED_PARQUET_FILES),
    ).split(",")
    if name.strip()
]
DEMO_FEEDBACK_WAKE_ENABLED = (
    os.getenv("DEMO_FEEDBACK_WAKE_ENABLED", "true").strip().lower() == "true"
)
DEMO_FEEDBACK_WAKE_REASON = (
    os.getenv("DEMO_FEEDBACK_WAKE_REASON", "parser_terminal").strip() or "parser_terminal"
)
POSTGRES_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_postgres_identifier(value: str, label: str) -> str:
    text = str(value or "").strip()
    if not POSTGRES_IDENTIFIER_RE.match(text):
        raise ValueError(f"Invalid PostgreSQL {label}: {value!r}")
    return text


POSTGRES_SCHEMA = _validate_postgres_identifier(
    os.getenv("POSTGRES_SCHEMA", "hltv_metadata_bronze"),
    "schema",
)


def _parser_outputs_include_parquet() -> bool:
    return PARSER_OUTPUT_FORMAT in ("parquet", "both")


def _env_flag_enabled(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() == "true"


def _build_parser_bash_command(demo_path_expr: str, output_dir_expr: str) -> str:
    # NOTE: no -match-id flag. The bronze_parser binary does not
    # define it and derives its own internal label via
    # generateMatchID(demoPath). Downstream bronze output keys on the DAG-param
    # HLTV match_id, which enrich_and_clean_parquet_with_postgres stamps into
    # every parquet table (demo_processing_tasks_s3.py), so the parser-emitted
    # ID never survives to bronze.
    command_parts = [
        shlex.quote(PARSER_BINARY),
        "-demo",
        f'"{demo_path_expr}"',
        "-output",
        f'"{output_dir_expr}"',
        "-format",
        shlex.quote(PARSER_OUTPUT_FORMAT),
        "-sampling",
        shlex.quote(PARSER_SAMPLING_RATE),
        "-weapon-fire-sample",
        shlex.quote(PARSER_WEAPON_FIRE_SAMPLE),
    ]

    feature_flags = (
        ("-enable-weapon-fires", _env_flag_enabled("PARSER_ENABLE_WEAPON_FIRES", "true")),
        ("-enable-high-volume-events", _env_flag_enabled("PARSER_ENABLE_HIGH_VOLUME", "false")),
        ("-enable-player-states", _env_flag_enabled("PARSER_ENABLE_PLAYER_STATES", "true")),
        ("-enable-team-states", _env_flag_enabled("PARSER_ENABLE_TEAM_STATES", "true")),
        ("-enable-economy-events", _env_flag_enabled("PARSER_ENABLE_ECONOMY_EVENTS", "true")),
        ("-enable-game-flow-events", _env_flag_enabled("PARSER_ENABLE_GAME_FLOW_EVENTS", "false")),
        ("-enable-player-events", _env_flag_enabled("PARSER_ENABLE_PLAYER_EVENTS", "true")),
        ("-pretty", _env_flag_enabled("PARSER_ENABLE_PRETTY", "false")),
        ("-verbose", _env_flag_enabled("PARSER_VERBOSE", "false")),
    )
    for flag, enabled in feature_flags:
        if enabled:
            command_parts.append(flag)

    parser_command = " \\\n  ".join(command_parts)
    script = "\n".join(
        [
            "set -u",
            f'mkdir -p "{output_dir_expr}"',
            f'PARSER_EXIT_CODE_FILE="{output_dir_expr}/_parser_exit_code.txt"',
            "set +e",
            parser_command,
            "PARSER_EXIT_CODE=$?",
            "set -e",
            'echo "${PARSER_EXIT_CODE}" > "${PARSER_EXIT_CODE_FILE}"',
            'if [ "${PARSER_EXIT_CODE}" -ne 0 ]; then',
            '  echo "Parser command failed with exit code ${PARSER_EXIT_CODE}; continuing for partial-success handling."',
            "fi",
            "exit 0",
        ]
    )
    return script


def _parser_allowed_input_bases() -> List[str]:
    """Directories demos may be parsed from (``PARSER_ALLOWED_INPUT_BASES``, comma-separated).

    Read when a task runs, not at import: the DAG loads without it and the task that needs it fails
    naming the variable.
    """
    return [
        value.strip().rstrip("/")
        for value in require_env("PARSER_ALLOWED_INPUT_BASES").split(",")
        if value.strip()
    ]


def _resolve_demo_local_path(demo_local_path: str) -> str:
    """Map a missing legacy demo path onto any other allowed mounted base."""
    if os.path.exists(demo_local_path):
        return demo_local_path

    demo_path = PurePosixPath(demo_local_path)
    allowed_bases = _parser_allowed_input_bases()

    for source_base in allowed_bases:
        source_base_path = PurePosixPath(source_base)
        try:
            relative_path = demo_path.relative_to(source_base_path)
        except ValueError:
            continue

        for target_base in allowed_bases:
            if target_base == source_base:
                continue

            candidate_path = (PurePosixPath(target_base) / relative_path).as_posix()
            if os.path.exists(candidate_path):
                logger.warning(
                    "Resolved demo path from %s to %s",
                    demo_local_path,
                    candidate_path,
                )
                return candidate_path

    return demo_local_path


def _read_parser_identity_from_binary(parser_binary: str) -> Dict[str, str]:
    """Best-effort ``parser --version`` probe used when no manifest identity
    is available. Telemetry only: any probe failure logs a warning and
    returns an empty dict rather than failing the parse task."""
    try:
        completed = subprocess.run(
            [parser_binary, "--version"],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=_PARSER_VERSION_PROBE_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, UnicodeError, subprocess.SubprocessError) as exc:
        logger.warning(
            "Parser version probe failed to run %s --version: %s",
            parser_binary,
            exc,
        )
        return {}
    if completed.returncode != 0:
        logger.warning(
            "Parser version probe %s --version exited with code %s: %s",
            parser_binary,
            completed.returncode,
            (completed.stderr or "").strip(),
        )
        return {}
    return parse_parser_version_output(completed.stdout)


def _resolve_parser_identity(
    payload: Dict[str, Any],
    parser_identity_probe: Callable[[], Dict[str, str]],
) -> None:
    """Fill parser_version/parser_commit on a parse-result payload in place.

    The parser manifest (already extracted by the payload contract) is the
    preferred source per field; ``parser --version`` output fills whichever
    identity fields the payload still lacks (legacy runs without a manifest,
    partial manifests, or failure payloads built before manifest fields were
    attached).
    """
    missing_keys = [
        key for key in ("parser_version", "parser_commit") if not payload.get(key)
    ]
    if not missing_keys:
        logger.info(
            "Parser identity for dem_file_key=%s: version=%s commit=%s (source=parser manifest)",
            payload.get("dem_file_key"),
            payload.get("parser_version"),
            payload.get("parser_commit"),
        )
        return

    identity = parser_identity_probe() or {}
    probe_supplied = sorted(key for key in missing_keys if identity.get(key))
    for key in probe_supplied:
        payload[key] = identity[key]

    if probe_supplied:
        logger.info(
            "Parser identity for dem_file_key=%s: version=%s commit=%s "
            "(source=parser --version probe for %s)",
            payload.get("dem_file_key"),
            payload.get("parser_version"),
            payload.get("parser_commit"),
            probe_supplied,
        )
    else:
        logger.info(
            "Parser identity for dem_file_key=%s: version=%s commit=%s "
            "(fields %s unresolved: probe supplied nothing)",
            payload.get("dem_file_key"),
            payload.get("parser_version"),
            payload.get("parser_commit"),
            missing_keys,
        )


def evaluate_parser_output_payload(
    parser_context_value: Dict[str, Any],
    *,
    parser_outputs_include_parquet: bool,
    required_parquet_files: List[str],
    retry_attempts: int = 3,
    sleep_seconds: int = 5,
    parser_identity_probe: Callable[[], Dict[str, str]] | None = None,
) -> Dict[str, Any]:
    """Validate parser outputs and return normalized parser-result payload."""
    payload = evaluate_main_parser_payload_contract(
        parser_context_value,
        parser_outputs_include_parquet=parser_outputs_include_parquet,
        required_parquet_files=required_parquet_files,
        retry_attempts=retry_attempts,
        sleep_seconds=sleep_seconds,
        logger=logger,
    )
    probe = parser_identity_probe or (
        lambda: _read_parser_identity_from_binary(PARSER_BINARY)
    )
    _resolve_parser_identity(payload, probe)
    return payload


def validate_partial_merge_readiness(results_summary: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Fail when every mapped map failed and nothing can be merged."""
    success_count = int(results_summary.get("success_count") or 0)
    failure_count = int(results_summary.get("failure_count") or 0)
    if success_count <= 0:
        raise AirflowFailException("No successful map outputs to merge.")
    logger.info(
        "Partial merge readiness validated: successful_maps=%d failed_maps=%d",
        success_count,
        failure_count,
    )
    return list(results_summary.get("successful_results") or [])


def collect_run_merge_inputs(grouped_results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Flatten all successful map outputs into one deterministic run-level merge input list."""
    run_merge_inputs: List[Dict[str, Any]] = []
    skipped_match_ids: List[int] = []

    def _safe_sort_int(value: Any) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return -1

    for item in grouped_results or []:
        if not isinstance(item, dict):
            continue
        match_id_value = int(item["match_id"])
        success_count = int(item.get("success_count") or 0)
        failure_count = int(item.get("failure_count") or 0)
        if success_count <= 0:
            logger.warning(
                "Skipping merge/upload for match_id=%s because no successful map outputs were produced (failed_maps=%s)",
                match_id_value,
                failure_count,
            )
            skipped_match_ids.append(match_id_value)
            continue

        successful_results = [
            dict(result)
            for result in validate_partial_merge_readiness(item)
            if isinstance(result, dict)
        ]
        if successful_results:
            run_merge_inputs.extend(successful_results)

    if not run_merge_inputs:
        raise AirflowFailException("No successful map outputs to merge for this DAG run.")

    run_merge_inputs = sorted(
        run_merge_inputs,
        key=lambda item: (
            _safe_sort_int(item.get("match_id")),
            _safe_sort_int(item.get("map_partition")),
            str(item.get("dem_file_key") or ""),
            str(item.get("s3_key") or ""),
        ),
    )
    logger.info(
        "Prepared run-level merge inputs for %d successful map output(s) across %d match group(s); skipped_matches=%s",
        len(run_merge_inputs),
        len(grouped_results or []),
        sorted(set(skipped_match_ids)),
    )
    return run_merge_inputs


DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": [os.getenv("DEMO_ALERT_EMAIL", "data-eng-alerts@company.com")],
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
    "execution_timeout": timedelta(minutes=20),  # Extended for Delta Lake writes
    "queue": PARSER_QUEUE,
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="cs2_demo_processing",
    description="Parse CS2 demos - PostgreSQL metadata + Delta Lake event tables (Databricks-compatible)",
    schedule=None,
    start_date=datetime(2025, 12, 9),
    catchup=False,
    max_active_runs=MAX_ACTIVE_RUNS,
    max_active_tasks=MAX_ACTIVE_TASKS,
    tags=["cs2", "demo", "parsing", "bronze", "delta-lake", "postgresql", "aws", "delta-rs", "acid", "match-date-partitioning"],
    doc_md=__doc__,
    default_args=DEFAULT_ARGS,
    on_failure_callback=notify_dag_failure,
    params={
        "s3_key": Param("", type="string", description="Optional legacy demo key/s3 URI resolved under local demo mounts"),
        "match_id": Param(0, type="integer", description="HLTV match id for the demo"),
        "matches": Param([], type="array", description="Optional multi-match payload list of {match_id, demos[]} objects"),
        "demos": Param([], type="array", description="Optional batch payload list of demo objects"),
        "demo_local_path": Param(
            "",
            type="string",
            description="Optional Linux container path to the local .dem file",
        ),
    },
)
def cs2_demo_processing_databricks_pipeline():

    # ==============================================================
    # STAGE 1: POSTGRESQL METADATA CHECKS
    # ==============================================================
    @task(task_id="prepare_batch_context", multiple_outputs=False)
    def prepare_batch_context_task(**context) -> Dict[str, Any]:
        """Normalize legacy/new payloads and filter already-processed maps."""
        from tasks.shared.postgres_helper import get_postgres_hook

        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run else {}
        force_reprocess = force_reprocess_requested(conf)
        match_batches = normalize_match_batches(conf)
        normalized_demos = flatten_match_batches(match_batches)
        if not normalized_demos:
            raise ValueError("No demos resolved from dag_run.conf payload")

        match_id_value = int(match_batches[0]["match_id"])

        deduped: List[Dict[str, Any]] = []
        seen_dem_keys = set()
        for demo in normalized_demos:
            match_id_for_demo = int(demo["match_id"])
            dem_file_key = demo["dem_file_key"]
            dedupe_key = (match_id_for_demo, dem_file_key)
            if dedupe_key in seen_dem_keys:
                logger.info(
                    "Skipping duplicate (match_id, dem_file_key) in payload: (%s, %s)",
                    match_id_for_demo,
                    dem_file_key,
                )
                continue
            seen_dem_keys.add(dedupe_key)
            deduped.append(demo)

        # Before the processed filter: a new demo must not replace the slice of an already processed one.
        deduped = reject_shared_map_partitions(deduped)

        hook = get_postgres_hook()
        unprocessed_demos: List[Dict[str, Any]] = []
        skipped_dem_file_keys: List[str] = []
        demos_by_match_id: Dict[int, List[Dict[str, Any]]] = {}
        for demo in deduped:
            demo_match_id = int(demo["match_id"])
            demos_by_match_id.setdefault(demo_match_id, []).append(demo)

        for demo_match_id, demos_for_match in demos_by_match_id.items():
            unprocessed_for_match, skipped_for_match = filter_unprocessed_demos(
                hook,
                demo_match_id,
                demos_for_match,
                force_reprocess=force_reprocess,
            )
            unprocessed_demos.extend(unprocessed_for_match)
            skipped_dem_file_keys.extend(skipped_for_match)

        if skipped_dem_file_keys:
            logger.info(
                "Skipping %d already-processed demos across %d match batch(es): %s",
                len(skipped_dem_file_keys),
                len(demos_by_match_id),
                skipped_dem_file_keys,
            )
        if force_reprocess:
            logger.warning(
                "Force reprocess requested by dag_run.conf; bypassed successful parser_status skips for %d submitted demo(s)",
                len(deduped),
            )

        if not unprocessed_demos:
            # Reported, not skipped: the all_done tasks downstream need this report to tell a run with no work
            # left from one that lost its inputs.
            logger.info("All demos already processed for submitted payload. Nothing to do.")
            return {
                "match_id": match_id_value,
                "demos": [],
                "skipped_dem_file_keys": skipped_dem_file_keys,
            }

        for reason in sorted({demo["rejection_reason"] for demo in unprocessed_demos if "rejection_reason" in demo}):
            logger.error("%s", reason)

        guardrail_snapshot = enforce_run_fanout_guardrails(
            unprocessed_demos,
            max_demos_per_run=MAX_DEMOS_PER_RUN,
            max_matches_per_run=MAX_MATCHES_PER_RUN,
            warn_demos_per_match=WARN_DEMOS_PER_MATCH,
            max_serialized_payload_bytes=MAX_SERIALIZED_PAYLOAD_BYTES,
        )
        for warning in guardrail_snapshot.get("warnings") or []:
            logger.warning(warning)

        logger.info(
            "Prepared batch context: first_match_id=%s, match_batches=%d, "
            "unprocessed_demo_count=%d total_matches=%d total_demos=%d serialized_payload_bytes=%d demos_per_match=%s",
            match_id_value,
            len(demos_by_match_id),
            len(unprocessed_demos),
            guardrail_snapshot.get("total_matches"),
            guardrail_snapshot.get("total_demos"),
            guardrail_snapshot.get("serialized_payload_bytes"),
            guardrail_snapshot.get("demos_per_match"),
        )
        return {
            "match_id": int(match_id_value),
            "demos": unprocessed_demos,
            "skipped_dem_file_keys": skipped_dem_file_keys,
            "guardrail_snapshot": guardrail_snapshot,
            "force_reprocess": force_reprocess,
            "reprocess": conf.get("reprocess") if isinstance(conf.get("reprocess"), dict) else {},
        }

    batch_context = prepare_batch_context_task()

    @task(task_id="collect_batch_demos_for_mapping", multiple_outputs=False)
    def collect_batch_demos_for_mapping_task(
        batch_context_value: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        if every_demo_already_processed(batch_context_value):
            raise AirflowSkipException("All demos already processed: nothing to parse.")
        demos = batch_context_value.get("demos") or []
        return [dict(item) for item in demos if isinstance(item, dict)]

    batch_demos_for_mapping = collect_batch_demos_for_mapping_task(batch_context)

    @task(task_id="resolve_match_keys", multiple_outputs=False)
    def resolve_match_keys_task(demos: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Resolve match_key per distinct match_id used by this DAG run."""
        from tasks.shared.postgres_helper import get_postgres_hook

        grouped_demos = group_demos_by_match_id(demos or [])
        if not grouped_demos:
            raise AirflowFailException("No demos available for match_key resolution")

        hook = get_postgres_hook()
        query = f"""
            SELECT match_key
                FROM {POSTGRES_SCHEMA}.dim_matches
            WHERE hltv_match_id = %s
        """

        resolved: List[Dict[str, Any]] = []
        for group in grouped_demos:
            match_id_value = int(group["match_id"])
            records = hook.get_records(query, parameters=(match_id_value,))
            if not records:
                logger.error(
                    "No match_key found for hltv_match_id=%s. match_key is required by schema.",
                    match_id_value,
                )
                raise AirflowFailException(
                    f"match_key not found for hltv_match_id={match_id_value}"
                )
            match_key_value = records[0][0]
            resolved.append(
                {
                    "match_id": match_id_value,
                    "match_key": int(match_key_value) if match_key_value is not None else None,
                }
            )

        logger.info(
            "Resolved match keys for %d match(es): %s",
            len(resolved),
            [item["match_id"] for item in resolved],
        )
        return resolved

    match_key_mapping = resolve_match_keys_task(batch_demos_for_mapping)

    @task(task_id="attach_match_keys_to_demos", multiple_outputs=False)
    def attach_match_keys_to_demos_task(
        demos: List[Dict[str, Any]],
        match_key_rows: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Attach resolved match_key to each demo payload for mapped stages."""
        match_key_by_match_id: Dict[int, int | None] = {}
        for index, item in enumerate(match_key_rows or []):
            if not isinstance(item, dict):
                continue
            if item.get("match_id") in (None, ""):
                raise ValueError(f"match_key_rows[{index}].match_id is required")
            match_key_by_match_id[int(item["match_id"])] = item.get("match_key")

        demos_with_match_keys: List[Dict[str, Any]] = []
        for index, demo in enumerate(demos or []):
            if not isinstance(demo, dict):
                continue
            if demo.get("match_id") in (None, ""):
                raise ValueError(f"demos[{index}].match_id is required")
            match_id_value = int(demo["match_id"])
            if match_id_value not in match_key_by_match_id:
                raise AirflowFailException(
                    f"Resolved match_key missing for match_id={match_id_value}"
                )

            demos_with_match_keys.append(
                {
                    **demo,
                    "match_id": match_id_value,
                    "match_key": match_key_by_match_id[match_id_value],
                }
            )

        logger.info(
            "Prepared parser mapping context for %d demo(s) across %d match(es)",
            len(demos_with_match_keys),
            len(match_key_by_match_id),
        )
        return demos_with_match_keys

    demos_with_match_keys = attach_match_keys_to_demos_task(
        batch_demos_for_mapping,
        match_key_mapping,
    )

    # ==============================================================
    # STAGE 2: PARSER EXECUTION (BashOperator - parser artifacts to local staging)
    # ==============================================================
    @task(task_id="prepare_parser_context", multiple_outputs=False)
    def prepare_parser_context_task(
        demo: Dict[str, Any],
        **context,
    ) -> Dict[str, Any]:
        """Validate parser input and prepare parser output staging paths."""
        match_id_value = int(demo.get("match_id") or 0)
        match_key_value = demo.get("match_key")
        if not match_id_value:
            raise ValueError("Each demo entry must include match_id")

        demo_local_path = str(demo.get("demo_local_path") or "").strip()
        s3_key = str(demo.get("s3_key") or "").strip()
        dem_file_key = str(demo.get("dem_file_key") or "").strip()
        if not demo_local_path and not s3_key:
            raise ValueError("Each demo entry must include demo_local_path or s3_key")
        if not dem_file_key:
            dem_file_key = derive_dem_file_key(demo_local_path, s3_key)
        if not dem_file_key:
            raise ValueError("Unable to resolve dem_file_key for parser context")
        map_partition = normalize_demo_map_partition(demo.get("map_partition"), dem_file_key)
        explicit_map_partition = (
            {"explicit_map_partition": demo["explicit_map_partition"]} if "explicit_map_partition" in demo else {}
        )

        rejection_reason = demo.get("rejection_reason")
        if rejection_reason:
            logger.error("Not parsing dem_file_key=%s: %s", dem_file_key, rejection_reason)
            return {
                "match_id": match_id_value,
                "match_key": match_key_value,
                "dem_file_key": dem_file_key,
                "map_partition": map_partition,
                **explicit_map_partition,
                "demo_local_path": demo_local_path,
                "s3_key": s3_key,
                "local_parquet_path": "",
                "parser_bash_command": _REJECTED_DEMO_PARSER_COMMAND,
                "rejection_reason": rejection_reason,
            }

        parser_mode = "local"
        if not demo_local_path and s3_key:
            normalized_key = s3_key
            if normalized_key.startswith("s3://"):
                without_scheme = normalized_key[5:]
                slash_idx = without_scheme.find("/")
                normalized_key = without_scheme[slash_idx + 1 :] if slash_idx >= 0 else ""
            normalized_key = normalized_key.strip().lstrip("/")
            if not normalized_key:
                raise ValueError(f"Unable to resolve local demo path from s3_key={s3_key!r}")
            demo_local_path = str(PurePosixPath(_parser_allowed_input_bases()[0]) / normalized_key)
            logger.warning(
                "Resolved legacy s3_key to local demo path: s3_key=%s demo_local_path=%s",
                s3_key,
                demo_local_path,
            )

        if "\\" in demo_local_path or (
            len(demo_local_path) >= 3
            and demo_local_path[1] == ":"
            and demo_local_path[0].isalpha()
        ):
            raise ValueError(
                "demo_local_path must be a Linux container path, not a Windows path"
            )
        if not os.path.isabs(demo_local_path):
            raise ValueError("demo_local_path must be an absolute path")
        allowed = False
        allowed_bases = _parser_allowed_input_bases()
        for allowed_base in allowed_bases:
            allowed_prefix = f"{allowed_base}/"
            if demo_local_path == allowed_base or demo_local_path.startswith(allowed_prefix):
                allowed = True
                break
        if not allowed:
            raise ValueError(
                f"demo_local_path must be under one of: {', '.join(allowed_bases)}"
            )
        if not demo_local_path.endswith(".dem"):
            raise ValueError("demo_local_path must point to a .dem file")
        demo_local_path = _resolve_demo_local_path(demo_local_path)
        if not os.path.exists(demo_local_path):
            raise FileNotFoundError(
                f"demo_local_path does not exist inside the Airflow worker: {demo_local_path}. "
                "If an external trigger started this run, verify that the demo bind mount of "
                "the Airflow containers matches the trigger's AIRFLOW_DEMO_MOUNT_BASE."
            )
        if not os.path.isfile(demo_local_path):
            raise ValueError(f"demo_local_path is not a file: {demo_local_path}")

        # Refresh the .dem's mtime when
        # parsing starts so an age-based cleanup of the demo mount cannot
        # remove a file that is still queued.
        try:
            os.utime(demo_local_path, None)
        except OSError as exc:
            logger.warning(
                "Could not refresh mtime for demo_local_path=%s (reap-race "
                "mitigation skipped): %s",
                demo_local_path,
                exc,
            )

        base_temp_dir = PARSER_LOCAL_BASE_DIR
        os.makedirs(base_temp_dir, exist_ok=True)

        # Generate unique folder name to prevent collisions when multiple runs trigger simultaneously
        # Format: {match_id}_{YYYYMMDD_HHMMSS}_{uuid4_short}
        # Example: 2389331_20260123_165723_a3b7f4d2
        unique_id = uuid.uuid4().hex[:8]
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        safe_dem_key = re.sub(r"[^a-zA-Z0-9._-]+", "_", dem_file_key)
        local_staging_dir = f"{base_temp_dir}/{match_id_value}_{safe_dem_key}_{timestamp_str}_{unique_id}"

        # Ensure the local directory exists and is writable
        os.makedirs(local_staging_dir, exist_ok=True)

        # Verify directory is writable
        test_file = os.path.join(local_staging_dir, "test_write.txt")
        try:
            with open(test_file, "w", encoding="utf-8") as f:
                f.write("test")
            os.remove(test_file)
            logger.info(f"Local directory is writable: {local_staging_dir}")
        except Exception as e:
            logger.error(f"Local directory is not writable: {local_staging_dir} - {e}")
            raise

        logger.info("Prepared parser context for match %s", match_id_value)
        logger.info("Parser mode: %s", parser_mode)
        logger.info("Demo local path: %s", demo_local_path)
        parser_bash_command = _build_parser_bash_command(
            demo_local_path,
            local_staging_dir,
        )
        logger.info("Local staging directory: %s", local_staging_dir)
        parser_context_payload = {
            "parser_mode": parser_mode,
            "demo_local_path": demo_local_path,
            "s3_key": s3_key,
            "local_parquet_path": local_staging_dir,
            "match_id": match_id_value,
            "match_key": match_key_value,
            "dem_file_key": dem_file_key,
            "map_partition": map_partition,
            **explicit_map_partition,
            "parser_bash_command": parser_bash_command,
            # The parse_demo BashOperator consumes parser_bash_command
            # downstream of this task (after any max_active_tis queue wait), so
            # this instant is the honest parse-start for the ops row's
            # created_at; durations may include queue time (run-health stats).
            "parse_started_at": datetime.now().isoformat(),
        }
        return parser_context_payload

    parser_context = prepare_parser_context_task.expand(
        demo=demos_with_match_keys
    )

    @task(task_id="extract_parser_bash_command", multiple_outputs=False)
    def extract_parser_bash_command_task(parser_context_value: Dict[str, Any]) -> str:
        parser_bash_command = str(parser_context_value.get("parser_bash_command") or "").strip()
        if not parser_bash_command:
            raise ValueError("parser_bash_command not found in parser context")
        return parser_bash_command

    parser_bash_commands = extract_parser_bash_command_task.expand(
        parser_context_value=parser_context
    )

    parser = BashOperator.partial(
        task_id="parse_demo",
        max_active_tis_per_dag=PARSER_MAX_ACTIVE_TIS,
        execution_timeout=timedelta(seconds=max(60, PARSER_TIMEOUT + 60)),
    ).expand(
        bash_command=parser_bash_commands
    )

    # ==============================================================
    # STAGE 3: PARSE PARSER OUTPUT
    # ==============================================================
    @task(
        task_id="parse_parser_output",
        execution_timeout=timedelta(minutes=5),  # Fail after 5 minutes if hung
        multiple_outputs=False,
    )
    def parse_parser_output_task(
        parser_context_value: Dict[str, Any],
        **context,
    ) -> Dict[str, Any]:
        """Validate local parser files and emit normalized parser-result contract."""
        logger.info("="*80)
        logger.info("PARSE_PARSER_OUTPUT TASK STARTED")
        logger.info("="*80)
        rejection_reason = parser_context_value.get("rejection_reason")
        if rejection_reason:
            return build_main_parser_failure_payload(parser_context_value, rejection_reason)
        minimal_result = evaluate_parser_output_payload(
            parser_context_value,
            parser_outputs_include_parquet=_parser_outputs_include_parquet(),
            required_parquet_files=PARSER_REQUIRED_PARQUET_FILES,
            retry_attempts=3,
            sleep_seconds=5,
        )

        # Ride real parse timing through the parser-result contract so
        # the ops upsert can write created_at=parse start / demo_parsed_at=parse
        # completion; both are stamped together (pairs never split).
        parse_started_at = str(parser_context_value.get("parse_started_at") or "").strip()
        if parse_started_at:
            minimal_result["parse_started_at"] = parse_started_at
            minimal_result["parse_completed_at"] = datetime.now().isoformat()

        logger.info("=" * 80)
        logger.info("PARSE_PARSER_OUTPUT TASK COMPLETED")
        logger.info("=" * 80)
        logger.info("Returning parser result payload keys: %s", list(minimal_result.keys()))
        return minimal_result

    parser_result = parse_parser_output_task.expand(parser_context_value=parser_context)
    parser >> parser_result

    # ==============================================================
    # STAGE 4: SINGLE-PASS PARQUET ENRICHMENT + COACH CLEANUP
    # ==============================================================
    processed_parquet = enrich_and_clean_parquet_with_postgres.expand(
        conversion_result=parser_result
    )

    # A demo whose game bronze already holds under another map key comes out of this step as a
    # failed map, so it is neither merged nor uploaded and its status records why. It runs
    # although some demos failed earlier: the others still have to be checked and collected. The upload
    # pulls the landed-over notes from LANDING_CHECK_TASK_ID, so the task runs under that id.
    landable_demos = refuse_duplicate_demos.override(task_id=LANDING_CHECK_TASK_ID, trigger_rule="all_done")(
        processed_parquet,
        bronze_prefix=BRONZE_PREFIX,
    )

    @task(
        task_id="collect_match_group_results",
        trigger_rule="all_done",
        multiple_outputs=False,
    )
    def collect_match_group_results_task(
        expected_demos: List[Dict[str, Any]],
        processed_results: Any,
        match_key_rows: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        summaries = summarize_match_map_results(
            expected_demos,
            processed_results,
            match_key_mapping=match_key_rows,
        )

        total_expected = sum(int(item.get("expected_count") or 0) for item in summaries)
        total_success = sum(int(item.get("success_count") or 0) for item in summaries)
        total_failure = sum(int(item.get("failure_count") or 0) for item in summaries)
        logger.info(
            "MAP_RESULTS_SUMMARY total_matches=%d total_expected_maps=%d successful_maps=%d failed_maps=%d",
            len(summaries),
            total_expected,
            total_success,
            total_failure,
        )
        for summary in summaries:
            logger.info(
                "MATCH_MAP_RESULTS match_id=%s match_key=%s expected=%s success=%s failure=%s",
                summary.get("match_id"),
                summary.get("match_key"),
                summary.get("expected_count"),
                summary.get("success_count"),
                summary.get("failure_count"),
            )
            if summary.get("failed_results"):
                failed_demos = [
                    item.get("dem_file_key")
                    for item in summary.get("failed_results") or []
                    if isinstance(item, dict)
                ]
                logger.warning(
                    "MATCH_MAP_RESULTS_FAILED match_id=%s dem_file_keys=%s",
                    summary.get("match_id"),
                    failed_demos,
                )
        return summaries

    map_group_results = collect_match_group_results_task(
        expected_demos=demos_with_match_keys,
        processed_results=landable_demos,
        match_key_rows=match_key_mapping,
    )

    @task(task_id="collect_merge_inputs_for_run", multiple_outputs=False)
    def collect_merge_inputs_for_run_task(
        grouped_results: List[Dict[str, Any]],
        **context,
    ) -> List[Dict[str, Any]]:
        # Pulled, not passed as an argument: a direct dependency on a failed prepare_batch_context would
        # leave this task upstream_failed instead of failing with its own alert.
        ti = context.get("ti") or context.get("task_instance")
        batch_context_value = ti.xcom_pull(task_ids="prepare_batch_context", key="return_value") if ti else None
        if every_demo_already_processed(batch_context_value):
            raise AirflowSkipException("All demos already processed: nothing to merge.")
        return collect_run_merge_inputs(grouped_results)

    merge_inputs_for_run = collect_merge_inputs_for_run_task(map_group_results)

    merged_match_parquet = merge_match_tables(conversion_results=merge_inputs_for_run)

    # Write Delta tables to MinIO as the primary S3-compatible storage layer.
    upload_result = upload_parquet_to_minio.override(
        queue=UPLOAD_QUEUE,
        max_active_tis_per_dag=MINIO_UPLOAD_MAX_ACTIVE_TIS
    )(
        conversion_result=merged_match_parquet,
        bronze_prefix=BRONZE_PREFIX,
    )

    # ==============================================================
    # STAGE 6: DELTA LAKE WRITE (Direct Delta format to MinIO/S3)
    # Write Delta tables with ACID transactions using delta-rs (no Spark needed)
    # Compatible with Databricks Unity Catalog external tables
    # ==============================================================
    # NOTE: Delta write intentionally disabled for now.
    # Keep task code/import for easy re-enable in a future change.
    # load_results = load_parquet_to_delta(processed_parquet)

    # ==============================================================
    # STAGE 6: UPDATE PROCESSING STATUS (PostgreSQL Metadata)
    # Separate tasks for success vs failure - cleaner and more modular
    # ==============================================================
    @task(
        task_id="build_status_update_payload_bundle",
        trigger_rule="all_done",
        multiple_outputs=False,
    )
    def build_status_update_payload_bundle_task(
        grouped_results: List[Dict[str, Any]],
        **context,
    ) -> Dict[str, Any]:
        ti = context.get("ti") or context.get("task_instance")
        upload_results = None
        if ti:
            upload_results = ti.xcom_pull(
                task_ids="upload_parquet_to_minio",
                key="return_value",
            )

        payload_bundle = build_status_update_payload_bundle(
            grouped_results=grouped_results or [],
            upload_results=upload_results,
        )
        logger.info(
            "Prepared status update bundle: success_payloads=%d failure_payloads=%d upload_outcomes=%d",
            len(payload_bundle.get("success_payloads") or []),
            len(payload_bundle.get("failure_payloads") or []),
            len(payload_bundle.get("upload_outcomes") or []),
        )
        for outcome in payload_bundle.get("upload_outcomes") or []:
            logger.info(
                "UPLOAD_OUTCOME match_id=%s status=%s stage=%s failure_class=%s successful_maps=%s failed_maps=%s uploaded_files=%s error=%s",
                outcome.get("match_id"),
                outcome.get("upload_status"),
                outcome.get("upload_stage"),
                outcome.get("upload_failure_class"),
                outcome.get("successful_map_count"),
                outcome.get("failed_map_count"),
                outcome.get("uploaded_file_count"),
                outcome.get("upload_error_message"),
            )
        return payload_bundle

    @task(task_id="build_success_update_payloads", multiple_outputs=False)
    def build_success_update_payloads_task(
        payload_bundle: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        payloads = [
            dict(item)
            for item in (payload_bundle or {}).get("success_payloads") or []
            if isinstance(item, dict)
        ]
        logger.info("Prepared %d success status update payload(s) after upload isolation", len(payloads))
        return payloads

    @task(
        task_id="build_failure_update_payloads",
        multiple_outputs=False,
    )
    def build_failure_update_payloads_task(
        payload_bundle: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        payloads = [
            dict(item)
            for item in (payload_bundle or {}).get("failure_payloads") or []
            if isinstance(item, dict)
        ]
        logger.info("Prepared %d failure status update payload(s) after upload isolation", len(payloads))
        return payloads

    status_update_payload_bundle = build_status_update_payload_bundle_task(map_group_results)
    success_update_payloads = build_success_update_payloads_task(
        status_update_payload_bundle,
    )
    failure_update_payloads = build_failure_update_payloads_task(status_update_payload_bundle)

    update_success = update_processing_ops_success.expand_kwargs(success_update_payloads)

    update_failure = update_processing_ops_failure.override(
        trigger_rule="all_done"
    ).expand_kwargs(failure_update_payloads)

    @task(
        task_id="emit_match_outcome_summary",
        trigger_rule="all_done",
        multiple_outputs=False,
    )
    def emit_match_outcome_summary_task(
        grouped_results: List[Dict[str, Any]],
        payload_bundle: Dict[str, Any],
        batch_context_value: Dict[str, Any],
        **context,
    ) -> Dict[str, Any]:
        summary = summarize_multi_match_run_outcomes(
            grouped_results=grouped_results or [],
            status_update_payload_bundle=payload_bundle or {},
        )

        logger.info(
            "MATCH_RUN_FINAL_SUMMARY %s",
            json.dumps(summary, sort_keys=True),
        )
        outcome_evaluation = evaluate_final_outcome_mode(
            summary,
            outcome_mode=FINAL_OUTCOME_MODE,
            no_work_left=every_demo_already_processed(batch_context_value),
        )
        dag_run = context.get("dag_run")
        logical_date = context.get("logical_date")

        try:
            from tasks.shared.postgres_helper import get_postgres_hook

            status_updates = build_demo_download_status_updates(summary)
            if status_updates:
                assert_local_bronze_writes_enabled("fact_demo_download_status")

                hook = get_postgres_hook()
                conn = hook.get_conn()
                cursor = conn.cursor()
                try:
                    # The main DAG must NOT mark a
                    # split_routed match processed/demo_processed=true while
                    # a split group is outstanding -- the reconciler owns the
                    # terminal status for such matches (it waits for the
                    # strict DAG's merged-key success row in
                    # fact_demo_processing_ops AND main-DAG completion before
                    # flipping to 'processed'). So first read the current
                    # processing_status and skip (defer) split_routed matches
                    # entirely: writing any main-DAG outcome here would
                    # clobber the split state machine.
                    update_query = f"""
                        UPDATE {POSTGRES_SCHEMA}.fact_demo_download_status
                        SET
                            demo_processed = %s,
                            processing_status = %s,
                            demo_processed_at = CASE
                                WHEN %s THEN CURRENT_TIMESTAMP
                                ELSE demo_processed_at
                            END,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE hltv_match_id = %s
                    """
                    match_ids = [
                        int(status_update["match_id"])
                        for status_update in status_updates
                    ]
                    cursor.execute(
                        f"""
                        SELECT hltv_match_id, processing_status
                        FROM {POSTGRES_SCHEMA}.fact_demo_download_status
                        WHERE hltv_match_id = ANY(%s)
                        """,
                        (match_ids,),
                    )
                    current_statuses = {
                        int(row[0]): str(row[1] or "pending")
                        for row in cursor.fetchall()
                    }
                    appliable_updates, deferred = partition_split_routed_status_updates(
                        status_updates, current_statuses
                    )
                    for status_update in appliable_updates:
                        match_id = int(status_update["match_id"])
                        demo_processed = bool(status_update["demo_processed"])
                        cursor.execute(
                            update_query,
                            (
                                demo_processed,
                                status_update["processing_status"],
                                demo_processed,
                                match_id,
                            ),
                        )
                    conn.commit()
                    if deferred:
                        logger.info(
                            "Deferred %d split_routed match(es) from "
                            "fact_demo_download_status final update: %s",
                            len(deferred),
                            deferred,
                        )
                except Exception:
                    conn.rollback()
                    raise
                finally:
                    cursor.close()
                    conn.close()
                logger.info(
                    "Updated fact_demo_download_status for %d match outcome(s)",
                    len(status_updates),
                )
            else:
                logger.info("No fact_demo_download_status updates derived from final summary")
        except Exception as exc:
            logger.error(
                "Failed to update fact_demo_download_status from final outcome summary: %s",
                exc,
                exc_info=True,
            )
            raise

        if DEMO_FEEDBACK_WAKE_ENABLED:
            try:
                from tasks.shared.postgres_helper import get_postgres_hook

                feedback_request = build_demo_feedback_request(
                    source_dag_id=str(getattr(dag_run, "dag_id", "") or ""),
                    source_run_id=str(getattr(dag_run, "run_id", "") or ""),
                    reason=DEMO_FEEDBACK_WAKE_REASON,
                    summary=summary,
                    outcome_evaluation=outcome_evaluation,
                )
                hook = get_postgres_hook()
                conn = hook.get_conn()
                cursor = conn.cursor()
                try:
                    cursor.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS {POSTGRES_SCHEMA}.demo_feedback_requests (
                            request_id BIGSERIAL PRIMARY KEY,
                            source_dag_id TEXT NOT NULL,
                            source_run_id TEXT NOT NULL,
                            reason TEXT NOT NULL,
                            status TEXT NOT NULL DEFAULT 'pending',
                            attempts INTEGER NOT NULL DEFAULT 0,
                            lease_owner TEXT,
                            lease_until TIMESTAMPTZ,
                            payload JSONB,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            completed_at TIMESTAMPTZ,
                            last_error TEXT
                        )
                        """
                    )
                    cursor.execute(
                        f"""
                        CREATE UNIQUE INDEX IF NOT EXISTS uk_demo_feedback_requests_source_reason
                        ON {POSTGRES_SCHEMA}.demo_feedback_requests (source_dag_id, source_run_id, reason)
                        """
                    )
                    cursor.execute(
                        f"""
                        CREATE INDEX IF NOT EXISTS idx_demo_feedback_requests_status_lease
                        ON {POSTGRES_SCHEMA}.demo_feedback_requests (status, lease_until, created_at)
                        """
                    )
                    cursor.execute(
                        f"""
                        INSERT INTO {POSTGRES_SCHEMA}.demo_feedback_requests (
                            source_dag_id,
                            source_run_id,
                            reason,
                            status,
                            payload,
                            created_at,
                            updated_at
                        ) VALUES (%s, %s, %s, 'pending', %s::jsonb, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                        ON CONFLICT (source_dag_id, source_run_id, reason) DO NOTHING
                        """,
                        (
                            feedback_request["source_dag_id"],
                            feedback_request["source_run_id"],
                            feedback_request["reason"],
                            json.dumps(feedback_request["payload"], sort_keys=True),
                        ),
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                finally:
                    cursor.close()
                    conn.close()
                logger.info(
                    "Inserted demo feedback wake request for dag_id=%s run_id=%s reason=%s",
                    feedback_request["source_dag_id"],
                    feedback_request["source_run_id"],
                    feedback_request["reason"],
                )
            except Exception as exc:
                logger.error(
                    "Failed to insert demo feedback wake request: %s",
                    exc,
                    exc_info=True,
                )
                raise
        else:
            logger.info("Demo feedback wake insertion disabled (DEMO_FEEDBACK_WAKE_ENABLED=false)")

        if hasattr(logical_date, "isoformat"):
            logical_date_value = logical_date.isoformat()
        else:
            logical_date_value = str(logical_date or getattr(dag_run, "logical_date", "") or "")
        context_meta = {
            "dag_id": str(getattr(dag_run, "dag_id", "") or ""),
            "run_id": str(getattr(dag_run, "run_id", "") or ""),
            "logical_date": logical_date_value,
            "outcome_mode": FINAL_OUTCOME_MODE,
        }
        guardrail_snapshot = {}
        if isinstance(batch_context_value, dict):
            guardrail_snapshot = dict(batch_context_value.get("guardrail_snapshot") or {})
        observability_artifact = build_run_observability_artifact(
            summary=summary,
            status_update_payload_bundle=payload_bundle or {},
            guardrail_snapshot=guardrail_snapshot,
            context_meta=context_meta,
            outcome_evaluation=outcome_evaluation,
        )
        logger.info(
            "RUN_OBSERVABILITY_ARTIFACT %s",
            json.dumps(observability_artifact, sort_keys=True),
        )

        warning_message = outcome_evaluation.get("warning_message")
        if warning_message:
            logger.warning("%s", warning_message)

        failure_reason = outcome_evaluation.get("failure_reason")
        if outcome_evaluation.get("should_fail"):
            raise AirflowFailException(str(failure_reason or "Final outcome evaluation failed."))
        return summary

    # ==============================================================
    # STAGE 7: CLEANUP (Always runs, regardless of success/failure)
    # ==============================================================
    cleanup_per_demo = cleanup_local_staging_dir.override(
        trigger_rule="all_done"
    ).expand(
        conversion_result=processed_parquet,
    )

    cleanup_merged = cleanup_local_staging_dir.override(
        task_id="cleanup_merged_staging_dir",
        trigger_rule="all_done",
    )(
        conversion_result=merged_match_parquet,
    )
    run_outcome_summary = emit_match_outcome_summary_task(
        grouped_results=map_group_results,
        payload_bundle=status_update_payload_bundle,
        batch_context_value=batch_context,
    )

    # ==============================================================
    # DEPENDENCIES
    # ==============================================================
    # Stage 1: PostgreSQL metadata checks
    batch_context >> batch_demos_for_mapping >> match_key_mapping >> demos_with_match_keys

    # Stage 2: Parser execution
    demos_with_match_keys >> parser_context >> parser >> parser_result

    # Stage 3: Parse output -> enrich/clean parquet -> duplicate-demo check -> collect per-match map statuses
    parser_result >> processed_parquet
    processed_parquet >> landable_demos >> map_group_results
    map_group_results >> merge_inputs_for_run
    merge_inputs_for_run >> merged_match_parquet >> upload_result

    # Stage 5: Update PostgreSQL status with per-map success/failure visibility
    upload_result >> status_update_payload_bundle
    status_update_payload_bundle >> success_update_payloads >> update_success
    status_update_payload_bundle >> failure_update_payloads >> update_failure

    # Stage 6: Cleanup (runs always, regardless of success/failure)
    processed_parquet >> cleanup_per_demo
    merged_match_parquet >> cleanup_merged
    update_success >> cleanup_per_demo
    update_failure >> cleanup_per_demo
    update_success >> cleanup_merged
    update_failure >> cleanup_merged

    # Stage 7: Final run summary and optional strict/best-effort outcome gating
    cleanup_per_demo >> run_outcome_summary
    cleanup_merged >> run_outcome_summary


cs2_demo_processing_dag_databricks = cs2_demo_processing_databricks_pipeline()

