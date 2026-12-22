"""Strict backfill DAG for split map demos (p1/p2/p3...).

Input dag_run.conf:
{
  "match_id": 2389642,
  "map_group_key": "faze-vs-3dmax-m1-inferno",
  "s3_keys": [
    "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
    "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
    ...
  ]
}

This DAG:
1) Parses each split .dem from local paths using parser wrapper via BashOperator.
2) Loads all JSON outputs from split parts.
3) Reconciles rounds across splits and deduplicates events.
4) Applies strict checks on merged data.
5) Builds merged parquet outputs from split parser parquet files, enriches and cleans parquet.
6) Uploads parquet to MinIO.
7) Updates fact_demo_processing_ops (success only after the upload reported success)
   and performs cleanup.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shlex
import shutil
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Collection, Dict, List, Tuple

from airflow.decorators import task
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import dag
try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # pragma: no cover - Airflow 2 compatibility
    from airflow.operators.bash import BashOperator

from tasks.demo_processing_tasks_s3 import (
    enrich_and_clean_parquet_with_postgres,
    lookup_match_key,
    update_processing_ops_failure_s3 as update_processing_ops_failure,
    update_processing_ops_success_s3 as update_processing_ops_success,
)
from tasks.parquet_conversion_tasks import (
    cleanup_local_staging_dir,
    refuse_duplicate_demos,
    upload_parquet_to_minio,
)
from tasks.landing_check_contract import LANDING_CHECK_TASK_ID
from tasks.split_parser_output_contract import (
    detect_missing_split_parser_artifacts,
    list_available_split_parser_artifacts,
    outputs_include_parquet,
    required_parquet_files_from_json,
    resolve_parser_output_format,
)
from tasks.parser_payload_contract import (
    evaluate_split_parser_output_payload as evaluate_split_parser_output_payload_contract,
)
from tasks.split_parquet_candidate_normalizer import (
    normalize_split_candidate_parquet_directory,
)
from tasks.round_attempt_kills import KillCountInputError, most_kills_in_one_attempt
from tasks.shared.postgres_helper import get_postgres_hook
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure
from cs_data_pipeline.config.required_env import require_env
from cs_data_pipeline.utils.map_metadata import extract_demo_map_partition

logger = logging.getLogger(__name__)


PARSER_TIMEOUT = int(os.getenv("PARSER_TIMEOUT", "600"))
PARSER_BINARY = os.getenv("PARSER_BINARY_PATH", "/opt/airflow/parsers/parser.exe")
SPLIT_STRICT_PARSER_WRAPPER_SCRIPT = os.getenv(
    "SPLIT_STRICT_PARSER_WRAPPER_SCRIPT",
    "/opt/airflow/CS_data_pipeline/docker/parser_image/run_parser.py",
)
SPLIT_STRICT_PARSER_PYTHON_BIN = os.getenv("SPLIT_STRICT_PARSER_PYTHON_BIN", "python")
PARSER_SAMPLING_RATE = require_env("PARSER_SAMPLING_RATE")
PARSER_WEAPON_FIRE_SAMPLE = os.getenv("PARSER_WEAPON_FIRE_SAMPLE", "1")
PARSER_ENABLE_WEAPON_FIRES = os.getenv("PARSER_ENABLE_WEAPON_FIRES", "true")
PARSER_ENABLE_HIGH_VOLUME = os.getenv("PARSER_ENABLE_HIGH_VOLUME", "false")
PARSER_ENABLE_PLAYER_STATES = os.getenv("PARSER_ENABLE_PLAYER_STATES", "true")
PARSER_ENABLE_TEAM_STATES = os.getenv("PARSER_ENABLE_TEAM_STATES", "true")
PARSER_ENABLE_ECONOMY_EVENTS = os.getenv("PARSER_ENABLE_ECONOMY_EVENTS", "true")
PARSER_ENABLE_GAME_FLOW_EVENTS = os.getenv("PARSER_ENABLE_GAME_FLOW_EVENTS", "true")
PARSER_ENABLE_PLAYER_EVENTS = os.getenv("PARSER_ENABLE_PLAYER_EVENTS", "true")
PARSER_ENABLE_PRETTY = os.getenv("PARSER_ENABLE_PRETTY", "false")
PARSER_VERBOSE = os.getenv("PARSER_VERBOSE", "false")
PARSER_OUTPUT_FORMAT = resolve_parser_output_format(os.getenv("PARSER_OUTPUT_FORMAT", "both"))

# Staging base: SPLIT_STRICT_LOCAL_BASE wins. Without it the default is the
# container path, or (outside a container, on Windows) this checkout's own
# pipeline/temp/split_strict -- resolved from this file, not a machine path.
DEFAULT_SPLIT_STRICT_LOCAL_BASE = (
    str(Path(__file__).resolve().parents[1] / "temp" / "split_strict")
    if os.name == "nt"
    else "/opt/airflow/CS_data_pipeline/temp/split_strict"
)
LOCAL_BASE = Path(os.getenv("SPLIT_STRICT_LOCAL_BASE", DEFAULT_SPLIT_STRICT_LOCAL_BASE))

# Most kills one attempt of a round may hold (see `tasks.round_attempt_kills`).
MAX_KILLS_PER_ROUND = int(os.getenv("SPLIT_STRICT_MAX_KILLS_PER_ROUND", "10"))
SPLIT_STRICT_LOG_ERROR_LIMIT = int(os.getenv("SPLIT_STRICT_LOG_ERROR_LIMIT", "25"))
SPLIT_STRICT_MAX_SEQUENCE_DROP_SAMPLES = int(os.getenv("SPLIT_STRICT_MAX_SEQUENCE_DROP_SAMPLES", "5"))
# Kept CONSERVATIVELY false. This flag fires on any raw
# tick/round_num decrease found while walking merged rows table-by-table
# (`_find_sequence_drops`, still wired into the legacy JSON-side `reconcile_and_validate_split`
# report task below). With the overlap-aware round-map merge + tick-rebase now doing
# the real correctness work upstream (hard invariants asserted -- and RAISED on -- inside
# `normalize_split_candidate_parquet_directory` itself), a raw sequence-drop heuristic downstream
# of that is redundant at best and actively wrong under `SPLIT_STRICT_TICK_STRATEGY=null` (ticks
# are nulled out entirely, which this heuristic would read as an infinite "drop" -- see
# `_resolve_tick_strategy`). Flipping this on now would risk hard-failing CLEAN merged data on a
# stale, coarser check. Leaving it false is a deliberate choice, not an oversight: the checks that
# actually gate the load now are `validate_merged_control_parquet`'s continuity/kill/damage rules
# (below), which run on the MERGED parquet and ARE gated via
# SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS.
SPLIT_STRICT_FAIL_ON_SEQUENCE_DROP = (
    os.getenv("SPLIT_STRICT_FAIL_ON_SEQUENCE_DROP", "false").strip().lower() == "true"
)
# Flipped to default TRUE. This now gates `validate_merged` (the
# strict checks run on `control_parquet_merged/`, i.e. the parquet that is actually loaded) --
# see the `gate_validated_control_parquet_task` wiring below. Previously this defaulted false and
# gated only the JSON-side report-only merge, so even detected dirtiness (round continuity gaps,
# missing kill/plant, missing damage, too many kills in a round) was logged as a warning and the load
# proceeded anyway. Detected dirtiness must now block the load by default; set this to "false"
# only for an explicit best-effort/observability-only run.
SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS = (
    os.getenv("SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS", "true").strip().lower() == "true"
)
SPLIT_STRICT_SKIP_ON_PARSE_FAILURE = (
    os.getenv("SPLIT_STRICT_SKIP_ON_PARSE_FAILURE", "false").strip().lower() == "true"
)
SPLIT_STRICT_VALIDATION_LOG_TABLE = os.getenv(
    "SPLIT_STRICT_VALIDATION_LOG_TABLE",
    "hltv_metadata_bronze.fact_demo_split_merge_validation",
).strip()
REQUIRED_SPLIT_JSON_FILES = [
    "round_events.json",
    "kill_events.json",
    "damage_events.json",
    "grenade_events.json",
    "bomb_events.json",
    "weapon_fire_events.json",
    "flash_events.json",
    "event_index.json",
    "player_event_states.json",
    "player_states.json",
    "team_event_states.json",
    "team_states.json",
    "freeze_time_changed_events.json",
    "economy_events.json",
]
REQUIRED_SPLIT_JSON_FILES = [
    name.strip()
    for name in os.getenv(
        "SPLIT_STRICT_REQUIRED_JSON_FILES",
        ",".join(REQUIRED_SPLIT_JSON_FILES),
    ).split(",")
    if name.strip()
]
REQUIRED_SPLIT_PARQUET_FILES = required_parquet_files_from_json(REQUIRED_SPLIT_JSON_FILES)
REQUIRED_SPLIT_PARQUET_FILES = [
    name.strip()
    for name in os.getenv(
        "SPLIT_STRICT_REQUIRED_PARQUET_FILES",
        ",".join(REQUIRED_SPLIT_PARQUET_FILES),
    ).split(",")
    if name.strip()
]
SPLIT_STRICT_REQUIRE_JSON_MERGE = (
    os.getenv("SPLIT_STRICT_REQUIRE_JSON_MERGE", "true").strip().lower() == "true"
)

DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=15),
    "execution_timeout": timedelta(minutes=45),
    "queue": "demo_parsing",
    "on_failure_callback": notify_task_failure,
}


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _coerce_optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


_SPLIT_PART_NUM_RE = re.compile(r"-p(\d+)\.dem$", flags=re.IGNORECASE)

# Sentinel returned by `_split_part_num` when a key carries no `-pN.dem` token. Keeps such keys
# sorted to the end of `_sorted_split_keys` (existing behavior) without being mistaken for a real
# low part number by `_min_split_part_number`.
_UNKNOWN_SPLIT_PART_NUM = 9999


def _split_part_num(key: str) -> int:
    """Extract the actual `-pN` part number from a split demo S3 key/filename.

    Returns `_UNKNOWN_SPLIT_PART_NUM` when the key has no `-pN.dem` token (should not happen for
    keys that already passed the `.dem` filter in `prepare_split_parser_context_task`, but this
    stays defensive to match `_sorted_split_keys`'s prior inline behavior).
    """
    m = _SPLIT_PART_NUM_RE.search(key)
    return int(m.group(1)) if m else _UNKNOWN_SPLIT_PART_NUM


def _sorted_split_keys(keys: List[str]) -> List[str]:
    return sorted(keys, key=_split_part_num)


def _min_split_part_number(keys: List[str]) -> int:
    """Return the minimum actual `-pN` part number observed across `keys`.

    Used to detect a "missing -p1" orphan split set (e.g. only `-p2.dem`/`-p3.dem` exist because
    `-p1.dem` was never uploaded/found). Keys without a parseable `-pN` token do not count toward
    the minimum (see `_UNKNOWN_SPLIT_PART_NUM`).
    """
    part_nums = [n for n in (_split_part_num(k) for k in keys) if n != _UNKNOWN_SPLIT_PART_NUM]
    return min(part_nums) if part_nums else _UNKNOWN_SPLIT_PART_NUM


def _split_part_set_defect(keys: List[str]) -> str | None:
    """Detect ANY defect in a multi-key split part set's `-pN` tokens (review fix D).

    The original guard only rejected `min(part_num) > 1` (a missing `-p1`). That is one instance
    of a broader problem: `prepare_split_parser_context_task` assigns `part_number` by POSITION
    (`enumerate(keys, start=1)`) after `_sorted_split_keys` sorts by the parsed token, so ANY set
    whose tokens are not exactly the contiguous, unique sequence `1..len(keys)` gets silently
    renumbered as if it were contiguous -- the same corruption class the missing-p1 case targets,
    just with the gap/duplicate somewhere other than the front:

      - missing-MIDDLE (e.g. `[p1, p3]`, p2 lost): renumbered to `part_1, part_2` -- part_2's
        content is actually the map's real part 3, silently mislabeled.
      - DUPLICATE (e.g. `[p1, p1, p2]`): renumbered to `part_1, part_2, part_3` -- two copies of
        the same source part both get treated as distinct real parts.
      - a key that matches the `.dem` filter but carries NO valid `-pN` token (or an out-of-range
        one) inside an otherwise multi-key split set: silently sorted to the end by
        `_sorted_split_keys`'s `_UNKNOWN_SPLIT_PART_NUM` fallback and positionally renumbered as
        if it were a normal next part.

    Returns a distinct, greppable, human-readable defect reason string, or `None` if `keys`
    parses to a clean `1..len(keys)` contiguous, unique, fully-tokenized set.

    `len(keys) <= 1` is handled too (not just `>= 2`), preserving the pre-existing behavior for
    the degenerate lone-key case: a lone key WITH a known part number > 1 (e.g. a lone `-p2.dem`,
    the "3dmax-fokus dust2" case) is still a missing-p1 orphan and must be flagged here so it
    fails with this distinct reason rather than falling through to the caller's generic
    `len(keys) < 2` guard. A lone key with NO token at all (bo1 single demo, e.g.
    `team-a-vs-team-b.dem`) or a lone key at part number 1 (a genuinely single downloaded first
    part) are NOT defects -- both fall through to the caller's normal handling unchanged.

    This must run BEFORE `enumerate(keys, start=1)` renumbering in
    `prepare_split_parser_context_task`, and (per the caller's existing ordering) before the
    `len(keys) < 2` guard, so a lone orphaned `-p2` still fails with this specific reason.
    """
    if not keys:
        return None

    part_nums = [_split_part_num(k) for k in keys]

    if len(keys) == 1:
        # Degenerate lone-key case: no "set" to check for contiguity/duplicates/middle-gaps, but
        # a lone key with a KNOWN part number > 1 is still an orphan (missing -p1), matching the
        # pre-existing single-key orphan behavior. A tokenless lone key (bo1) or a lone -p1 key
        # are not defects here.
        only_num = part_nums[0]
        if only_num != _UNKNOWN_SPLIT_PART_NUM and only_num > 1:
            return (
                "missing_p1_orphan_split_set: split set is missing -p1.dem "
                f"(lowest observed part is -p{only_num}.dem across keys={keys})"
            )
        return None

    unknown_keys = [k for k, n in zip(keys, part_nums) if n == _UNKNOWN_SPLIT_PART_NUM]
    if unknown_keys:
        return (
            f"tokenless_key_in_split_set: key(s) {unknown_keys} have no valid -pN.dem token "
            f"but appear alongside other split keys={keys}"
        )

    n = len(part_nums)
    expected = list(range(1, n + 1))
    if sorted(part_nums) == expected:
        return None

    if len(set(part_nums)) != n:
        # At least one part number repeats (e.g. [1, 1, 2]).
        counts: Dict[int, int] = defaultdict(int)
        for p in part_nums:
            counts[p] += 1
        dupes = sorted(p for p, count in counts.items() if count > 1)
        return f"duplicate_part_number_in_split_set: duplicate part number(s) {dupes} across keys={keys}"

    if min(part_nums) > 1:
        return (
            "missing_p1_orphan_split_set: split set is missing -p1.dem "
            f"(lowest observed part is -p{min(part_nums)}.dem across keys={keys})"
        )

    # Unique part numbers, no duplicates, starts at 1, but not contiguous 1..N -- a middle part is
    # missing (e.g. [1, 3] for a 2-key set, or [1, 2, 4] for a 3-key set).
    missing = sorted(set(expected) - set(part_nums))
    return (
        f"missing_middle_part_in_split_set: split set is missing part number(s) {missing} "
        f"(observed part numbers {sorted(part_nums)} across keys={keys})"
    )


def _event_key_fields(table_name: str) -> Tuple[str, ...]:
    # NOTE on scope of these corrections, split by whether the table is in `strict_tables`
    # (see the JSON dedup loop in reconcile_and_validate_split_task below, which calls this
    # function and dedupes via `row.get(f)` with no `dedupe_enabled` guard):
    #
    #   (a) event_index.json / player_event_states.json / team_event_states.json are NOT in
    #       `strict_tables` today, so these three entries are inert / have no behavioral effect
    #       right now. They are kept name-correct and in parity with the normalizer's
    #       _event_key_fields map (see dags/tasks/split_parquet_candidate_normalizer.py) only so
    #       they are already correct if/when those tables are added to `strict_tables`. Pure
    #       name/parity fix for those three, not a scope change.
    #
    #   (b) round_events.json / damage_events.json / grenade_events.json (and the other
    #       strict_tables entries) ARE processed by that dedup loop, so correcting their field
    #       names here actively changes the dedup-key composition for those tables — this is a
    #       real behavioral fix, not a no-op. See round_events.json below for a concrete case
    #       (latent over-dedup fixed by no longer falling through to the ("tick","round_num")
    #       default).
    mapping = {
        # round_events has no `tick` column (only start_tick/end_tick). Previously this table
        # fell through to the default ("tick", "round_num") key below, which evaluates to just
        # round_num (tick is always missing/None), so any two distinct round_events rows sharing
        # a round_num were silently collapsed into one (latent over-dedup). Keying on
        # (round_num, start_tick, end_tick, winner_team) fixes this.
        "round_events.json": ("round_num", "start_tick", "end_tick", "winner_team"),
        "kill_events.json": ("tick", "round_num", "killer_steam_id", "victim_steam_id", "weapon_type"),
        "damage_events.json": ("tick", "round_num", "attacker_steam_id", "victim_steam_id", "health_damage"),
        "grenade_events.json": ("tick", "round_num", "thrower_steam_id", "grenade_type", "projectile_id"),
        "flash_events.json": ("tick", "round_num", "flasher_steam_id", "flashed_steam_id"),
        "weapon_fire_events.json": ("tick", "round_num", "shooter_steam_id", "weapon_type"),
        "bomb_events.json": ("tick", "round_num", "event_type", "player_steam_id"),
        "event_index.json": ("event_id",),
        "player_event_states.json": ("event_id", "steam_id_64"),
        "player_states.json": ("tick", "round_num", "steam_id_64"),
        "team_event_states.json": ("event_id", "team"),
        "team_states.json": ("tick", "round_num", "team"),
        "freeze_time_changed_events.json": ("tick", "round_num", "old_is_freezetime", "new_is_freezetime"),
        "economy_events.json": ("tick", "round_num", "event_type", "player_steam_id", "item_type"),
    }
    return mapping.get(table_name, ("tick", "round_num"))


def _extract_map_partition(map_group_key: str) -> int:
    return extract_demo_map_partition(map_group_key)


def _demo_input_base_dir() -> Path:
    """Directory relative demo keys are resolved under (``SPLIT_STRICT_DEMO_INPUT_BASE_DIR``).

    The path as the Airflow worker sees it. Read when a task runs: the task that needs it fails
    naming the variable.
    """
    return Path(require_env("SPLIT_STRICT_DEMO_INPUT_BASE_DIR"))


def _resolve_split_demo_input_path(path_or_key: str) -> str:
    """Resolve split demo input from absolute path, s3:// URI, or relative key."""
    raw_value = str(path_or_key or "").strip()
    if not raw_value:
        return ""

    candidate = raw_value
    if candidate.startswith("s3://"):
        without_scheme = candidate[5:]
        slash_idx = without_scheme.find("/")
        candidate = without_scheme[slash_idx + 1 :] if slash_idx >= 0 else ""
    candidate = candidate.strip()
    if not candidate:
        return ""

    if os.path.isabs(candidate):
        return candidate
    candidate = candidate.lstrip("/\\")
    return str((_demo_input_base_dir() / candidate).as_posix())


def _build_split_parser_bash_command(parse_meta: Dict[str, Any]) -> str:
    """Build bash script that parses split parts from local demo paths into part directories."""
    match_id = int(parse_meta["match_id"])
    part_specs = parse_meta.get("part_specs") or []
    failures_file = str(parse_meta["parse_failures_file"])
    parser_output_format = resolve_parser_output_format(
        str(parse_meta.get("parser_output_format") or PARSER_OUTPUT_FORMAT)
    )

    command_lines = [
        "set -euo pipefail",
        f'FAILURES_FILE={shlex.quote(failures_file)}',
        'rm -f "$FAILURES_FILE"',
        'touch "$FAILURES_FILE"',
    ]

    parser_env = {
        "PARSER_BINARY": PARSER_BINARY,
        "PARSER_OUTPUT_FORMAT": parser_output_format,
        "PARSER_TIMEOUT": str(PARSER_TIMEOUT),
        "PARSER_SAMPLING_RATE": PARSER_SAMPLING_RATE,
        "PARSER_WEAPON_FIRE_SAMPLE": PARSER_WEAPON_FIRE_SAMPLE,
        "PARSER_ENABLE_WEAPON_FIRES": PARSER_ENABLE_WEAPON_FIRES,
        "PARSER_ENABLE_HIGH_VOLUME": PARSER_ENABLE_HIGH_VOLUME,
        "PARSER_ENABLE_PLAYER_STATES": PARSER_ENABLE_PLAYER_STATES,
        "PARSER_ENABLE_TEAM_STATES": PARSER_ENABLE_TEAM_STATES,
        "PARSER_ENABLE_ECONOMY_EVENTS": PARSER_ENABLE_ECONOMY_EVENTS,
        "PARSER_ENABLE_GAME_FLOW_EVENTS": PARSER_ENABLE_GAME_FLOW_EVENTS,
        "PARSER_ENABLE_PLAYER_EVENTS": PARSER_ENABLE_PLAYER_EVENTS,
        "PARSER_ENABLE_PRETTY": PARSER_ENABLE_PRETTY,
        "PARSER_VERBOSE": PARSER_VERBOSE,
        "PYTHONUNBUFFERED": "1",
    }

    for spec in part_specs:
        part_number = int(spec["part_number"])
        demo_path = str(spec.get("demo_input_path") or "").strip()
        if not demo_path:
            demo_path = _resolve_split_demo_input_path(str(spec.get("demo_s3_uri") or ""))
        if not demo_path:
            demo_path = _resolve_split_demo_input_path(str(spec.get("s3_key") or ""))
        if not demo_path:
            raise ValueError(f"Missing demo input path for part {part_number}")
        output_dir = str(spec["output_dir"])

        env_pairs = {
            **parser_env,
            "DEMO_FILE_PATH": demo_path,
            "MATCH_ID": str(match_id),
            "LOCAL_OUTPUT_DIR": output_dir,
        }
        env_prefix = " ".join(f"{key}={shlex.quote(value)}" for key, value in env_pairs.items())
        command_lines.extend(
            [
                f'echo "Parsing split part {part_number}: {demo_path}"',
                (
                    f"if ! {env_prefix} "
                    f"{shlex.quote(SPLIT_STRICT_PARSER_PYTHON_BIN)} "
                    f"{shlex.quote(SPLIT_STRICT_PARSER_WRAPPER_SCRIPT)}; then"
                ),
                f'  echo {shlex.quote(f"part_{part_number}|{demo_path}")} >> "$FAILURES_FILE"',
                "fi",
            ]
        )

    return "\n".join(command_lines)


def _extract_positive_round_bounds(part_dir: Path) -> Tuple[int, int] | None:
    """Extract min/max positive round numbers from a split part."""
    candidates = ["kill_events.json", "round_events.json"]
    for filename in candidates:
        path = part_dir / filename
        if not path.exists():
            continue
        rows = json.loads(path.read_text(encoding="utf-8"))
        round_nums: List[int] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            rn = _to_int(row.get("round_num"), 0)
            if rn > 0:
                round_nums.append(rn)
        if round_nums:
            return min(round_nums), max(round_nums)
    return None


def _find_sequence_drops(rows: List[Dict[str, Any]], field: str, sample_limit: int) -> List[Dict[str, int]]:
    """Find points where a numeric field drops after increasing/non-decreasing progression."""
    drops: List[Dict[str, int]] = []
    prev_val: int | None = None
    prev_idx: int | None = None
    for idx, row in enumerate(rows):
        if not isinstance(row, dict):
            continue
        current = _to_int(row.get(field), 0)
        if current <= 0:
            continue
        if prev_val is not None and current < prev_val:
            drops.append(
                {
                    "from_idx": int(prev_idx or 0),
                    "to_idx": idx,
                    "from_value": prev_val,
                    "to_value": current,
                }
            )
            if len(drops) >= sample_limit:
                break
        prev_val = current
        prev_idx = idx
    return drops


def _read_parquet_rows(parquet_path: Path) -> List[Dict[str, Any]]:
    """Read a parquet file into a list of plain dicts (small split-map tables only)."""
    import pyarrow.parquet as pq

    if not parquet_path.exists():
        return []
    table = pq.read_table(parquet_path)
    return table.to_pylist()


def _check_merged_round_content(
    rows_by_table: Dict[str, List[Dict[str, Any]]],
    *,
    max_kills_per_round: int,
    missing_rounds: Collection[int] = (),
) -> Tuple[List[str], List[str], Dict[str, List[int]], set[int]]:
    """Shared per-round strict content checker (review fix A + C5).

    Used by BOTH `validate_merged_control_parquet` (gates the load, runs on the merged parquet
    that is actually loaded) and `reconcile_and_validate_split_task` (report-only, runs on the
    separate JSON merge). Extracted here to a single implementation so the two paths cannot
    silently diverge again the way they had before this fix (see history: `_event_key_fields`
    drifting between the JSON dedup loop and the normalizer, and these same per-round rules
    living as two separately-hand-maintained copies).

    IF YOU EDIT THIS FUNCTION: it changes both the gating path and the report-only path
    simultaneously. That is intentional -- keep them in sync. Do not re-fork this logic back into
    either call site.

    `rows_by_table` keys are the short table names read below (not full JSON/parquet filenames)
    mapping to a normalized list of `{"round_num": int, ...}` dicts already carrying at least
    `round_num`, for `bomb_events` `event_type`, for `kill_events` the columns the per-attempt
    count reads (see `tasks.round_attempt_kills`; a missing one is an error) and for
    `round_events` `start_tick`/`end_tick`. An empty/absent `rounds_seen` (no positive
    round_num rows in ANY of the four tables) is intentionally NOT treated as an error here --
    callers that need fail-closed-on-empty behavior (see `validate_merged_control_parquet`) must
    check the returned `rounds_seen` themselves, since "no rows at all" and "no rows for the
    report-only JSON merge on some upstream partial state" warrant different handling per caller.

    Rule classification (review fix A): round-number continuity gaps and more than
    `max_kills_per_round` kills in one attempt of a round are true DIRTINESS signals (round
    misnumbering/duplication from the overlap-merge bug, or a corrupted/inflated round) -- these
    stay BLOCKING errors. A round with
    no damage event, or a round with neither a kill nor a bomb plant, are data-COMPLETENESS
    heuristics: a legitimate round can end in a knife round, a save round, or a bomb-timeout with
    no recorded kill/plant/damage row. Hard-blocking the whole map on those two heuristics
    false-rejects clean maps, so they are returned as WARNINGS (collected/logged, non-blocking)
    instead of errors.

    `missing_rounds` are the round numbers the merge reports as recorded by no part; only those
    gaps pass the continuity check.

    Returns `(errors, warnings, round_counts, rounds_seen)`.
    """
    kills: Dict[int, int] = defaultdict(int)
    plants: Dict[int, int] = defaultdict(int)
    damages: Dict[int, int] = defaultdict(int)
    grenades: Dict[int, int] = defaultdict(int)
    rounds_seen: set[int] = set()

    for row in rows_by_table.get("kill_events", []):
        rn = _to_int(row.get("round_num"), 0)
        if rn > 0:
            rounds_seen.add(rn)
            kills[rn] += 1
    for row in rows_by_table.get("damage_events", []):
        rn = _to_int(row.get("round_num"), 0)
        if rn > 0:
            rounds_seen.add(rn)
            damages[rn] += 1
    for row in rows_by_table.get("grenade_events", []):
        rn = _to_int(row.get("round_num"), 0)
        if rn > 0:
            rounds_seen.add(rn)
            grenades[rn] += 1
    for row in rows_by_table.get("bomb_events", []):
        rn = _to_int(row.get("round_num"), 0)
        if rn > 0:
            rounds_seen.add(rn)
            if str(row.get("event_type", "")).lower() == "plant":
                plants[rn] += 1

    errors: List[str] = []
    warnings: List[str] = []

    try:
        attempt_kills = most_kills_in_one_attempt(
            rows_by_table.get("kill_events", []), rows_by_table.get("round_events", [])
        )
    except KillCountInputError as exc:
        errors.append(str(exc))
        attempt_kills = {}

    if rounds_seen:
        min_r = min(rounds_seen)
        max_r = max(rounds_seen)
        missing = [
            r for r in range(min_r, max_r + 1) if r not in rounds_seen and r not in missing_rounds
        ]
        if missing:
            errors.append(f"Round continuity gaps in merged parquet: {missing}")

        for rn in range(min_r, max_r + 1):
            if rn not in rounds_seen:
                continue
            # C2 (review nit): read counts with `.get(rn, 0)` rather than the defaultdict
            # subscript so a lookup for a round with zero kills/plants/damages does NOT insert a
            # spurious zero-valued key -- that insertion was polluting `round_counts` below
            # (e.g. `kill_rounds` would wrongly list rounds that had zero kills, once this loop
            # had merely READ `kills[rn]` for them).
            kill_count = kills.get(rn, 0)
            plant_count = plants.get(rn, 0)
            damage_count = damages.get(rn, 0)
            most_kills = attempt_kills.get(rn, 0)
            if most_kills > max_kills_per_round:
                errors.append(f"Round {rn}: kill count {most_kills} > {max_kills_per_round}")
            if kill_count == 0 and plant_count == 0:
                warnings.append(f"Round {rn}: missing kill OR plant")
            if damage_count < 1:
                warnings.append(f"Round {rn}: missing damage event")

    round_counts = {
        "rounds_seen": sorted(rounds_seen),
        "kill_rounds": sorted(kills.keys()),
        "damage_rounds": sorted(damages.keys()),
        "grenade_rounds": sorted(grenades.keys()),
        "plant_rounds": sorted(plants.keys()),
    }
    return errors, warnings, round_counts, rounds_seen


def validate_merged_control_parquet(
    control_result: Dict[str, Any],
    *,
    max_kills_per_round: int = MAX_KILLS_PER_ROUND,
) -> Dict[str, Any]:
    """Run the strict split-merge checks on the parquet that will actually be loaded.

    This is the re-sequenced flow: validation now runs on
    `control_parquet_merged/` -- the SAME merged parquet directory that
    `enrich_and_clean_parquet_with_postgres` / `upload_parquet_to_minio` consume -- instead of
    the separate, report-only JSON merge previously built by `reconcile_and_validate_split_task`.
    That JSON-side merge duplicated (and could disagree with) the parquet-side merge produced by
    `normalize_split_candidate_parquet_directory`, so a passing JSON report gave no guarantee
    about what was actually loaded. Structural invariants (dense round numbering, no warmup rows,
    event_id uniqueness/1:1 join) are hard-asserted inside the normalizer itself, but that raise
    is CAUGHT by `build_split_control_parquet_payload` and converted into `success=False` on
    `control_result` rather than propagated as an exception into this task -- so this function
    treats `success=False` as not-passed (see the early-return below) rather than assuming the
    normalizer's invariants were never violated. It also re-checks the CONTENT-level strict rules
    that the normalizer does not enforce -- via the shared `_check_merged_round_content` (review
    fix A / C5; also used by `reconcile_and_validate_split_task`, keep them in sync): true
    dirtiness signals (round continuity gaps, more than max_kills_per_round kills in one attempt
    of a round, or kill rows that do not allow that count) BLOCK as errors, while
    data-completeness heuristics (a round missing a damage event, or missing both a kill and a
    bomb plant -- which a legitimate knife/save/bomb-timeout round can do) are demoted to
    non-blocking warnings so a clean map with an unusual-but-valid round is not falsely rejected.
    Separately, and fail-closed regardless of those rules: a merged parquet directory that is
    empty or missing despite `control_result["success"]` being True is always a blocking error.
    """
    errors: List[str] = []
    warnings: List[str] = []

    # C3 (review nit): default to `False` (not-succeeded) when `success` is absent, not
    # `True`. This function's whole purpose is a fail-closed gate immediately upstream of
    # enrich/upload; trusting an ABSENT key as success silently admits a malformed
    # `control_result` (e.g. a caller that forgot to set `success` at all) instead of refusing to
    # load it. The normal success path always sets `success=True` explicitly (see
    # `build_split_control_parquet_payload`), so this default only changes behavior for a
    # control_result that never set the key -- which should never be trusted anyway.
    if not bool(control_result.get("success", False)):
        errors.append(
            "control_parquet_missing: "
            f"{control_result.get('error_message') or 'merged control parquet was not produced'}"
        )
        return {
            "success": True,
            "passed": False,
            "match_id": control_result.get("match_id"),
            "map_partition": control_result.get("map_partition"),
            "dem_file_key": control_result.get("dem_file_key"),
            "dem_file": control_result.get("dem_file_key"),
            "map_group_key": control_result.get("map_group_key"),
            "run_dir": control_result.get("run_dir"),
            "local_parquet_path": control_result.get("local_parquet_path"),
            "control_parquet_path": control_result.get("control_parquet_path"),
            "report_path": None,
            "round_counts": {},
            "errors": errors,
            "warnings": warnings,
        }

    merged_dir_raw = (
        control_result.get("control_parquet_path")
        or control_result.get("local_parquet_dir")
        or control_result.get("local_parquet_path")
    )
    merged_dir = Path(str(merged_dir_raw or ""))

    # A missing kill table would read as "no kills" and pass the kill count.
    if not (merged_dir / "kill_events.parquet").is_file():
        errors.append("Kill count input missing: kill_events.parquet is not in the merged parquet")

    rows_by_table = {
        "round_events": _read_parquet_rows(merged_dir / "round_events.parquet"),
        "kill_events": _read_parquet_rows(merged_dir / "kill_events.parquet"),
        "damage_events": _read_parquet_rows(merged_dir / "damage_events.parquet"),
        "grenade_events": _read_parquet_rows(merged_dir / "grenade_events.parquet"),
        "bomb_events": _read_parquet_rows(merged_dir / "bomb_events.parquet"),
    }
    missing_rounds = list(
        (control_result.get("split_normalization_stats") or {}).get("missing_rounds") or []
    )
    if missing_rounds:
        warnings.append(f"Rounds recorded by no split part, left as gaps: {missing_rounds}")
    content_errors, content_warnings, round_counts, rounds_seen = _check_merged_round_content(
        rows_by_table,
        max_kills_per_round=max_kills_per_round,
        missing_rounds=missing_rounds,
    )
    errors.extend(content_errors)
    warnings.extend(content_warnings)

    if not rounds_seen:
        # Fail closed: an upstream `success=True` flag only means the merge step ran without
        # raising -- it does NOT guarantee `control_parquet_merged/` actually contains rows. If
        # every read above came back empty (directory missing, files missing, or all tables
        # empty/zero positive-round rows), do not silently pass an empty/dirty load through the
        # gate. This is the last check before `enrich_and_clean_parquet_with_postgres` /
        # `upload_parquet_to_minio` consume this exact directory. This is intentionally NOT part
        # of `_check_merged_round_content` (see its docstring) since the report-only JSON path
        # does not need this exact fail-closed wording/behavior.
        errors.append(
            "Merged parquet has no positive-round rows (empty or missing under "
            f"{merged_dir}); refusing to load."
        )

    passed = not errors
    report = {
        "match_id": control_result.get("match_id"),
        "map_group_key": control_result.get("map_group_key"),
        "map_partition": control_result.get("map_partition"),
        "dem_file_key": control_result.get("dem_file_key"),
        "control_parquet_path": str(merged_dir),
        "round_counts": round_counts,
        "errors": errors,
        "warnings": warnings,
        "passed": passed,
    }

    report_path: str | None = None
    run_dir_raw = control_result.get("run_dir")
    if run_dir_raw:
        report_path_obj = Path(str(run_dir_raw)) / "split_strict_merged_validation_report.json"
        try:
            report_path_obj.write_text(json.dumps(report, indent=2), encoding="utf-8")
            report_path = str(report_path_obj)
        except OSError:
            logger.warning(
                "Failed to write merged-parquet validation report to %s", report_path_obj, exc_info=True
            )

    if not passed:
        error_preview = errors[:SPLIT_STRICT_LOG_ERROR_LIMIT]
        logger.error(
            "Strict split validation (on MERGED parquet) errors (%d total, showing %d): %s",
            len(errors),
            len(error_preview),
            error_preview,
        )

    return {
        "success": True,
        "passed": passed,
        "match_id": control_result.get("match_id"),
        "map_partition": control_result.get("map_partition"),
        "dem_file_key": control_result.get("dem_file_key"),
        "dem_file": control_result.get("dem_file_key"),
        "map_group_key": control_result.get("map_group_key"),
        "run_dir": control_result.get("run_dir"),
        "local_parquet_path": control_result.get("local_parquet_path"),
        "control_parquet_path": str(merged_dir),
        "report_path": report_path,
        "round_counts": round_counts,
        "errors": errors,
        "warnings": warnings,
    }


def evaluate_split_parser_output_payload(
    parse_meta: Dict[str, Any],
    *,
    retry_attempts: int = 3,
    sleep_seconds: int = 3,
) -> Dict[str, Any]:
    return evaluate_split_parser_output_payload_contract(
        parse_meta,
        parser_output_format_default=PARSER_OUTPUT_FORMAT,
        required_json_files=REQUIRED_SPLIT_JSON_FILES,
        required_parquet_files=REQUIRED_SPLIT_PARQUET_FILES,
        require_json_merge=SPLIT_STRICT_REQUIRE_JSON_MERGE,
        detect_missing_artifacts=detect_missing_split_parser_artifacts,
        list_available_artifacts=list_available_split_parser_artifacts,
        map_partition_from_group_key=_extract_map_partition,
        retry_attempts=retry_attempts,
        sleep_seconds=sleep_seconds,
        log_error_limit=SPLIT_STRICT_LOG_ERROR_LIMIT,
        logger=logger,
    )


def require_successful_upload(upload_result: Dict[str, Any]) -> Dict[str, Any]:
    """Return `upload_result` if the upload reports success, else fail the task.

    `upload_parquet_to_minio` reports a failed write in its return value (`success=False`)
    and does not raise, so the upload task itself succeeds. Anything but `success=True`
    counts as a failed upload.
    """
    if not isinstance(upload_result, dict) or upload_result.get("success") is not True:
        detail = upload_result.get("error_message") if isinstance(upload_result, dict) else None
        raise AirflowFailException(
            f"Split upload did not succeed: {detail or 'no success reported'}"
        )
    return upload_result


def build_split_control_parquet_payload(
    parse_meta: Dict[str, Any],
    validation_meta: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    """Build parquet-native control payload for split strict load path."""
    validation = validation_meta if isinstance(validation_meta, dict) else {}
    map_partition = _coerce_optional_int(validation.get("map_partition"))
    if map_partition is None:
        map_partition = int(parse_meta.get("map_partition") or 0)

    dem_file_key = str(
        validation.get("dem_file_key")
        or validation.get("dem_file")
        or parse_meta.get("dem_file_key")
        or ""
    ).strip()

    payload: Dict[str, Any] = {
        "success": True,
        "match_id": int(parse_meta["match_id"]),
        "dem_file_key": dem_file_key,
        "map_partition": map_partition,
        "map_group_key": str(parse_meta.get("map_group_key") or ""),
        "run_dir": str(parse_meta.get("run_dir") or ""),
        "local_json_path": str(validation.get("local_json_path") or ""),
        "report_path": str(validation.get("report_path") or ""),
        "passed": bool(validation.get("passed", True)),
        "errors": list(validation.get("errors") or []),
        "warnings": list(validation.get("warnings") or []),
        "error_message": None,
    }

    parser_output_format = str(parse_meta.get("parser_output_format") or PARSER_OUTPUT_FORMAT)
    if not outputs_include_parquet(parser_output_format):
        error_message = (
            "Split parser output format does not include parquet files required for load: "
            f"{parser_output_format}"
        )
        local_parquet_path = str(parse_meta.get("local_parquet_path") or parse_meta.get("run_dir") or "")
        payload.update(
            {
                "success": False,
                "local_parquet_dir": local_parquet_path,
                "local_parquet_path": local_parquet_path,
                "parquet_files": [],
                "error_message": error_message,
            }
        )
        return payload

    try:
        control_output_dir = Path(parse_meta["run_dir"]) / "control_parquet_merged"
        normalized = normalize_split_candidate_parquet_directory(
            part_dirs=parse_meta.get("part_dirs") or [],
            output_dir=control_output_dir,
            required_parquet_files=REQUIRED_SPLIT_PARQUET_FILES,
        )
        local_parquet_dir = str(normalized["candidate_parquet_path"])
        parquet_files = [
            str((control_output_dir / table_name).resolve())
            for table_name in normalized.get("tables_written") or []
        ]
        if not parquet_files:
            parquet_files = [str(path.resolve()) for path in sorted(control_output_dir.glob("*.parquet"))]

        payload.update(
            {
                "success": True,
                "local_parquet_dir": local_parquet_dir,
                "local_parquet_path": local_parquet_dir,
                "control_parquet_path": local_parquet_dir,
                "parquet_files": parquet_files,
                "split_segment_offsets": list(normalized.get("segment_offsets") or []),
                "split_row_counts": dict(normalized.get("row_counts") or {}),
                "split_normalization_stats": dict(normalized.get("normalization_stats") or {}),
                "error_message": None,
            }
        )
    except Exception as exc:
        local_parquet_path = str(parse_meta.get("local_parquet_path") or parse_meta.get("run_dir") or "")
        error_message = (
            "Failed to prepare split strict control parquet payload: "
            f"{type(exc).__name__}:{exc}"
        )
        payload.update(
            {
                "success": False,
                "local_parquet_dir": local_parquet_path,
                "local_parquet_path": local_parquet_path,
                "parquet_files": [],
                "error_message": error_message,
            }
        )
        logger.error(
            "Failed to normalize split strict control parquet for match_id=%s dem_file_key=%s: %s",
            payload["match_id"],
            payload["dem_file_key"],
            exc,
            exc_info=True,
        )

    return payload


@dag(
    dag_id="cs2_demo_processing_split_strict_backfill",
    description="Strict parse + reconcile for split p{X} map demos",
    schedule=None,
    start_date=datetime(2025, 12, 9),
    catchup=False,
    max_active_runs=10,
    tags=["cs2", "demo", "split", "strict", "backfill"],
    default_args=DEFAULT_ARGS,
    on_failure_callback=notify_dag_failure,
)
def cs2_demo_processing_split_strict_backfill_pipeline():
    @task(task_id="check_s3_already_processed", multiple_outputs=False)
    def check_split_map_already_processed_task(**context) -> int:
        """Check processing ops for merged split-map key and prime XCom keys for shared tasks."""
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run else {}

        match_id = conf.get("match_id")
        map_group_key = conf.get("map_group_key")
        if not match_id or not map_group_key:
            raise AirflowFailException("split strict dag requires match_id and map_group_key in dag_run.conf")

        match_id = int(match_id)
        dem_file_key = f"{map_group_key}.dem"
        s3_key = f"{match_id}/{dem_file_key}"

        hook = get_postgres_hook()
        query = """
            SELECT demo_processing_key, demo_parsed_at
            FROM hltv_metadata_bronze.fact_demo_processing_ops
            WHERE hltv_match_id = %s
              AND dem_file_s3_key = %s
              AND parser_status = 'success'
            ORDER BY demo_processing_key DESC
            LIMIT 1
        """
        existing = hook.get_first(query, parameters=(match_id, dem_file_key))
        if existing:
            raise AirflowSkipException(
                f"Split map {dem_file_key} (match {match_id}) already processed at {existing[1]}"
            )

        ti = context.get("ti") or context.get("task_instance")
        if ti:
            ti.xcom_push(key="s3_key", value=s3_key)
            ti.xcom_push(key="dem_file_key", value=dem_file_key)

        return match_id

    @task(task_id="prepare_split_parser_context", multiple_outputs=False)
    def prepare_split_parser_context_task(**context) -> Dict[str, Any]:
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run else {}

        match_id = conf.get("match_id")
        map_group_key = conf.get("map_group_key")
        s3_keys = conf.get("s3_keys") or []

        if not match_id or not map_group_key or not isinstance(s3_keys, list) or not s3_keys:
            raise AirflowFailException("split strict dag requires match_id, map_group_key, s3_keys[] in dag_run.conf")

        keys = _sorted_split_keys([str(k) for k in s3_keys if str(k).lower().endswith(".dem")])

        # `part_dirs`/`part_specs` below assign
        # part_number by POSITION (`enumerate(keys, start=1)`), trusting that the sorted key set
        # is exactly the contiguous, unique sequence `-p1..-pN`. The original guard here only
        # caught a missing `-p1` (`min(part_num) > 1`); it did NOT catch a missing-MIDDLE set
        # (e.g. `[p1, p3]`, p2 lost) or a DUPLICATE set (e.g. `[p1, p1, p2]`) -- both still pass
        # and get positionally renumbered as if contiguous, silently mislabeling a part by one (or
        # more) slots, which is the same corruption class it targets. `_split_part_set_defect`
        # asserts full contiguity+uniqueness (`sorted(part_nums) == 1..len(keys)`) on the ACTUAL
        # `-pN` token of every key (not position), including catching a `.dem` key that carries no
        # valid `-pN` token at all when it appears alongside other split keys, and fails with a
        # distinct, greppable reason naming the specific defect (missing-p1 / missing-middle /
        # duplicate / tokenless-key) instead of renumbering from 1. This check runs BEFORE the
        # `len(keys) < 2` guard below so that a lone orphaned `-p2` still fails with this specific
        # reason rather than the generic "at least 2 split keys" message. It does not fire for a
        # normal p1[,p2[,p3]] set, and does not affect bo1 demos (a lone tokenless `.dem` key falls
        # through unchanged to the `len(keys) < 2` / normal single-demo handling).
        split_set_defect = _split_part_set_defect(keys)
        if split_set_defect:
            # C4 (review accuracy note): this raise DOES mark the demo failed end-to-end (the
            # task fails -> `update_processing_ops_failure_s3` runs via trigger_rule="one_failed"
            # -> `fact_demo_processing_ops` gets a failure row), but the distinct defect reason
            # string above (e.g. "missing_p1_orphan_split_set" / "missing_middle_part_in_split_set"
            # / "duplicate_part_number_in_split_set" / "tokenless_key_in_split_set") is NOT
            # threaded through into that Postgres row. `update_processing_ops_failure_s3` is
            # invoked argless in this DAG's wiring (see `update_failure = update_failure()` below)
            # and its own fallback logic (reading `parse_parser_output`/other task_ids that do not
            # exist in this DAG) cannot recover this specific message from an
            # AirflowFailException raised here -- so Postgres records the generic
            # "Pipeline failed before final load" and this defect reason lives ONLY in the Airflow
            # task logs / exception message. Wiring the specific reason into
            # `fact_demo_processing_ops` would require changing `update_processing_ops_failure_s3`
            # in `tasks/demo_processing_tasks_s3.py`, which is shared by other DAGs and out of
            # scope for this fix -- greppable investigation of an orphan-set failure today means
            # reading this task's logs, not querying Postgres.
            raise AirflowFailException(
                f"{split_set_defect}. split key set for match_id={match_id} "
                f"map_group_key={map_group_key} keys={keys}. Refusing to positionally renumber "
                "this set; it requires manual investigation before it can be merged."
            )

        if len(keys) < 2:
            raise AirflowFailException("split strict dag expects at least 2 split keys (p1/p2...)")

        run_id = uuid.uuid4().hex[:8]
        run_dir = LOCAL_BASE / f"{match_id}_{map_group_key}_{run_id}"
        run_dir.mkdir(parents=True, exist_ok=True)
        logger.info("Prepared split strict parser context run_dir=%s", run_dir)

        part_dirs: List[str] = []
        part_specs: List[Dict[str, Any]] = []
        for idx, key in enumerate(keys, start=1):
            part_dir = run_dir / f"part_{idx}"
            part_dir.mkdir(parents=True, exist_ok=True)
            part_dirs.append(str(part_dir))
            demo_input_path = _resolve_split_demo_input_path(key)
            if not demo_input_path:
                raise AirflowFailException(f"Unable to resolve local demo path from key: {key}")
            if not os.path.exists(demo_input_path):
                raise AirflowFailException(
                    "Split strict demo input path does not exist on worker: "
                    f"{demo_input_path} (source key: {key})"
                )
            if not os.path.isfile(demo_input_path):
                raise AirflowFailException(
                    f"Split strict demo input path is not a file: {demo_input_path} (source key: {key})"
                )
            # Reap-vs-parse race: same
            # mitigation as cs2_demo_processing_dag_databricks.py's
            # prepare_parser_context_task -- refresh the .dem's mtime the
            # moment this task confirms it is about to use the file, so an
            # age-based cleanup of the demo mount cannot remove a file that
            # is still queued.
            try:
                os.utime(demo_input_path, None)
            except OSError as exc:
                logger.warning(
                    "Could not refresh mtime for demo_input_path=%s (reap-race "
                    "mitigation skipped): %s",
                    demo_input_path,
                    exc,
                )
            part_specs.append(
                {
                    "part_number": idx,
                    "s3_key": key,
                    "demo_input_path": demo_input_path,
                    "output_dir": str(part_dir),
                }
            )

        parse_failures_file = run_dir / "split_parser_failures.log"
        dem_file_key = f"{map_group_key}.dem"
        map_partition = _extract_map_partition(str(map_group_key))
        parser_output_format = PARSER_OUTPUT_FORMAT
        if not outputs_include_parquet(parser_output_format):
            logger.warning(
                "Split strict load path is parquet-native; forcing parser output format from %s to both",
                parser_output_format,
            )
            parser_output_format = "both"

        parse_meta = {
            "match_id": int(match_id),
            "map_group_key": str(map_group_key),
            "dem_file_key": dem_file_key,
            "map_partition": map_partition,
            "s3_keys": keys,
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": part_dirs,
            "part_specs": part_specs,
            "parse_failures_file": str(parse_failures_file),
            "parser_output_format": parser_output_format,
        }
        parse_meta["bash_command"] = _build_split_parser_bash_command(parse_meta)
        return parse_meta

    parser = BashOperator(
        task_id="parse_split_parts",
        execution_timeout=timedelta(seconds=max(60, PARSER_TIMEOUT + 240)),
        bash_command="{{ ti.xcom_pull(task_ids='prepare_split_parser_context')['bash_command'] }}",
    )

    @task(task_id="validate_split_parser_outputs", multiple_outputs=False)
    def validate_split_parser_outputs_task(parse_meta: Dict[str, Any]) -> Dict[str, Any]:
        payload = evaluate_split_parser_output_payload(
            parse_meta,
            retry_attempts=3,
            sleep_seconds=3,
        )
        if not bool(payload.get("success")):
            error_message = str(payload.get("error_message") or "Split parser output validation failed")
            if SPLIT_STRICT_SKIP_ON_PARSE_FAILURE:
                raise AirflowSkipException(error_message)
            raise AirflowFailException(error_message)
        return payload

    @task(task_id="reconcile_and_validate_split", multiple_outputs=False)
    def reconcile_and_validate_split_task(parse_meta: Dict[str, Any]) -> Dict[str, Any]:
        part_dirs = [Path(p) for p in parse_meta["part_dirs"]]
        required = REQUIRED_SPLIT_JSON_FILES
        for part in part_dirs:
            for name in required:
                if not (part / name).exists():
                    available_files = sorted([p.name for p in part.glob("*.json")])
                    raise AirflowFailException(
                        f"Missing {name} in {part}. Available JSON files: {available_files}"
                    )

        run_dir = Path(parse_meta["run_dir"])
        merged_dir = run_dir / "merged_json"
        merged_dir.mkdir(parents=True, exist_ok=True)

        # Build segment offsets from observed round ranges.
        # This handles both patterns:
        # - segments that restart at round 1
        # - segments that already carry global round numbers (e.g., 13..24)
        segment_offsets: List[int] = []
        prev_adjusted_max = 0
        for idx, part in enumerate(part_dirs):
            bounds = _extract_positive_round_bounds(part)
            if not bounds:
                logger.warning("No positive round_num values found in %s; defaulting offset to 0", part)
                offset = 0
                segment_offsets.append(offset)
                continue

            part_min_round, part_max_round = bounds
            if idx == 0:
                offset = 0
            else:
                offset = max(0, (prev_adjusted_max + 1) - part_min_round)

            segment_offsets.append(offset)
            prev_adjusted_max = part_max_round + offset

        report: Dict[str, Any] = {
            "match_id": parse_meta["match_id"],
            "map_group_key": parse_meta["map_group_key"],
            "segments": len(part_dirs),
            "segment_offsets": segment_offsets,
            "round_counts": {},
            "dedup_stats": {},
            "sequence_drop_stats": {},
            "errors": [],
            "warnings": [],
        }

        # Reconcile and strict-check selected event tables.
        merged: Dict[str, List[Dict[str, Any]]] = {}
        strict_tables = [
            "round_events.json",
            "kill_events.json",
            "damage_events.json",
            "grenade_events.json",
            "flash_events.json",
            "weapon_fire_events.json",
            "bomb_events.json",
            "player_states.json",
            "team_states.json",
            "freeze_time_changed_events.json",
            "economy_events.json",
        ]

        for table in strict_tables:
            rows_out: List[Dict[str, Any]] = []
            for seg_idx, part in enumerate(part_dirs):
                rows = json.loads((part / table).read_text(encoding="utf-8"))
                offset = segment_offsets[seg_idx]
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    new_row = dict(row)
                    rn = _to_int(new_row.get("round_num"), 0)
                    if rn > 0:
                        new_row["round_num"] = rn + offset
                    rows_out.append(new_row)

            before = len(rows_out)
            fields = _event_key_fields(table)
            seen = set()
            deduped: List[Dict[str, Any]] = []
            for row in rows_out:
                key = tuple(row.get(f) for f in fields)
                if key in seen:
                    continue
                seen.add(key)
                deduped.append(row)

            merged[table] = deduped
            (merged_dir / table).write_text(json.dumps(deduped), encoding="utf-8")
            report["dedup_stats"][table] = {"before": before, "after": len(deduped), "removed": before - len(deduped)}

            round_drops = _find_sequence_drops(
                deduped,
                "round_num",
                SPLIT_STRICT_MAX_SEQUENCE_DROP_SAMPLES,
            )
            tick_drops = _find_sequence_drops(
                deduped,
                "tick",
                SPLIT_STRICT_MAX_SEQUENCE_DROP_SAMPLES,
            )
            report["sequence_drop_stats"][table] = {
                "round_num_drop_count": len(round_drops),
                "tick_drop_count": len(tick_drops),
                "round_num_drop_samples": round_drops,
                "tick_drop_samples": tick_drops,
            }
            if round_drops or tick_drops:
                warning_msg = (
                    f"{table}: detected possible restart-like sequence drops "
                    f"(round_num_drops={len(round_drops)}, tick_drops={len(tick_drops)})"
                )
                report["warnings"].append(warning_msg)
                if SPLIT_STRICT_FAIL_ON_SEQUENCE_DROP:
                    report["errors"].append(warning_msg)

        # Per-round strict checks on merged tables (review fix C5: shared with
        # `_check_merged_round_content`, the same checker `validate_merged_control_parquet` uses
        # on the merged parquet, so the two paths cannot silently diverge again). This is
        # report-only here -- see the docstring below on `errors`/`warnings` usage -- but the rule
        # classification (dirtiness => error, completeness => warning) must match the gating path
        # exactly.
        content_rows_by_table = {
            "round_events": merged["round_events.json"],
            "kill_events": merged["kill_events.json"],
            "damage_events": merged["damage_events.json"],
            "grenade_events": merged["grenade_events.json"],
            "bomb_events": merged["bomb_events.json"],
        }
        content_errors, content_warnings, round_counts, _rounds_seen = _check_merged_round_content(
            content_rows_by_table,
            max_kills_per_round=MAX_KILLS_PER_ROUND,
        )
        # Preserve this task's existing wording for the continuity-gap error ("after merge" vs.
        # the parquet-side "in merged parquet") so any tooling grepping the pre-existing report
        # JSON keeps matching; only the message prefix differs, the rule itself is identical.
        report["errors"].extend(
            msg.replace("Round continuity gaps in merged parquet:", "Round continuity gaps after merge:")
            for msg in content_errors
        )
        report["warnings"].extend(content_warnings)
        report["round_counts"] = round_counts

        report_path = run_dir / "split_strict_report.json"
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        map_group_key = str(parse_meta["map_group_key"])
        map_partition = int(parse_meta.get("map_partition") or _extract_map_partition(map_group_key))
        dem_file_key = str(parse_meta.get("dem_file_key") or f"{map_group_key}.dem")
        passed = not report["errors"]

        if not passed:
            error_preview = report["errors"][:SPLIT_STRICT_LOG_ERROR_LIMIT]
            logger.error(
                "Strict split validation (on separate JSON merge, report-only -- see "
                "validate_merged for the task that gates the load) errors "
                "(%d total, showing %d): %s",
                len(report["errors"]),
                len(error_preview),
                error_preview,
            )
            # This task no longer gates the load. It merges/dedupes
            # the split parts' JSON (a separate code path from the parquet the DAG actually
            # loads) purely for logging/observability (`log_split_merge_validation_postgres`
            # downstream). SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS now gates
            # `validate_merged_control_parquet_task`, which runs the same strict checks on
            # `control_parquet_merged/` -- the parquet that is actually enriched/uploaded. See
            # `gate_validated_control_parquet_task` for the enforcement point.
            logger.warning(
                "Continuing downstream conversion despite JSON-merge strict validation errors "
                "(report-only; does not gate the load). Report=%s",
                report_path,
            )

        return {
            "success": True,
            "passed": passed,
            "match_id": parse_meta["match_id"],
            "map_partition": map_partition,
            "dem_file_key": dem_file_key,
            "dem_file": dem_file_key,
            "map_group_key": map_group_key,
            "local_parquet_path": str(parse_meta.get("local_parquet_path") or run_dir),
            "local_json_path": str(merged_dir),
            "report_path": str(report_path),
            "run_dir": str(run_dir),
            "errors": report["errors"],
            "warnings": report["warnings"],
        }

    @task(task_id="merge_split_control_parquet", multiple_outputs=False)
    def merge_split_control_parquet_task(
        parse_meta: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Produce `control_parquet_merged/` ONCE.

        This is the single merge point for the parquet that is actually loaded: both
        `validate_merged_control_parquet_task` (strict checks on the loaded data) and the
        `enrich -> upload` chain depend on this task's output, so validation runs AFTER the
        merged parquet exists and ON that exact parquet -- not on a separate, earlier JSON merge.
        No longer takes the JSON-side `validation_meta` as an input: `build_split_control_parquet_payload`
        only reads `validation_meta` for observability passthrough fields (`passed`/`errors`/
        `warnings`/`report_path`/`dem_file_key`/`map_partition`), all of which are already present
        on `parse_meta` or get overwritten by `validate_merged_control_parquet_task` right after
        this task runs; decoupling from the JSON task lets the merge (and therefore validation)
        start as soon as parsing/validation of parser outputs finishes, instead of waiting on the
        separate JSON reconciliation pass.
        """
        return build_split_control_parquet_payload(parse_meta, None)

    @task(task_id="validate_merged", multiple_outputs=False)
    def validate_merged_task(
        control_result: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Strict checks on the MERGED parquet.

        Runs the same strict content-level checks previously performed by
        `reconcile_and_validate_split_task` (round continuity, kills per round attempt, missing
        kill/plant, missing damage) but points them at `control_parquet_merged/` -- the parquet
        `enrich_and_clean_parquet_with_postgres` / `upload_parquet_to_minio` actually consume --
        instead of the separate report-only JSON merge. Structural invariants (dense round
        numbering, no warmup rows, event_id uniqueness) are hard-asserted inside
        `normalize_split_candidate_parquet_directory` itself; a violation there raises, and that
        raise is caught upstream in `build_split_control_parquet_payload` and turned into
        `success=False` on `control_result` (not propagated as an exception here) -- this task
        treats `success=False`, and an empty/missing merged parquet directory, as not-passed,
        fail-closed.
        """
        return validate_merged_control_parquet(control_result)

    @task(task_id="gate_validated_control_parquet", multiple_outputs=False)
    def gate_validated_control_parquet_task(
        control_result: Dict[str, Any],
        validated_merged: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Block the load when `validate_merged` did not pass.

        `enrich_and_clean_parquet_with_postgres` depends on THIS task's output rather than
        `merge_split_control_parquet_task`'s directly, so it is impossible to reach
        enrich/upload without first passing through this gate. When
        SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS is true (the new default) and validation did not
        pass, this raises AirflowFailException -- which fails the task, so enrich/upload never
        run (Airflow does not execute downstream tasks of a failed upstream on the default
        trigger rule) and `update_processing_ops_failure` (trigger_rule=one_failed) correctly
        marks the demo as failed instead of silently loading dirty data.

        Scope decision: `passed=False` is NOT limited to content-validation errors --
        structural failures are funneled through this same gate as errors by
        `validate_merged_control_parquet` (a `success=False` control_result from
        `build_split_control_parquet_payload`, and an empty/missing `control_parquet_merged/`
        directory both fail closed there). Warn-and-continue under
        SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS=false therefore relaxes the ENTIRE gate, not
        just the content checks. That is intended: the flag is an explicit
        best-effort/observability-only escape hatch (see the module-level comment near its
        definition), and a structural failure is not silently admitted in that mode -- with no
        merged parquet to load, the downstream enrich/upload step fails loudly on its own, which
        is the correct failure mode for an operator who opted out of gate blocking.
        """
        if not bool(validated_merged.get("passed", False)):
            errors = validated_merged.get("errors") or []
            error_preview = errors[:SPLIT_STRICT_LOG_ERROR_LIMIT]
            if SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS:
                raise AirflowFailException(
                    "Blocking split strict load: merged-parquet validation failed "
                    f"({len(errors)} errors). First errors: {error_preview}. "
                    f"Report: {validated_merged.get('report_path')}"
                )
            logger.warning(
                "Merged-parquet validation failed (%d errors) but "
                "SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS=false; continuing to load anyway. "
                "First errors: %s. Report: %s",
                len(errors),
                error_preview,
                validated_merged.get("report_path"),
            )
        return control_result

    @task(task_id="gate_successful_upload", multiple_outputs=False)
    def gate_successful_upload_task(upload_result: Dict[str, Any]) -> Dict[str, Any]:
        """Keep a failed upload from being recorded as a processed map.

        `update_processing_ops_success` depends on this task, and a failure here fires
        `update_processing_ops_failure` (trigger_rule=one_failed).
        """
        return require_successful_upload(upload_result)

    @task(task_id="log_split_merge_validation_postgres", multiple_outputs=False)
    def log_split_merge_validation_postgres_task(
        validation_meta: Dict[str, Any],
    ) -> Dict[str, Any]:
        hook = get_postgres_hook()

        create_table_sql = f"""
            CREATE TABLE IF NOT EXISTS {SPLIT_STRICT_VALIDATION_LOG_TABLE} (
                validation_log_key BIGSERIAL PRIMARY KEY,
                hltv_match_id BIGINT NOT NULL,
                map_partition INTEGER,
                dem_file TEXT NOT NULL,
                map_group_key TEXT,
                validation_passed BOOLEAN NOT NULL,
                error_count INTEGER NOT NULL DEFAULT 0,
                warning_count INTEGER NOT NULL DEFAULT 0,
                errors JSONB NOT NULL DEFAULT '[]'::jsonb,
                warnings JSONB NOT NULL DEFAULT '[]'::jsonb,
                report_path TEXT,
                run_dir TEXT,
                logged_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """
        create_index_sql = f"""
            CREATE INDEX IF NOT EXISTS idx_demo_split_merge_validation_match_partition_logged_at
            ON {SPLIT_STRICT_VALIDATION_LOG_TABLE} (hltv_match_id, map_partition, logged_at DESC)
        """
        insert_sql = f"""
            INSERT INTO {SPLIT_STRICT_VALIDATION_LOG_TABLE} (
                hltv_match_id,
                map_partition,
                dem_file,
                map_group_key,
                validation_passed,
                error_count,
                warning_count,
                errors,
                warnings,
                report_path,
                run_dir,
                logged_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s,
                %s::jsonb, %s::jsonb, %s, %s,
                NOW()
            )
        """

        errors = validation_meta.get("errors") or []
        warnings = validation_meta.get("warnings") or []
        map_group_key = str(validation_meta.get("map_group_key") or "")
        map_partition = validation_meta.get("map_partition")
        if map_partition is None and map_group_key:
            map_partition = _extract_map_partition(map_group_key)
        dem_file = str(
            validation_meta.get("dem_file")
            or validation_meta.get("dem_file_key")
            or f"{map_group_key}.dem"
        )

        try:
            hook.run(create_table_sql)
            hook.run(create_index_sql)
            hook.run(
                insert_sql,
                parameters=(
                    int(validation_meta["match_id"]),
                    map_partition,
                    dem_file,
                    map_group_key,
                    bool(validation_meta.get("passed", False)),
                    len(errors),
                    len(warnings),
                    json.dumps(errors),
                    json.dumps(warnings),
                    str(validation_meta.get("report_path") or ""),
                    str(validation_meta.get("run_dir") or ""),
                ),
            )
            logger.info(
                "Logged split merge validation result: match_id=%s map_partition=%s dem_file=%s passed=%s",
                validation_meta["match_id"],
                map_partition,
                dem_file,
                validation_meta.get("passed", False),
            )
            return {"logged": True}
        except Exception as exc:
            logger.error(
                "Failed to log split merge validation result to Postgres for match_id=%s dem_file=%s: %s",
                validation_meta.get("match_id"),
                dem_file,
                exc,
                exc_info=True,
            )
            return {"logged": False, "error": str(exc)}

    @task(task_id="cleanup_split_run_dir", multiple_outputs=False)
    def cleanup_split_run_dir_task(parse_meta: Dict[str, Any]) -> None:
        run_dir = Path(parse_meta["run_dir"])
        if run_dir.exists():
            shutil.rmtree(run_dir)
            logger.info("Removed split strict run directory: %s", run_dir)

    match_id = check_split_map_already_processed_task()
    match_key = lookup_match_key(match_id)
    parser_context = prepare_split_parser_context_task()
    parsed = validate_split_parser_outputs_task(parser_context)
    # `validated` is report-only (does not gate the load -- see
    # `reconcile_and_validate_split_task`'s docstring/comments) and no longer feeds the Postgres
    # approval log either. The approval row (`validation_passed` in
    # `fact_demo_split_merge_validation`, which `merge_split_quarantine_to_bronze --all-approved`
    # reads) now comes from `validated_merged` below, so gate-only failures (empty merged
    # parquet, `success=False` structural failures) are reflected in the log. Kept executing for
    # its on-disk `split_strict_report.json`; no task consumes its return value downstream.
    validated = reconcile_and_validate_split_task(parsed)
    # Single merge point: produces control_parquet_merged/ ONCE.
    # Both `validate_merged` and the enrich/upload chain (via the gate below) depend on this, so
    # validation runs AFTER the merged parquet exists and ON that exact parquet.
    control_parquet_result = merge_split_control_parquet_task(parsed)
    validated_merged = validate_merged_task(control_parquet_result)
    gated_control_parquet_result = gate_validated_control_parquet_task(
        control_parquet_result, validated_merged
    )
    # The Postgres approval/observability row must reflect the GATED merged-parquet
    # validation (`validated_merged`), not the report-only JSON-side `validated` -- gate-only
    # failure modes (empty merged parquet, `success=False`) must never be promotable.
    validation_log = log_split_merge_validation_postgres_task(validated_merged)

    processed_parquet = enrich_and_clean_parquet_with_postgres(gated_control_parquet_result)
    # Checked against the PRODUCTION bronze prefix (the default), not the quarantine the upload
    # below writes: a demo whose game production already holds under another map key stops here.
    # The upload pulls the landed-over notes from LANDING_CHECK_TASK_ID, so the task runs under that id.
    landable_parquet = refuse_duplicate_demos.override(task_id=LANDING_CHECK_TASK_ID)(
        processed_parquet, fail_on_refusal=True
    )
    upload_result = upload_parquet_to_minio(
        landable_parquet,
        # Quarantine prefix: split-merged data never enters the production bronze prefix
        # without explicit QC approval. Overridable via SPLIT_STRICT_BRONZE_PREFIX.
        # NOTE: this env var is read in the Airflow worker/scheduler container
        # (docker-compose env), not the acquisition host's env file; flipping it requires
        # a scheduler re-parse.
        bronze_prefix=os.getenv("SPLIT_STRICT_BRONZE_PREFIX", "bronze_split_quarantine"),
    )
    # The upload task succeeds even when the upload failed; this gate fails on such a result.
    successful_upload = gate_successful_upload_task(upload_result)
    update_success = update_processing_ops_success(
        parse_result=gated_control_parquet_result,
        load_results={"delta_rows": 0},
    )
    update_failure = update_processing_ops_failure()

    cleanup_parquet = cleanup_local_staging_dir.override(trigger_rule="all_done")()
    cleanup_split = cleanup_split_run_dir_task(parser_context)

    match_id >> match_key
    [match_id, match_key] >> parser_context
    parser_context >> parser >> parsed >> validated
    parsed >> control_parquet_result >> validated_merged >> gated_control_parquet_result
    validated_merged >> validation_log
    control_parquet_result >> gated_control_parquet_result
    gated_control_parquet_result >> processed_parquet >> landable_parquet >> upload_result
    upload_result >> successful_upload >> update_success
    upload_result >> update_failure
    # A failed upload marks the map as failed.
    successful_upload >> update_failure
    # C1 (review nit): explicit edge from the gate straight to the failure recorder. Without
    # this, a gate-raised AirflowFailException only reaches `update_processing_ops_failure`
    # (trigger_rule="one_failed") implicitly -- Airflow still marks `processed_parquet`/
    # `upload_result` as upstream_failed and `one_failed` fires off THAT, but the dependency is
    # indirect and fragile to future rewiring (e.g. if someone ever gives `upload_result` its own
    # error-swallowing trigger_rule). Wiring the gate directly to `update_failure` makes "a
    # gate-block always feeds the failure recorder" an explicit, greppable edge instead of an
    # emergent property of the rest of the graph. `update_failure`'s trigger_rule stays
    # "one_failed" (unchanged) so it still fires correctly on ANY upstream failure, not just the
    # gate's.
    gated_control_parquet_result >> update_failure
    # Same for a refused duplicate demo.
    landable_parquet >> update_failure
    update_success >> cleanup_parquet
    update_failure >> cleanup_parquet
    [update_success, cleanup_parquet] >> cleanup_split


cs2_demo_processing_split_strict_backfill = cs2_demo_processing_split_strict_backfill_pipeline()
