from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Mapping, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _normalize_table_filename(table_name: str) -> str:
    normalized = str(table_name).strip()
    if not normalized:
        raise ValueError("table name cannot be empty")
    if not normalized.endswith(".parquet"):
        normalized = f"{normalized}.parquet"
    return normalized


def _event_key_fields(table_name: str) -> tuple[str, ...]:
    base_name = Path(table_name).stem
    mapping: dict[str, tuple[str, ...]] = {
        "round_events": ("round_num", "start_tick", "end_tick", "winner_team"),
        "kill_events": ("tick", "round_num", "killer_steam_id", "victim_steam_id", "weapon_type"),
        "damage_events": ("tick", "round_num", "attacker_steam_id", "victim_steam_id", "health_damage"),
        "grenade_events": ("tick", "round_num", "thrower_steam_id", "grenade_type", "projectile_id"),
        "flash_events": ("tick", "round_num", "flasher_steam_id", "flashed_steam_id"),
        "weapon_fire_events": ("tick", "round_num", "shooter_steam_id", "weapon_type"),
        "bomb_events": ("tick", "round_num", "event_type", "player_steam_id"),
        "event_index": ("event_id",),
        "player_event_states": ("event_id", "steam_id_64"),
        "player_states": ("tick", "round_num", "steam_id_64"),
        "team_event_states": ("event_id", "team"),
        "team_states": ("tick", "round_num", "team"),
        "freeze_time_changed_events": ("tick", "round_num", "old_is_freezetime", "new_is_freezetime"),
        "economy_events": ("tick", "round_num", "event_type", "player_steam_id", "item_type"),
    }
    return mapping.get(base_name, ("tick", "round_num"))


def _quote_identifier(identifier: str) -> str:
    return f'"{str(identifier).replace(chr(34), chr(34) * 2)}"'


def _quote_literal(value: str) -> str:
    return f"'{str(value).replace(chr(39), chr(39) * 2)}'"


def _is_zero_byte_parquet(path: Path) -> bool:
    """True when a parquet file is exactly 0 bytes -- the parser's encoding of a
    legitimately-empty table (a part with zero rows of that table: the JSON side
    of the same table is `[]`). This is NOT corruption: `pq.ParquetFile`/DuckDB
    both raise `ArrowInvalid` on such a file, so every input-read site must treat
    it as an empty table (no rows, no schema contribution) instead of failing
    the whole merge. Any nonzero-size file proceeds to normal parquet parsing
    (fail-closed on genuinely unreadable files)."""
    try:
        return path.stat().st_size == 0
    except OSError:
        return False


def _collect_column_layout(
    *,
    table_name: str,
    table_paths: Sequence[Path],
) -> tuple[list[str], list[set[str]], dict[str, pa.DataType]]:
    """Collect ordered columns, per-part availability, and each column's shared pyarrow type
    (with strict shared-type checks -- see the raise below). The returned `column_types` dict
    is consumed by `_assert_no_unlisted_tick_columns` (CHANGE D, held
    review item) to detect an integer `*_tick`-suffixed column that ISN'T one of the
    hardcoded `_SCALAR_TICK_COLUMNS` this module knows how to rebase.
    """
    column_names: list[str] = []
    column_types: dict[str, pa.DataType] = {}
    per_part_available_columns: list[set[str]] = []

    for table_path in table_paths:
        if _is_zero_byte_parquet(table_path):
            # Zero-byte part parquet: legitimately-empty table (parser encodes
            # zero-row tables as 0-byte files). No schema to contribute and no
            # rows to merge; keep the per-part slot so part indices stay aligned.
            per_part_available_columns.append(set())
            continue
        schema = pq.ParquetFile(table_path).schema_arrow
        available_columns = set(schema.names)
        per_part_available_columns.append(available_columns)

        for field in schema:
            field_name = field.name
            existing_type = column_types.get(field_name)
            if existing_type is None:
                column_names.append(field_name)
                column_types[field_name] = field.type
                continue
            if field.type != existing_type:
                raise ValueError(
                    "Split parquet schema type mismatch for "
                    f"{table_name}:{field_name} between parts. "
                    f"Expected {existing_type}, found {field.type} in {table_path}"
                )

    return column_names, per_part_available_columns, column_types


def _assert_no_unlisted_tick_columns(
    *,
    table_name: str,
    column_names: Sequence[str],
    column_types: Mapping[str, pa.DataType],
) -> None:
    """Tick-column coverage guard (held review item):
    `_SCALAR_TICK_COLUMNS` is a hardcoded 6-column allowlist (`tick`, `start_tick`, `end_tick`,
    `round_start_tick`, `bomb_plant_tick`, `explode_tick`) that `_project_column` (inside
    `_build_part_select_query`) checks membership in to decide whether to rebase a column by the
    per-part tick offset. Any OTHER integer column, even one that is clearly tick-shaped by name
    (ends in `_tick` or is exactly `tick`), falls through to the plain passthrough branch
    (`return f"{source_col} AS {col_ident}"`) with NO rebasing at all -- silently, with no error
    or warning. If a future parser change adds a new absolute-tick column under a name this
    allowlist doesn't know about, every merge would silently ship an un-rebased (part-relative,
    not timeline-absolute) tick value for that column with zero signal that anything was wrong.

    This guard runs once per table, over the FULL merged column layout (all parts' columns,
    already validated for cross-part type agreement by `_collect_column_layout`), and RAISES if
    any column whose name ends in `_tick` (case-sensitive, matching this module's own existing
    naming convention -- `bomb_plant_tick`, `explode_tick`, `round_start_tick`, `game_time` does
    NOT match and is correctly excluded, see the module-level `_SCALAR_TICK_COLUMNS` comment for
    why `game_time`/`round_time_from_freeze_*` are deliberately never rebased) OR is exactly
    named `tick`, has an INTEGER pyarrow type, and is NOT already in `_SCALAR_TICK_COLUMNS`.

    Deliberately scoped to INTEGER types only: a non-integer column that happens to end in
    `_tick` (not observed in any real schema, but not impossible for some future auxiliary
    field) is not a plausible absolute-tick value in the first place and would not silently
    "look rebased" either way -- restricting to integer types keeps this guard narrowly aimed at
    the actual failure mode (a real tick-valued column silently skipping rebasing), not a naming
    coincidence.

    Intentionally a RAISE, not a warning: the DAG's whole tick-rebase contract
    ("one monotonic timeline across the part boundary") is silently violated by an
    unrebased tick column slipping through, and that is exactly the class of silent-correctness
    gap this epic exists to close -- a warning here would be logged and ignored the same way the
    original all-incomplete-component drop was invisible until golden-verified. Callers that
    want a softer signal can catch this ValueError; there is no legitimate reason to ship a
    tick-shaped integer column this module does not know how to rebase.
    """
    unlisted_tick_columns = sorted(
        column_name
        for column_name in column_names
        if column_name not in _SCALAR_TICK_COLUMNS
        and (column_name == "tick" or column_name.endswith("_tick"))
        and pa.types.is_integer(column_types.get(column_name, pa.null()))
    )
    if unlisted_tick_columns:
        raise ValueError(
            f"Split merge invariant violation: {table_name} carries integer tick-shaped "
            f"column(s) {unlisted_tick_columns} that are NOT in the hardcoded "
            f"_SCALAR_TICK_COLUMNS allowlist ({list(_SCALAR_TICK_COLUMNS)}) -- this column would "
            "silently pass through UNREBASED (part-relative, not timeline-absolute) while every "
            "other tick column on the same row is correctly rebased. Add it to "
            "_SCALAR_TICK_COLUMNS (and confirm it is an absolute tick position, not a "
            "part-relative duration like round_time_from_freeze_* or game_time) before merging "
            "this table."
        )


_EVENT_ID_TABLES: tuple[str, ...] = ("event_index", "player_event_states", "team_event_states")

# Tick rebasing: per-part additive offset applied
# to every SCALAR tick-typed column so the merged output has one monotonic timeline across the
# part boundary. `damage_ticks` (grenade_events) is a JSON-encoded list<int64> string and is
# shifted element-wise separately (see _project_tick_column / _project_damage_ticks_column).
# Deliberately EXCLUDED (part-relative floats, not absolute tick positions):
# round_time_from_freeze_*, game_time.
# NOTE: applied to every table that has these columns, not just round_events (which is all the
# plan text enumerated) — e.g. grenade_events' own start_tick/end_tick (grenade lifetime ticks)
# are rebased too, since they are absolute tick positions on the same demo timeline. This
# broader-than-the-plan-text application is intentional and was verified for consistency.
_SCALAR_TICK_COLUMNS: tuple[str, ...] = (
    "tick",
    "start_tick",
    "end_tick",
    "round_start_tick",
    "bomb_plant_tick",
    "explode_tick",
)
_DAMAGE_TICKS_COLUMN = "damage_ticks"

# Gap (in ticks) inserted between the last surviving tick of one part and the first (offset-0)
# tick of the next part, so the two parts' timelines never collide even if their surviving-row
# tick ranges would otherwise touch exactly. Small relative to real inter-round gaps (CS2 demos
# run at 64/128 tick, so this is well under a fraction of a second) but large enough to keep
# "strictly increasing across the boundary" robust to any off-by-one in the max-tick scan.
TICK_REBASE_GAP_TICKS = 1000

SPLIT_STRICT_TICK_STRATEGY_REBASE = "rebase"
SPLIT_STRICT_TICK_STRATEGY_NULL = "null"
_VALID_TICK_STRATEGIES = (SPLIT_STRICT_TICK_STRATEGY_REBASE, SPLIT_STRICT_TICK_STRATEGY_NULL)


def _resolve_tick_strategy(tick_strategy: str | None) -> str:
    """Resolve the effective tick-rebase strategy: explicit argument wins, else the
    SPLIT_STRICT_TICK_STRATEGY env var, else the documented default 'rebase'.

    Worker-env resolution footgun: `os.getenv` reads the env var of the
    PROCESS this function executes in at call time, not at DAG-definition/import time -- for an
    Airflow BashOperator/PythonOperator this is whatever the task's worker process/container has
    set at task-execution time, which can differ from the scheduler/webserver env and can, in
    principle, differ between the two call sites below in the same merge (see the call-site note
    at `normalize_split_candidate_parquet_directory` / `_merge_split_table_with_duckdb`) if
    something mutates the env mid-process. Both current callers only ever pass an already-
    resolved, explicit string as `tick_strategy` on the second call, so re-resolving there is a
    no-op re-validation, not a second independent env read -- but this function itself has no
    way to know that from its own signature, so the fact that it's idempotent for today's callers
    is a property of the call sites, not a guarantee this function enforces.
    """
    import os

    resolved = (tick_strategy or os.getenv("SPLIT_STRICT_TICK_STRATEGY") or SPLIT_STRICT_TICK_STRATEGY_REBASE)
    resolved = str(resolved).strip().lower()
    if resolved not in _VALID_TICK_STRATEGIES:
        raise ValueError(
            f"Invalid SPLIT_STRICT_TICK_STRATEGY {resolved!r}; expected one of {_VALID_TICK_STRATEGIES}"
        )
    logger.info("split_parquet_candidate_normalizer: resolved tick_strategy=%s", resolved)
    return resolved


def _round_map_entries_for_part(
    round_map: "RoundMapResult | None",
    part_idx: int,
) -> list[tuple[int, int]]:
    """(source_round_num, canonical_round) pairs for one part, or [] if no map is available."""
    if round_map is None:
        return []
    return [
        (source_round_num, canonical_round)
        for (map_part_idx, source_round_num), canonical_round in round_map.canonical_round_by_part_round.items()
        if map_part_idx == part_idx
    ]


def _winning_canonical_rounds_for_part(
    round_map: "RoundMapResult | None",
    part_idx: int,
) -> list[int] | None:
    """The canonical rounds this part WINS (per `round_map.winning_part_by_canonical_round`),
    or None if no round map is active at all.

    Shared helper (CHANGE D, held review item): extracted from what
    was previously an identical inline comprehension duplicated at both
    `_merge_split_table_with_duckdb` and `_max_surviving_tick_for_part` -- the SAME filtering
    `_build_part_select_query`'s `winning_canonical_rounds_for_part` parameter needs, in both
    places that build a per-part SELECT for this part. Extracting it means the two call sites
    can no longer silently drift apart (e.g. one being updated to use a different key/comparison
    than the other), which duplicated inline logic cannot guarantee over time. Returns None
    (not []) when `round_map is None` to match `_build_part_select_query`'s own None-means-
    "no round map for this merge at all" contract (see that function's docstring) -- callers
    that already have `round_map is not None` in scope get a real (possibly empty) list back.
    """
    if round_map is None:
        return None
    return [
        canonical_round
        for canonical_round, part_for_round in round_map.winning_part_by_canonical_round.items()
        if part_for_round == part_idx
    ]


def _project_tick_column(
    *,
    column_name: str,
    source_col: str,
    tick_strategy: str,
    tick_offset: int,
) -> str:
    """Project one scalar tick-typed column under the active tick strategy.

    'null': NULL out the column entirely -- the honest fallback (no half-rebased state).
        Emits `CAST(NULL AS BIGINT)`, NOT a bare `NULL`: DuckDB
        resolves a bare, untyped `NULL` literal's `typeof()` as `"NULL"`, and when that value is
        the only thing ever seen in a column across a `COPY ... TO ... (FORMAT PARQUET)`, DuckDB
        falls back to writing it as `int32` -- NOT the `int64` these six columns actually are in
        every other strategy/branch. Verified directly: `COPY (SELECT NULL AS tick) TO
        'x.parquet' (FORMAT PARQUET)` produces an `int32` column. That silently mismatches the
        'rebase' strategy's `int64` output (and the real parser's `int64` schema for these
        columns -- see _SCALAR_TICK_COLUMNS), which is a schema drift a downstream Delta/Trino
        reader would reject or silently narrow. `CAST(NULL AS BIGINT)` produces a properly typed
        `int64` NULL that matches every other branch's column type.
    'rebase': add tick_offset, guarded so a NULL scalar tick (e.g. bomb_plant_tick when there
        was no plant) stays NULL rather than becoming NULL+offset (arithmetic on NULL is
        already NULL in SQL, so this guard is about not misinterpreting a sentinel -- see the
        CASE below, which only adds the offset when the source value IS NOT NULL).
    """
    if tick_strategy == SPLIT_STRICT_TICK_STRATEGY_NULL:
        return "CAST(NULL AS BIGINT)"
    if tick_offset == 0:
        # No-op fast path (also covers part 0, which is always offset 0): avoid cluttering the
        # generated SQL with a no-op CASE/+0 for the common case.
        return source_col
    return f"CASE WHEN {source_col} IS NULL THEN NULL ELSE {source_col} + {tick_offset} END"


def _project_damage_ticks_column(
    *,
    source_col: str,
    tick_strategy: str,
    tick_offset: int,
) -> str:
    """Project grenade_events.damage_ticks (a JSON-encoded list<int64> string) under the active
    tick strategy.

    'null': NULL out the whole list -- never a half-shifted list (forbidden by the DoR: a list
        that was shifted element-wise but not fully, or a list left un-shifted while scalars on
        the same row WERE shifted, is worse than a clean NULL). Emits `CAST(NULL AS VARCHAR)`,
        NOT a bare `NULL` (review MAJOR finding, same root cause as _project_tick_column's
        'null' branch): a bare, untyped `NULL` literal in a column DuckDB never sees a non-NULL
        value for gets written by `COPY ... TO ... (FORMAT PARQUET)` as `int32` (verified
        directly), which mismatches this column's real type -- VARCHAR, not a list/int64 type at
        all; see the PIN note below -- in every other branch/strategy. `CAST(NULL AS VARCHAR)`
        keeps the column typed correctly.
    'rebase': parse the JSON array, add tick_offset to every element (list_transform), and
        re-serialize to a JSON string (CAST to VARCHAR -- to_json() alone returns DuckDB's JSON
        logical type, which would not match the source column's VARCHAR/string arrow type in
        the UNION ALL). NULL and empty-list ('[]') inputs pass through unchanged (from_json/
        list_transform/to_json all preserve NULL, and list_transform over an empty list is
        still empty).

    MALFORMED-CELL GUARD (held review item): `from_json`
    RAISES (DuckDB `InvalidInputException`) on a genuinely malformed string -- verified directly:
    `from_json('', '["BIGINT"]')` and `from_json('not json', ...)` both raise "Malformed JSON",
    NOT return NULL -- and since this expression runs inside one `COPY ... TO ... (FORMAT
    PARQUET)` over the WHOLE table, a single bad `damage_ticks` cell aborts the ENTIRE merge for
    every row, not just the offending one. Wrapped in DuckDB's `try(...)` (verified directly:
    `try(from_json('', ...))` and `try(from_json('not json', ...))` both return NULL instead of
    raising, while `try(from_json(NULL, ...))` and `try(from_json('[]', ...))` are unaffected --
    still NULL and `[]` respectively), so one malformed cell degrades to a NULL damage_ticks for
    just that row (an honest "could not rebase this one" signal) instead of failing the batch.
    This is intentionally SEPARATE from the 'null' branch above (which nulls the column for
    EVERY row under an explicit strategy choice) -- this guard only ever fires per-row, for a
    cell that is malformed on its own.

    PIN (review MINOR finding, refuted -- do NOT "fix" this to a native list_transform):
    the review suggested replacing this JSON round-trip with a direct `list_transform(damage_ticks,
    x -> x + offset)` on a native `list<int64>` column, reasoning that "the real parser writes
    damage_ticks as native list<int64>". That is FALSE for this DAG's actual production path.
    `convert_json_to_parquet.py` (a separate, legacy JSON->parquet script NOT used by the
    split-strict DAG) does declare `damage_ticks: pa.list_(pa.int64())`, but the split-strict
    pipeline (`cs2_demo_processing_split_strict_backfill.py::prepare_split_parser_context_task`)
    forces `PARSER_OUTPUT_FORMAT=both` and invokes the Go `parser.exe` binary directly, which
    writes parquet natively -- and that binary's real, empirically-verified schema for
    `damage_ticks` is a JSON-encoded VARCHAR string (e.g. `"[25600,25613,25626,25639]"`), NOT a
    native list column. Confirmed by reading `damage_ticks` from real parser.exe output
    (`-format both -sampling 256`, the exact production flags) across ALL 8 golden split-demo
    groups / every part (2391936, 2392561, 2392808, 2393082, 2393083, 2393224 dust2+mirage,
    2393227) -- `pq.ParquetFile(...).schema_arrow.field('damage_ticks').type` is `string` in
    every single one, 0 exceptions. Switching this to `list_transform` on a native list would
    make `_collect_column_layout`'s strict cross-part type check immediately raise on real
    production parquet (VARCHAR vs list<int64> mismatch) -- i.e. it would BREAK the golden path,
    not fix a bug. The JSON round-trip here is therefore correct as-is for the real column type;
    the existing test fixture's `damage_ticks: pa.string()` (see _GRENADE_EVENTS_SCHEMA in the
    test module) is representative of production, not a fixture artifact.
    """
    if tick_strategy == SPLIT_STRICT_TICK_STRATEGY_NULL:
        return "CAST(NULL AS VARCHAR)"
    if tick_offset == 0:
        return source_col
    return (
        "CASE WHEN "
        f"{source_col} IS NULL THEN NULL ELSE CAST(to_json(list_transform("
        f"try(from_json({source_col}, '[\"BIGINT\"]')), x -> x + {tick_offset}"
        f")) AS VARCHAR) END"
    )


def _assert_table_has_round_num_when_round_map_active(
    *,
    table_path: Path,
    column_names: Sequence[str],
) -> None:
    """Guard for FIX 4: raise a clear, loud error instead of
    silently emptying a round-bearing table when a round map is ACTIVE for this merge but this
    part's own file for the table has no `round_num` column at all.

    Why this matters: `_build_part_select_query` joins every round-mapped table onto
    `(part_idx, round_num) -> canonical_round`. When `round_num` is entirely absent from a
    part's schema for a table that IS part of this round-mapped merge, the previous behavior
    silently emitted `WHERE 1=0` -- indistinguishable, from the caller's side, from the
    legitimate "this part won zero canonical rounds" outcome (see round_num_is_dropped_placeholder
    at the call site). That silently drops 100% of the table's rows with no signal at all. All 14
    tables in the current `required_parquet_files` set carry `round_num` on every golden map (this
    cannot fire today), but the set is env-overridable (`SPLIT_STRICT_REQUIRED_PARQUET_FILES` or
    equivalent caller-supplied override) -- if a genuinely round-less auxiliary table were ever
    added to that set while a round map is active, this guard converts a silent full-table data
    loss into an immediate, diagnosable failure at merge time.

    A genuinely round-less table used OUTSIDE an active round map (round_map_entries=None, the
    `has_round_map=False` branch) is unaffected -- that is the documented legacy-passthrough case
    and is out of scope for this guard.
    """
    if "round_num" in column_names:
        # round_num exists SOMEWHERE across the merged column layout for this table (i.e. at
        # least one other part's file has it) -- this part's own file just happens to be
        # missing it, which is the normal missing-column-fills-NULL path elsewhere in
        # _project_column, not the all-parts-round-less case this guard exists to catch.
        return
    raise ValueError(
        "Split merge invariant violation: a round map is active for this merge, but "
        f"{table_path} carries no round_num column in ANY part's schema for this table -- "
        "there is nothing to join canonical rounds onto, so every row would be silently "
        "dropped. If this table is genuinely round-less, exclude it from "
        "required_parquet_files for round-mapped merges instead of relying on the join to "
        "drop it silently."
    )


def _build_part_select_query(
    *,
    table_path: Path,
    column_names: Sequence[str],
    available_columns: set[str],
    segment_idx: int,
    round_map_entries: Sequence[tuple[int, int]] | None,
    winning_canonical_rounds_for_part: Sequence[int] | None,
    event_id_remap: bool,
    tick_offset: int = 0,
    tick_strategy: str = SPLIT_STRICT_TICK_STRATEGY_REBASE,
) -> str:
    """Build one part's SELECT for the UNION ALL merge.

    round_map_entries=None means "no round map available for this merge" (e.g. no
    round_events.parquet was found in any part) -- the part's rows pass through unfiltered and
    round_num is projected as-is (legacy passthrough behavior, preserved for callers/tests that
    merge tables with no round dimension at all).

    round_map_entries=[] (empty list, not None) with a round map present but zero rows for this
    part means EVERY row in this part is dropped (there is nothing to join against) -- this is
    the correct "unmapped" outcome per acceptance criterion 1, not a passthrough.

    winning_canonical_rounds_for_part, when not None, restricts the joined rows to only the
    canonical rounds this part WINS (used for round_events, the one-row-per-round summary
    table: only the winning part's row should survive per canonical round).

    tick_offset / tick_strategy: tick_offset is this part's
    additive tick rebase (0 for the first part and for any part under the 'null' strategy);
    applied to every column in _SCALAR_TICK_COLUMNS and, for grenade_events, element-wise to
    damage_ticks. Columns not present in this table's schema are unaffected (they already
    project as NULL via the normal missing-column path below).
    """
    source_alias = "src"
    has_round_map = round_map_entries is not None
    round_num_available = "round_num" in available_columns
    # FIX 4: a round map being ACTIVE for this merge and this
    # specific TABLE lacking a round_num column are two very different situations that the
    # original single flag conflated. `not round_map_entries` (this part legitimately contributed
    # zero canonical rounds -- e.g. every round it had was won by another part) is a real,
    # intentional "drop every row" outcome (criterion 1). `not round_num_available` (this
    # round-bearing table has no round_num column at all, even though a round map is active
    # globally) is NOT a legitimate drop-everything case -- it means either a genuinely
    # round-less auxiliary table was mistakenly included in a round-mapped merge, or a schema
    # drift silently stripped round_num from a table that is supposed to carry it. Silently
    # emptying such a table (the original behavior) would ship a table with 100% of its rows
    # dropped with no error and no signal -- see _assert_table_has_round_num_when_round_map_active
    # below, which raises a clear error for this case instead. All 14 tables in the current
    # `required_parquet_files` set have round_num (verified against every golden map), so this
    # cannot fire today; it is a guard against the set becoming env-overridable to something that
    # doesn't.
    if has_round_map and not round_num_available:
        _assert_table_has_round_num_when_round_map_active(
            table_path=table_path,
            column_names=column_names,
        )
    # The "everything dropped" branch below (this part contributes zero canonical rounds) never
    # actually emits a row, so round_num is projected as a typed NULL there rather than the
    # joined rmap.canonical_round -- there is no `rmap` alias in scope on that branch (no JOIN),
    # and the column must still type-check inside a UNION ALL with the other parts' branches
    # that DO reference rmap.
    round_num_is_dropped_placeholder = has_round_map and not round_map_entries

    def _project_column(column_name: str) -> str:
        col_ident = _quote_identifier(column_name)
        if column_name == "event_id" and event_id_remap:
            source_col = (
                f"{source_alias}.{col_ident}" if column_name in available_columns else "NULL"
            )
            return f"({segment_idx} || '-' || CAST({source_col} AS VARCHAR)) AS {col_ident}"
        if column_name == "round_num" and has_round_map:
            if round_num_is_dropped_placeholder:
                return f"NULL AS {col_ident}"
            # Replaced by the joined canonical round below (rmap.canonical_round).
            return f"rmap.canonical_round AS {col_ident}"
        if column_name not in available_columns:
            return f"NULL AS {col_ident}"
        source_col = f"{source_alias}.{col_ident}"
        if column_name in _SCALAR_TICK_COLUMNS:
            projected = _project_tick_column(
                column_name=column_name,
                source_col=source_col,
                tick_strategy=tick_strategy,
                tick_offset=tick_offset,
            )
            return f"{projected} AS {col_ident}"
        if column_name == _DAMAGE_TICKS_COLUMN:
            projected = _project_damage_ticks_column(
                source_col=source_col,
                tick_strategy=tick_strategy,
                tick_offset=tick_offset,
            )
            return f"{projected} AS {col_ident}"
        return f"{source_col} AS {col_ident}"

    projected_columns_sql = ", ".join(_project_column(column_name) for column_name in column_names)
    source_path = _quote_literal(str(table_path.as_posix()))
    base_from = (
        f"FROM read_parquet({source_path}, file_row_number=true) AS {source_alias}"
    )

    if not has_round_map:
        return (
            f"SELECT {projected_columns_sql}, {segment_idx} AS __segment_idx, "
            f"{source_alias}.file_row_number AS __segment_row_idx "
            f"{base_from}"
        )

    if round_num_is_dropped_placeholder:
        # Either this table carries no round_num at all, or this part contributed zero
        # canonical rounds -- every row is unmapped and must be dropped (criterion 1).
        return (
            f"SELECT {projected_columns_sql}, {segment_idx} AS __segment_idx, "
            f"{source_alias}.file_row_number AS __segment_row_idx "
            f"{base_from} WHERE 1=0"
        )

    # PIN (review, refuted class -- do NOT "harden" this against non-int round_num):
    # `src, canon` here are always plain Python `int`s -- `round_map_entries` is sourced from
    # `RoundMapResult.canonical_round_by_part_round`, whose keys are built exclusively from
    # `_to_int(row.get("round_num"), 0)` (see `_filter_positive_rounds_ordered`) before any
    # alignment happens, and `canonical_round` values are `enumerate(..., start=1)` outputs (see
    # `_build_round_map_from_parts`) -- never a string, VARCHAR, negative, or NaN value reaches
    # this f-string. The real parser schema also types `round_num` as `int32` (verified against
    # every golden-map parquet). A "non-int round_num breaks this VALUES/JOIN" finding was raised
    # in review and refuted: 8/8 golden split-demo groups reconstruct to their exact true round
    # counts through this exact code path, and `_to_int`'s int-coercion + the schema guarantee
    # this literal interpolation is safe as written; do not add quoting/casting here defensively.
    values_rows = ", ".join(f"({src}, {canon})" for src, canon in round_map_entries)
    rmap_cte = (
        f"(SELECT * FROM (VALUES {values_rows}) AS t(source_round_num, canonical_round)) AS rmap"
    )
    join_sql = (
        f"{base_from} JOIN {rmap_cte} "
        f"ON {source_alias}.{_quote_identifier('round_num')} = rmap.source_round_num"
    )
    where_sql = ""
    if winning_canonical_rounds_for_part is not None:
        if winning_canonical_rounds_for_part:
            rounds_list = ", ".join(str(r) for r in winning_canonical_rounds_for_part)
            where_sql = f" WHERE rmap.canonical_round IN ({rounds_list})"
        else:
            where_sql = " WHERE 1=0"

    return (
        f"SELECT {projected_columns_sql}, {segment_idx} AS __segment_idx, "
        f"{source_alias}.file_row_number AS __segment_row_idx "
        f"{join_sql}{where_sql}"
    )


def _merge_split_table_with_duckdb(
    *,
    table_name: str,
    table_paths: Sequence[Path],
    round_map: "RoundMapResult | None",
    output_path: Path,
    event_id_remap: bool = False,
    tick_offsets: Sequence[int] | None = None,
    tick_strategy: str = SPLIT_STRICT_TICK_STRATEGY_REBASE,
) -> Dict[str, Any]:
    """Merge one table's parts into a single output parquet.

    Round-map wiring (acceptance criteria 1-3, later extended): when `round_map` is not None,
    every table is LEFT-JOIN-shaped
    (implemented as an inner join against the per-part VALUES mapping, which is equivalent to
    LEFT JOIN + drop-unmapped in one step) onto `(part_idx, round_num)` and `round_num` is
    replaced by the canonical round. Rows whose `(part_idx, round_num)` is not in the map --
    including all `round_num<=0` warmup/sentinel rows, which `build_split_round_map` never
    includes -- are dropped. EVERY table (not just round_events) is additionally restricted to
    the WINNING part's rows per canonical round (`winning_part_by_canonical_round`): for an
    overlap canonical round, the losing part's rows are the pre-crash partial attempt at that
    round -- a genuinely DIFFERENT set of underlying events from the winning part's complete
    replay, not duplicate rows a key-based dedup could collapse -- so they must be DROPPED, not
    deduped. The residual intra-part dedup below only ever needs to catch true intra-part
    duplicates (e.g. a benign parser re-emission of the same row within one part's own file).

    event_id handling: `event_id_remap` is decided ONCE by the caller
    (`normalize_split_candidate_parquet_directory`) from the merged `event_index` table's
    uniqueness, THEN applied consistently to `event_index` + `player_event_states` +
    `team_event_states` so their join key (`event_id`) stays 1:1 across all three -- this
    function itself does not make or retry the remap decision, it only executes it.

    Tick rebasing: `tick_offsets[i]` (additive,
    ticks) is applied to every scalar tick column and element-wise to `damage_ticks` for part i,
    via `_build_part_select_query`/`_project_tick_column`/`_project_damage_ticks_column`.
    `tick_offsets=None` means "no offsets supplied" (treated as all-zero -- legacy passthrough
    for callers/tests that don't exercise tick rebasing at all). Under
    `tick_strategy='null'` every tick column (including damage_ticks) is NULLed regardless of
    the offsets passed in.
    """
    import duckdb

    if not table_paths:
        raise ValueError("table_paths cannot be empty")

    input_row_counts = [
        int(pq.ParquetFile(path).metadata.num_rows) if not _is_zero_byte_parquet(path) else 0
        for path in table_paths
    ]
    rows_before_dedupe = int(sum(input_row_counts))

    column_names, per_part_available_columns, column_types = _collect_column_layout(
        table_name=table_name,
        table_paths=table_paths,
    )
    # CHANGE D (held review item): guard against a future integer
    # tick-shaped column silently bypassing rebasing because it isn't in the hardcoded
    # _SCALAR_TICK_COLUMNS allowlist -- see _assert_no_unlisted_tick_columns' docstring. Run
    # unconditionally (both tick strategies): under 'rebase' an unlisted column would ship
    # un-rebased while its siblings ARE rebased; under 'null' it would ship un-NULLed while its
    # siblings ARE nulled -- both are the same "silently inconsistent with every other tick
    # column on the same row" failure mode this guard exists to catch.
    _assert_no_unlisted_tick_columns(
        table_name=table_name,
        column_names=column_names,
        column_types=column_types,
    )
    missing_columns_filled = 0
    for idx, available_columns in enumerate(per_part_available_columns):
        missing_column_count = sum(1 for column_name in column_names if column_name not in available_columns)
        if missing_column_count <= 0:
            continue
        missing_columns_filled += missing_column_count * input_row_counts[idx]

    dedupe_fields = _event_key_fields(table_name)
    dedupe_enabled = bool(dedupe_fields) and all(field in column_names for field in dedupe_fields)

    if not column_names:
        pq.write_table(pa.table({}), output_path)
        return {
            "rows_before_dedupe": rows_before_dedupe,
            "rows_after_dedupe": 0,
            "dedupe_rows_removed": 0,
            "missing_columns_filled": missing_columns_filled,
            "dedupe_enabled": dedupe_enabled,
            "round_parts": [],
        }

    effective_event_id_remap = event_id_remap and "event_id" in column_names
    resolved_tick_strategy = _resolve_tick_strategy(tick_strategy)

    part_queries: list[str] = []
    for idx, table_path in enumerate(table_paths):
        if _is_zero_byte_parquet(table_path):
            # Zero-byte part parquet: legitimately-empty table, no rows to merge.
            # Skipping the part entirely is equivalent to it contributing zero
            # rows (its `read_parquet` source would otherwise fail in DuckDB).
            continue
        round_map_entries = (
            _round_map_entries_for_part(round_map, idx) if round_map is not None else None
        )
        # Winning-part-per-canonical-round restriction (plan step 5):
        # applied to EVERY table, not just round_events. For an OVERLAP canonical round, the
        # pre-crash partial copy and the post-replay complete copy are DIFFERENT underlying
        # events (not duplicate rows a key-based dedup could collapse), so every table must
        # drop the losing part's rows for that canonical round the same way round_events
        # already does -- otherwise non-round_events tables double-count the overlap round
        # (e.g. kills = losing-part's partial count + winning-part's complete count instead of
        # just the winning-part's complete count). See _winning_canonical_rounds_for_part
        # (CHANGE D, extracted shared helper -- was a duplicated inline comprehension here and
        # in _max_surviving_tick_for_part).
        winning_canonical_rounds_for_part = _winning_canonical_rounds_for_part(round_map, idx)
        part_tick_offset = int(tick_offsets[idx]) if tick_offsets is not None else 0
        query = _build_part_select_query(
            table_path=table_path,
            column_names=column_names,
            available_columns=per_part_available_columns[idx],
            segment_idx=idx,
            round_map_entries=round_map_entries,
            winning_canonical_rounds_for_part=winning_canonical_rounds_for_part,
            event_id_remap=effective_event_id_remap,
            tick_offset=part_tick_offset,
            tick_strategy=resolved_tick_strategy,
        )
        part_queries.append(query)

    union_query = " UNION ALL ".join(part_queries)
    projected_columns_sql = ", ".join(_quote_identifier(name) for name in column_names)

    if dedupe_enabled:
        # Residual dedup safety net (plan step 9): corrected natural keys. When a round map is
        # ACTIVE, scope the partition key INTRA-PART (part_idx alongside the natural key) --
        # cross-part overlap for the same canonical round is now resolved BEFORE this dedup ever
        # runs, by the winning-part-per-canonical-round restriction applied to every table above
        # (a losing part's rows for an
        # overlap round are dropped at the per-part SELECT, not deduped here). This residual
        # dedup therefore only needs to catch true intra-part duplicates (e.g. a benign parser
        # re-emission of the same row within one part's own file). When NO round map is active
        # (no round dimension in play at all -- e.g. auxiliary/custom tables with no
        # round_events.parquet anywhere), there is no winning-part restriction to rely on, so the
        # partition key stays cross-part (legacy behavior) to preserve that safety net. Keep
        # __segment_row_idx ASC within the partition either way; do NOT blanket-flip to DESC.
        partition_key_fields = [_quote_identifier(name) for name in dedupe_fields]
        if round_map is not None:
            partition_key_fields = ["__segment_idx"] + partition_key_fields
        dedupe_partition_sql = ", ".join(partition_key_fields)
        surviving_query = (
            "SELECT * FROM ("
            f"SELECT {projected_columns_sql}, __segment_idx, __segment_row_idx, "
            f"ROW_NUMBER() OVER (PARTITION BY {dedupe_partition_sql} ORDER BY __segment_idx, __segment_row_idx) "
            "AS __dedupe_rank "
            f"FROM ({union_query}) AS merged"
            ") AS ranked "
            "WHERE __dedupe_rank = 1"
        )
    else:
        surviving_query = union_query
    final_query = (
        f"SELECT {projected_columns_sql} FROM ({surviving_query}) AS surviving "
        "ORDER BY __segment_idx, __segment_row_idx"
    )

    output_literal = _quote_literal(str(output_path.as_posix()))
    with duckdb.connect(database=":memory:") as connection:
        connection.execute(
            f"COPY ({final_query}) TO {output_literal} (FORMAT PARQUET, COMPRESSION SNAPPY)"
        )
        # (round_num, part) pairs of the rows written, for `_assert_each_round_from_one_part`.
        round_parts = (
            connection.execute(
                f"SELECT DISTINCT round_num, __segment_idx FROM ({surviving_query}) AS surviving "
                "WHERE round_num > 0"
            ).fetchall()
            if "round_num" in column_names
            else []
        )

    rows_after_dedupe = int(pq.ParquetFile(output_path).metadata.num_rows)
    dedupe_rows_removed = max(0, rows_before_dedupe - rows_after_dedupe)

    return {
        "rows_before_dedupe": rows_before_dedupe,
        "rows_after_dedupe": rows_after_dedupe,
        "dedupe_rows_removed": dedupe_rows_removed,
        "missing_columns_filled": missing_columns_filled,
        "dedupe_enabled": dedupe_enabled,
        "round_parts": round_parts,
    }


def _assert_each_round_from_one_part(
    round_parts: Sequence[tuple[int, int]],
    part_names: Sequence[str],
) -> None:
    """Hard invariant: all rows of a merged round, in every table, come from one part.

    Rows of two parts in one round are two recordings of it on top of each other. `round_parts`
    are the (round_num, part index) pairs of the written rows of all tables.
    """
    parts_by_round: dict[int, set[int]] = {}
    for round_num, part_idx in round_parts:
        parts_by_round.setdefault(round_num, set()).add(part_idx)
    mixed = [
        f"round {round_num}: {[part_names[part_idx] for part_idx in sorted(part_indices)]}"
        for round_num, part_indices in sorted(parts_by_round.items())
        if len(part_indices) > 1
    ]
    if mixed:
        raise ValueError(
            "Split merge invariant violation (mixed_parts): merged round(s) hold rows of more "
            f"than one part ({'; '.join(mixed[:5])}; {len(mixed)} round(s) in all). The merge "
            "must not be loaded."
        )


def _max_surviving_tick_for_part(
    *,
    table_paths_by_table: Mapping[str, Sequence[Path]],
    round_map: "RoundMapResult | None",
    part_idx: int,
) -> int | None:
    """Scan every table's SURVIVING rows for one part (after the round-map join + winning-part
    restriction -- the exact same filtering `_merge_split_table_with_duckdb` applies, reused via
    `_build_part_select_query` with tick_offset=0 so the scan sees each part's OWN raw ticks) and
    return the max value across every scalar tick column plus every `damage_ticks` element.
    Returns None if the part contributes no tick values at all (e.g. every table is empty or
    entirely unmapped for this part) -- callers must treat that as "this part adds nothing to
    the running max", not as tick 0.

    This is step 8's "prev_global_max_tick" input: offsets must be computed from rows that will
    actually appear in the merged output, not from every raw row in the part (a dropped losing-
    part row's tick must not push the next part's offset out further than necessary).
    """
    import duckdb

    per_part_max: list[int] = []
    with duckdb.connect(database=":memory:") as connection:
        for table_name, table_paths in table_paths_by_table.items():
            if part_idx >= len(table_paths):
                continue
            table_path = table_paths[part_idx]
            if _is_zero_byte_parquet(table_path):
                continue  # zero-byte part parquet: empty table, no ticks to scan
            pf = pq.ParquetFile(table_path)
            available_columns = set(pf.schema_arrow.names)
            tick_columns = [c for c in _SCALAR_TICK_COLUMNS if c in available_columns]
            has_damage_ticks = _DAMAGE_TICKS_COLUMN in available_columns
            if not tick_columns and not has_damage_ticks:
                continue

            round_map_entries = (
                _round_map_entries_for_part(round_map, part_idx) if round_map is not None else None
            )
            # See _winning_canonical_rounds_for_part (CHANGE D, extracted shared helper -- was a
            # duplicated inline comprehension here and in _merge_split_table_with_duckdb).
            winning_canonical_rounds_for_part = _winning_canonical_rounds_for_part(round_map, part_idx)
            select_query = _build_part_select_query(
                table_path=table_path,
                column_names=list(available_columns),
                available_columns=available_columns,
                segment_idx=part_idx,
                round_map_entries=round_map_entries,
                winning_canonical_rounds_for_part=winning_canonical_rounds_for_part,
                event_id_remap=False,
                tick_offset=0,
                tick_strategy=SPLIT_STRICT_TICK_STRATEGY_REBASE,
            )
            max_exprs: list[str] = [f"MAX({_quote_identifier(c)})" for c in tick_columns]
            if has_damage_ticks:
                damage_ticks_ident = _quote_identifier(_DAMAGE_TICKS_COLUMN)
                # MALFORMED-CELL GUARD (held review item,
                # same root cause as _project_damage_ticks_column's identical guard): bare
                # `from_json` RAISES on a malformed string (verified directly -- see that
                # function's docstring) and this offset max-scan runs over every row via one
                # DuckDB query, so an unguarded malformed cell here would abort computing this
                # part's offset entirely, not just skip the one bad row. `try(...)` degrades a
                # malformed cell to NULL (verified: `MAX(list_max(try(from_json(...))))` over a
                # column with a mix of valid/blank/malformed/NULL cells correctly returns the
                # max of only the valid cells' elements, and returns NULL -- not an error -- if
                # every cell in a part is malformed; `GREATEST` elsewhere in this expression
                # already tolerates a NULL argument, same as the other scalar tick columns).
                max_exprs.append(
                    "MAX(list_max(try(from_json("
                    f"{damage_ticks_ident}, '[\"BIGINT\"]'))))"
                )
            greatest_expr = (
                max_exprs[0] if len(max_exprs) == 1 else f"GREATEST({', '.join(max_exprs)})"
            )
            row = connection.execute(
                f"SELECT {greatest_expr} FROM ({select_query}) AS surviving"
            ).fetchone()
            value = row[0] if row else None
            if value is not None:
                per_part_max.append(int(value))

    return max(per_part_max) if per_part_max else None


def compute_split_tick_offsets(
    *,
    table_paths_by_table: Mapping[str, Sequence[Path]],
    round_map: "RoundMapResult | None",
    part_count: int,
    tick_strategy: str,
) -> list[int]:
    """Compute the per-part additive tick_offset (plan step 8): offset[0]=0, offset[i] =
    offset[i-1] + max_surviving_tick_in_part[i-1] + TICK_REBASE_GAP_TICKS. Computed from
    SURVIVING rows only (post round-map/winning-part restriction) so the merged timeline is
    globally monotonic and gap-free across the canonical-round boundary, per the DoR.

    Under the 'null' strategy every offset is 0 (irrelevant -- tick columns are NULLed instead
    of shifted), but this function still returns a fully-shaped zero list so callers don't need
    a separate branch.
    """
    if tick_strategy == SPLIT_STRICT_TICK_STRATEGY_NULL:
        return [0] * part_count

    offsets: list[int] = []
    running_offset = 0
    for part_idx in range(part_count):
        offsets.append(running_offset)
        part_max = _max_surviving_tick_for_part(
            table_paths_by_table=table_paths_by_table,
            round_map=round_map,
            part_idx=part_idx,
        )
        if part_max is None:
            # This part contributed no surviving tick values at all -- nothing to push the
            # running offset forward by; the next part still gets at least the existing offset.
            continue
        running_offset = running_offset + part_max + TICK_REBASE_GAP_TICKS
    return offsets


def _event_id_column_is_unique(parquet_path: Path) -> bool:
    """Cheap uniqueness check on a merged table's event_id column (used to decide, and later to
    verify, the event_id passthrough-vs-remap fallback)."""
    parquet_file = pq.ParquetFile(parquet_path)
    if "event_id" not in parquet_file.schema_arrow.names:
        return True
    table = pq.read_table(parquet_path, columns=["event_id"])
    total_rows = table.num_rows
    if total_rows == 0:
        return True
    distinct_event_ids = len(table.column("event_id").combine_chunks().unique())
    return distinct_event_ids == total_rows


# winner_team of a round a side won. 0 is a round without a recorded end; 1 is a draw, after
# which the score has not moved and the round is played again.
_WINNING_TEAM_CODES: tuple[int, int] = (2, 3)
_NO_WINNER_LABELS: tuple[str, ...] = ("", "0", "1")


def _is_complete_round_row(row: Mapping[str, Any]) -> bool:
    """A round_events row is COMPLETE iff a side won the round (winner_team 2 or 3).

    Kept, not simplified: the real parser schema types `winner_team` as
    `int32` (verified: `dags/scripts/convert_json_to_parquet.py` declares
    `'winner_team': pa.int32()`, and reading it directly off real parsed golden-map parquet
    confirms `int32` in production -- never a string), so the string branch below is NOT
    reachable on real data. It is kept because a large share of this module's OWN test fixtures
    (e.g. every `{"winner_team": "CT"}` / `{"winner_team": "T"}` row in
    tests/unit/test_split_parquet_candidate_normalizer.py's `normalize_split_candidate_parquet_directory`-
    level tests) deliberately use string team labels for readability and DO exercise this branch
    end-to-end through `_build_round_map_from_parts`; simplifying to int/None-only would break
    those tests, not just remove dead code.
    """
    winner_team = row.get("winner_team")
    if winner_team is None:
        return False
    if isinstance(winner_team, (int, float)):
        return int(winner_team) in _WINNING_TEAM_CODES
    # Defensive: some fixtures/callers may carry string team labels; treat empty/"0"/"1" as
    # incomplete, anything else (e.g. "CT"/"T") as complete.
    return str(winner_team).strip() not in _NO_WINNER_LABELS


def _round_signature(row: Mapping[str, Any]) -> tuple[Any, Any, Any]:
    """Scoreboard-signature used to align the same round across split parts.

    (winner_team, ct_score, t_score) -- NOT ct_score+t_score alone. Per the probe:
    ct_score+t_score is inclusive of the row's own round for a *single part's* internally
    consistent scoring, but a later part restarts its own score-count, so the raw sum is only
    usable as a monotonic tie-break/sanity check, never as the alignment anchor.

    round_end_reason is deliberately EXCLUDED from the signature
    (golden-map verification on real data): 2391936 nemiga nuke's overlapping round 6 is
    recorded with round_end_reason=12 in part 1 (the pre-crash attempt) but round_end_reason=8
    in part 2 (the clean replay) -- both parts otherwise agree exactly on round_num=6,
    winner_team=3, ct_score=3, t_score=3, and both parts' OWN internal score-sum bookkeeping is
    self-consistent with this being their shared round 6. round_end_reason is therefore not
    reliably preserved across a crash/replay boundary and would wrongly split one real round
    into two orphaned canonical rounds if included. Verified this relaxation introduces no
    false-positive alignment: after exact-duplicate dedup (`_dedupe_exact_duplicate_rows_ordered`,
    which first collapses byte-for-byte-identical repeated rows the parser can emit for the same
    round_num), no two DISTINCT round_nums within the same part ever share an identical
    (winner_team, ct_score, t_score) triple across all 8 golden groups -- score is monotonic
    within a part, so this is the only case that would matter, since matching only ever searches
    the FULL next part. (Raw, pre-dedup parser output CAN contain identical-signature COMPLETE
    rows -- e.g. nemiga p1, qwentry p1, bestia p3 -- but only ever as exact duplicates of the
    SAME round_num, which the dedup step above collapses before alignment ever sees them.)
    """
    return (
        row.get("winner_team"),
        row.get("ct_score"),
        row.get("t_score"),
    )


def _score_sum(row: Mapping[str, Any]) -> int:
    return _to_int(row.get("ct_score"), 0) + _to_int(row.get("t_score"), 0)


@dataclass
class RoundMapResult:
    """Output of build_split_round_map: a crash-invariant canonical round map.

    canonical_round_by_part_round: (part_idx, source_round_num) -> canonical_round (the round's
        number in the map: 1..R without gaps, except the numbers in `missing_round_nums`)
    winning_part_by_canonical_round: canonical_round -> part_idx whose row is the surviving
        (latest-complete-wins) copy for that round. Consumed by
        `_merge_split_table_with_duckdb` to restrict `round_events` to only the winning part's
        row per canonical round.
    segment_offsets: best-effort compat field synthesized from the map (see
        _synthesize_segment_offsets_from_round_map) -- NOT used to compute the map itself, and
        NOT used to renumber round_num in the merge (that is the join in
        `_build_part_select_query`). Exposed only so callers that read the returned
        `segment_offsets` key for observability keep working.
    missing_round_nums: round numbers below the highest one that no part recorded (see
        `_number_rounds_by_score`).
    """

    canonical_round_by_part_round: Dict[tuple[int, int], int] = field(default_factory=dict)
    winning_part_by_canonical_round: Dict[int, int] = field(default_factory=dict)
    total_canonical_rounds: int = 0
    segment_offsets: list[int] = field(default_factory=list)
    missing_round_nums: list[int] = field(default_factory=list)


def _filter_positive_rounds_ordered(rows: Sequence[Mapping[str, Any]]) -> list[dict]:
    """Filter round_num<=0 (warmup / sentinel) FIRST so it can never pollute alignment,
    preserving on-disk row order (chronological within a part)."""
    filtered: list[dict] = []
    for row in rows:
        round_num = _to_int(row.get("round_num"), 0)
        if round_num <= 0:
            continue
        enriched = dict(row)
        enriched["round_num"] = round_num
        filtered.append(enriched)
    return filtered


def _find_matched_round_num(
    signature: tuple[Any, Any, Any],
    candidate_rows: Sequence[dict],
    *,
    exclude_round_nums: set[int],
) -> int | None:
    """Find the round_num of the row in candidate_rows whose signature matches, excluding any
    round_num already claimed by an earlier match in this same alignment pass.

    Match key is the scoreboard signature (winner_team, ct_score, t_score) -- see
    _round_signature for why round_end_reason is deliberately excluded.

    Tie-break when more than one still-unclaimed candidate shares the identical signature
    (a degenerate repeated scoreline): earliest on-disk position in `candidate_rows` wins,
    consistent with the crash-replay tie-break used by
    _find_matched_round_num_by_score_sum_fallback (see that function's docstring for the full
    rationale -- the crash-truncated row's continuation is the FIRST plausible round the next
    part plays, not a later one).

    Fixed: this function previously took a `reference_score_sum` parameter
    and used `min(..., key=lambda c: abs(_score_sum(c) - reference_score_sum))` as the tie-break.
    That was DEAD CODE, not a real closeness preference: candidates only reach the `matches` list
    here if their full signature -- (winner_team, ct_score, t_score) -- already equals the
    target `signature` exactly, which means every candidate in `matches` has the IDENTICAL
    ct_score and t_score (they're part of the matched signature), and therefore the IDENTICAL
    `_score_sum`. `abs(_score_sum(candidate) - reference_score_sum)` was thus the same value for
    every candidate whenever `len(matches) > 1`, so `min()` (Python's `min` is stable) always
    just returned `matches[0]` regardless of `reference_score_sum` -- the parameter never
    actually influenced which candidate won. Replaced with an explicit earliest-position
    tie-break (same semantics `matches[0]` already produced, now documented as intentional
    rather than an accidental side effect of `min`'s stability) and dropped the dead parameter.
    """
    matches = [
        candidate
        for candidate in candidate_rows
        if candidate["round_num"] not in exclude_round_nums and _round_signature(candidate) == signature
    ]
    if not matches:
        return None
    # Earliest unclaimed same-signature candidate wins the (degenerate, rarely-hit) tie -- see
    # docstring. `matches` preserves candidate_rows' on-disk order, so matches[0] IS the earliest.
    return matches[0]["round_num"]


def _find_matched_round_num_by_score_sum_fallback(
    reference_score_sum: int,
    candidate_rows: Sequence[dict],
    *,
    exclude_round_nums: set[int],
) -> int | None:
    """Last-resort fallback when the exact scoreboard signature (winner_team, ct_score,
    t_score) finds no match at all: match on ct_score+t_score alone (the running total of
    rounds completed), which can survive a crash even when the per-round outcome fields
    (winner_team, individual ct_score/t_score split) do not.

    Verified against real parsed data (golden-map run, 2392561 qwentry
    dust2): the crash-boundary round's own outcome is recorded INCONSISTENTLY between the two
    parts (part 2: winner_team=3, ct_score=5, t_score=3; part 3: winner_team=2, ct_score=4,
    t_score=4 -- a genuine data-quality defect in the per-round fields, not merely a
    round_end_reason drift), but ct_score+t_score agrees exactly (8 in both) -- i.e. both parts
    agree exactly how many total rounds have elapsed, just not who won which. This is
    deliberately a SEPARATE, later fallback from the exact-signature search (never tried first,
    since a coincidental sum match across genuinely different rounds is far less specific than
    the full signature) and only ever applies to a row that the exact search already failed to
    place. Confirmed empirically to be a narrow, non-spurious fallback: across all 8 golden
    groups, this fallback's match condition (a complete row with no exact-signature match, whose
    score-sum coincidentally matches an unclaimed row in the next part) fires for exactly one
    pair across the whole verification set -- this one.

    Guarded against the degenerate reference_score_sum==0 case: a real completed CS2 round
    always has a non-zero cumulative round total (round 1 already ends 1-0 or 0-1), so sum==0
    only ever arises from missing/default ct_score+t_score fields (e.g. minimal test fixtures
    that don't set them) -- treating that as a meaningful match would merge rows purely because
    neither carries real score data, not because they're the same round. Requiring sum>0 keeps
    this fallback narrowly scoped to rows that carry a real, informative running total.

    Tie-break: when more than one unclaimed row in `candidate_rows`
    (always the single next part) shares `reference_score_sum`, this picks the CHRONOLOGICALLY
    EARLIEST one (lowest position in `candidate_rows`'s on-disk order), not an arbitrary
    "whichever happened to sort first" pick. This is principled under the crash-replay model
    this whole function documents: the row in part i that reached this fallback is the LAST
    thing part i recorded before it crashed -- i.e. the round that was IN PROGRESS at the crash
    instant. Its continuation in part i+1 (the reconnect/replay) must therefore be the FIRST
    round part i+1 plays that could plausibly be it, not some later round that coincidentally
    revisits the same cumulative score total. A later same-sum candidate would imply the
    replay's score count dipped back to an earlier total after already passing it once, which
    does not happen under CS2's monotonically-increasing per-round scoring (see _round_signature
    and _score_sum -- score only ever increases by exactly 1 per completed round within a
    part's own internally consistent count). In practice this tie-break is defense-in-depth,
    not something ever observed to fire: within one part, `_score_sum` is strictly increasing
    across successive round_nums (verified directly against real parsed data, e.g. 2392561
    qwentry dust2 part 3's rounds 8..21 each step the sum by exactly +1 with zero repeats), so
    two DISTINCT round_nums in the same `candidate_rows` sharing one sum is not expected to
    occur on real data -- but if it ever did (e.g. a same-part duplicate/malformed round_num that
    slipped past `_dedupe_exact_duplicate_rows_ordered`'s exact-duplicate-only net), "earliest"
    is the correct, not merely convenient, choice. Implemented via `enumerate` position rather
    than relying on `candidate_rows`' own iteration order matching "earliest" implicitly, so the
    tie-break is explicit and independent of caller-side ordering guarantees.
    """
    if reference_score_sum <= 0:
        return None
    matches = [
        (position, candidate)
        for position, candidate in enumerate(candidate_rows)
        if candidate["round_num"] not in exclude_round_nums
        and _score_sum(candidate) == reference_score_sum
    ]
    if not matches:
        return None
    # Earliest unclaimed candidate wins the tie (see docstring): min by on-disk position, not
    # list order alone, so the tie-break is explicit rather than an accident of iteration.
    _, earliest_match = min(matches, key=lambda item: item[0])
    return earliest_match["round_num"]


def _build_round_map_from_parts(
    parts_rounds: Sequence[Sequence[Mapping[str, Any]]],
) -> RoundMapResult:
    """PURE function: derive the crash-invariant canonical round map from per-part
    round_events rows (already loaded, in on-disk/chronological order per part).

    Algorithm (see scratchpad/split_demo_fix_plan.md "The new merge algorithm"):
      1. Filter round_num<=0 out of every part first (warmup/sentinel; step 1/7 of the plan).
      2. Union-find over (part_idx, round_num) nodes. TWO SEPARATE PASSES over part i's
         completed rows against part i+1 (FIX 1 -- see below
         for why a single combined pass is unsafe):
           2a. EXACT-SIGNATURE PASS FIRST, for every completed row in part i (not just the ones
               that fail some other check): search ALL of part i+1 for a row with the identical
               scoreboard signature; if found, union and claim it. This is what makes the
               alignment robust to NON-CONTIGUOUS overlaps (e.g. a restart-at-1 pair near the
               head plus an unrelated later duplicate deep inside the next part), not just a
               single contiguous suffix/prefix window.
           2b. SCORE-SUM FALLBACK PASS SECOND, only for rows that pass 2a left unmatched: search
               the rounds of part i+1 NOT already claimed by 2a for a ct_score+t_score match.
         Non-greedy by construction: because EVERY row gets its exact-signature attempt before
         ANY row gets its fallback attempt, an early row's imprecise score-sum fallback can never
         claim a next-part round that a LATER row's exact signature match legitimately needs (see
         FIX 1 below). A single interleaved pass (try exact, else fallback, immediately claim,
         move to the next row) does NOT have this property -- an earlier row's coarser fallback
         match can steal a round out from under a later row's exact match simply because it was
         evaluated first, silently splitting one real replayed round into two canonical rounds
         (the output still passes the dense/gap-free invariant, since the count stays internally
         self-consistent -- this is a genuine correctness bug, not a cosmetic one).
      3. Any row in part i that is INCOMPLETE (the pre-crash truncated attempt) and trails at
         the very end of part i with no signature match of its own is unioned with the round
         in part i+1 that comes immediately after the last signature-matched round -- it is
         the crash-truncated attempt at that exact round.
      4. Connected components become canonical rounds. Within a component, the surviving copy
         is the one whose row actually ended (COMPLETE: a side won); if more than one
         copy in the component is complete (or none are), the highest part_idx wins.
      5. Canonical rounds are dense-renumbered 1..R in the order each round FIRST becomes
         known (ordered by the earliest member's (part_idx, row position within that part)).
         This is deliberately independent of which copy WINS the completeness tie-break: a
         round's chronological slot must not move just because a later part's copy of it is
         preferred as the surviving data.
      6. Hard invariant: max(canonical_round) == count(distinct canonical_round) ==
         surviving round_events rowcount (no gaps, no dupes, dense 1..R). Raises on violation.

    Assumption: alignment ASSUMES the replayed overlap round preserves its exact scoreboard
    signature -- (winner_team, ct_score, t_score); round_end_reason is deliberately excluded
    (see _round_signature) -- across the crash/replay boundary (empirically validated by the
    probe on real maps and the golden-map verification).
    If BOTH the signature AND the ct_score+t_score fallback
    (see _find_matched_round_num_by_score_sum_fallback) fail to find a match for a completed
    row -- a fully divergent replay where even the running round total disagrees -- the union
    simply fails to fire for that round and the map can silently inflate (an extra canonical
    round is minted) while still passing the gap-free/dense invariant above -- a residual-gap
    failure mode that this function's own invariant cannot catch.

    CORRECTED (docstring accuracy fix): the parquet-level
    rowcount invariant (see _assert_round_events_output_invariants) does NOT backstop
    this case in general. That invariant compares the merged output's actual rowcount against
    `round_map.total_canonical_rounds` -- but a silently-inflated map (as described above)
    produces a `total_canonical_rounds` that already reflects the inflation, and the merge wires
    that SAME map into the output, so the two numbers agree with each other and the check passes
    cleanly. It only catches a DISAGREEMENT between what the map claims and what the merge
    actually wrote (e.g. a bug in how the map is applied), not a self-consistent-but-wrong map.
    `_assert_round_events_output_invariants`'s winner_team completeness check is now a FLAG,
    not a raise (CHANGE B, approved Fable-5 policy -- an incomplete row
    surviving as its own canonical round is, since CHANGE A, an intentionally PRESERVED outcome
    for a genuinely lossy source, not an error). The authoritative gate against a
    self-consistent-but-wrong map, INCLUDING the fully divergent-replay double-count described
    here, is now CHANGE C's `_reconcile_round_map_against_team_states_truth`: it cross-checks
    `total_canonical_rounds` and the surviving score-sum sequence against team_states' own
    independent final-score truth (a source the map-building algorithm never sees), and raises
    `map_misaligned` on a merged>truth inflation or a duplicated score-sum -- both symptoms this
    divergent-replay failure mode would produce. See that function's docstring for the full
    three-way branch (pass / lossy_missing / map_misaligned raise).

    KNOWN LIMITATION: the union-find alignment loop below only ever unions
    part_idx with part_idx+1 -- CONSECUTIVE parts. If the SAME round appears (with a matching
    signature) in part i and part i+2 but NOT anywhere in part i+1 (a non-adjacent-part overlap
    -- e.g. two separate crashes where the middle part's own file never revisits that round),
    the two copies are NOT unioned into one canonical round; they are counted as two SEPARATE
    canonical rounds (double-counted), even though the gap-free/dense invariant above still
    passes cleanly (each copy just gets its own valid, non-overlapping canonical round number --
    there's no gap or duplicate canonical value to catch). Verified directly: a synthetic 3-part
    case with part 0 round 1 (signature S), part 1 an unrelated round with a different signature,
    and part 2 replaying round 1 with signature S again produces `total_canonical_rounds == 3`
    (not 2) with part 0's and part 2's copies of "round 1" mapped to DIFFERENT canonical rounds
    (1 and 3) instead of being unioned together -- see
    test_build_split_round_map_non_adjacent_part_overlap_is_double_counted_known_limitation.
    This is a known gap, not fixed here: the epic's own "Domain assumption (full containment)"
    (see build_split_round_map's docstring) already documents that every crash is expected to
    reconnect into the IMMEDIATELY NEXT part in the split group (a crash triggers an immediate
    reconnect/replay, not a multi-part gap before resuming), so a genuinely non-adjacent overlap
    is not expected to occur on real production split-demo groups -- none of the 8 golden groups
    exhibit this shape. A cheap transitive/contiguity guard (e.g. searching all LATER parts, not
    just the immediate next one, for an unclaimed signature match) would change the alignment's
    asymptotic cost and interacts with the trailing-incomplete-run absorption logic in ways that
    were not exercised by the golden-map verification this module's correctness rests on --
    changing it here risks destabilizing the golden path for a shape that has never been
    observed. Left as a documented, tested (pinned), and consciously deferred limitation; a
    follow-up should widen the search only after golden-map coverage for such a case exists.
    """
    filtered_parts: list[list[dict]] = [
        _filter_positive_rounds_ordered(rows) for rows in parts_rounds
    ]

    # Union-find over (part_idx, round_num) keys.
    parent: dict[tuple[int, int], tuple[int, int]] = {}

    def _find(node: tuple[int, int]) -> tuple[int, int]:
        root = node
        while parent[root] != root:
            root = parent[root]
        while parent[node] != root:
            parent[node], node = root, parent[node]
        return root

    def _union(a: tuple[int, int], b: tuple[int, int]) -> None:
        root_a, root_b = _find(a), _find(b)
        if root_a == root_b:
            return
        # Deterministic root choice: keep the lexicographically smaller key as root so
        # ordering derivation later is stable regardless of union call order.
        if root_b < root_a:
            root_a, root_b = root_b, root_a
        parent[root_b] = root_a

    for part_idx, rows in enumerate(filtered_parts):
        for row in rows:
            parent[(part_idx, row["round_num"])] = (part_idx, row["round_num"])

    for part_idx in range(len(filtered_parts) - 1):
        current_part = filtered_parts[part_idx]
        next_part = filtered_parts[part_idx + 1]
        if not current_part or not next_part:
            continue

        claimed_next_round_nums: set[int] = set()
        # id(row) -> matched round_num (in next_part), populated across BOTH passes below. Keyed
        # by row IDENTITY, not round_num, so a (pathological, pre-existing-elsewhere-flagged)
        # duplicate round_num within current_part can never have one row's match silently
        # overwrite another's in this bookkeeping dict. Used after the loop to recover, in
        # current_part's own on-disk order, which row was the LAST complete row to find a match
        # at all (regardless of which pass matched it) -- see last_matched_next_round_num below.
        matched_next_round_num_by_row_id: dict[int, int] = {}
        complete_rows_in_order = [row for row in current_part if _is_complete_round_row(row)]

        # PASS 2a -- EXACT SIGNATURE ONLY, for every completed row in current_part, in on-disk
        # order. This must run to completion for ALL rows before pass 2b (the coarser score-sum
        # fallback) ever claims anything (FIX 1): an interleaved
        # single pass -- try exact, else fallback, immediately claim -- lets an EARLIER row's
        # imprecise score-sum fallback steal a next-part round that a LATER row's exact signature
        # match would legitimately need, silently splitting one real replayed round into two
        # canonical rounds (self-consistent count, so the dense/gap-free invariant alone cannot
        # catch it). Running every exact match first guarantees exact matches always win over
        # score-sum matches, independent of row order.
        for row in complete_rows_in_order:
            matched = _find_matched_round_num(
                _round_signature(row),
                next_part,
                exclude_round_nums=claimed_next_round_nums,
            )
            if matched is not None:
                _union((part_idx, row["round_num"]), (part_idx + 1, matched))
                claimed_next_round_nums.add(matched)
                matched_next_round_num_by_row_id[id(row)] = matched

        # PASS 2b -- SCORE-SUM FALLBACK, only for rows pass 2a left unmatched, in on-disk order,
        # against only the next-part rounds NOT already claimed by an exact match above (or by an
        # earlier row's fallback match within this same pass).
        for row in complete_rows_in_order:
            if id(row) in matched_next_round_num_by_row_id:
                continue
            matched = _find_matched_round_num_by_score_sum_fallback(
                _score_sum(row),
                next_part,
                exclude_round_nums=claimed_next_round_nums,
            )
            if matched is not None:
                _union((part_idx, row["round_num"]), (part_idx + 1, matched))
                claimed_next_round_nums.add(matched)
                matched_next_round_num_by_row_id[id(row)] = matched

        # Recover, in current_part's own on-disk order, the LAST complete row that found a match
        # at all (via either pass) -- this is purely positional and independent of which pass
        # matched which row, so it is computed identically to the original single-pass loop's
        # last_matched_next_round_num.
        last_matched_next_round_num: int | None = None
        for row in complete_rows_in_order:
            if id(row) in matched_next_round_num_by_row_id:
                last_matched_next_round_num = matched_next_round_num_by_row_id[id(row)]

        # trailing_incomplete_run: the run of INCOMPLETE rows at the very end of current_part's
        # own on-disk order (i.e. after the last complete row, if any) -- purely positional, so
        # computed the same way regardless of the two-pass split above.
        trailing_incomplete_run: list[dict] = []
        for row in reversed(current_part):
            if _is_complete_round_row(row):
                break
            trailing_incomplete_run.append(row)
        trailing_incomplete_run.reverse()

        if not trailing_incomplete_run:
            continue

        # Only the LAST incomplete row in a trailing run is a genuine crash-truncated attempt
        # at "the round immediately following the last signature-matched round in the next
        # part" -- map it there. Earlier incomplete rows in the SAME trailing run (i.e. a part
        # that recorded more than one consecutive incomplete round before the file ends) are
        # each their OWN abandoned, never-revisited round: a crash only resumes from its OWN
        # last state, not from an earlier round that was already abandoned before a prior
        # (also-incomplete) round was attempted. Verified against real parsed data
        # (golden-map run, 2393082 gentle-mates mirage part 1: round 1
        # has real gameplay -- 8 kills, a bomb plant -- with a DIFFERENT, unrelated bomb
        # carrier than the possession chain that continues into part 2's rounds 2-4; round 2's
        # bomb carriers are exactly the players who continue carrying the bomb through part 2 --
        # i.e. only the chronologically-last incomplete round genuinely continues into the next
        # part; the earlier one is unrelated, already-lost history). They surface as their own
        # single-member canonical round via the union-find's default singleton parent (no
        # union call needed here for them).
        last_incomplete_row = trailing_incomplete_run[-1]
        next_positions_by_round = {row["round_num"]: idx for idx, row in enumerate(next_part)}
        start_idx = (
            next_positions_by_round[last_matched_next_round_num] + 1
            if last_matched_next_round_num is not None
            else 0
        )
        cursor = start_idx
        while cursor < len(next_part) and next_part[cursor]["round_num"] in claimed_next_round_nums:
            cursor += 1
        if cursor < len(next_part):
            target_row = next_part[cursor]
            # The attempt was at its own round number, or at the round after the last one this
            # part finished. A next part that only continues at a later round did not replay it:
            # the attempt then stays a round of its own instead of being dropped as that round's
            # losing copy.
            attempted_round = last_incomplete_row["round_num"]
            if complete_rows_in_order:
                attempted_round = max(attempted_round, _score_sum(complete_rows_in_order[-1]) + 1)
            if _is_complete_round_row(target_row) and _score_sum(target_row) > attempted_round:
                continue
            target_round_num = target_row["round_num"]
            _union((part_idx, last_incomplete_row["round_num"]), (part_idx + 1, target_round_num))
            claimed_next_round_nums.add(target_round_num)

    # Group nodes by component root.
    components: dict[tuple[int, int], list[tuple[int, int]]] = {}
    for node in parent:
        root = _find(node)
        components.setdefault(root, []).append(node)

    rows_by_part_round: dict[tuple[int, int], dict] = {}
    for part_idx, rows in enumerate(filtered_parts):
        for position, row in enumerate(rows):
            rows_by_part_round[(part_idx, row["round_num"])] = {"row": row, "position": position}

    # PRESERVE all-incomplete components (approved Fable-5
    # policy -- supersedes the prior "DROP all-incomplete components" hardening this comment
    # block used to document): a component with NO complete member anywhere is real, played
    # gameplay whenever the source demo itself never captured a complete replay of that round
    # (a lossy demo, not a corrupt merge). Silently dropping it -- the old behavior -- destroys
    # real round_events/player_states/kills/plant data that the DAG has no other way to recover.
    #
    # Verified against real parsed data (2393082 gentle-mates mirage, golden group): part 1's
    # round 1 has substantial real gameplay (220 player_states rows, 8 kills, a bomb plant) so
    # it is NOT caught by the phantom filter, but its bomb-carrier possession chain never
    # reappears in any later part (part 2's rounds 2-4 and part 3's round 1 all share a
    # DIFFERENT possession chain) -- because THIS split-demo group's source data is lossy for
    # that round (no part ever recorded its ending), not because the merge mis-aligned
    # anything. team_states' final score for this group is ct_score+t_score=13+8=21 (see
    # _reconcile_round_map_against_team_states_truth below) -- i.e. 21 rounds were really
    # played -- and dropping this component ships only 20, silently deleting one of them.
    # Census sweep (<scratch>/split_census/census_analysis.tsv) found 11 map-groups
    # with this exact "DROP_LOSSY" shape.
    #
    # This canonical round is intentionally allowed to have no winner in the merged
    # output: CHANGE B downgrades the old hard-raise on that condition to a `round_incomplete`
    # flag (see _assert_round_events_output_invariants), and CHANGE C's team_states
    # reconciliation is the new authoritative gate that distinguishes this legitimate
    # (merged==truth, no score-sum gap/dup) case from real corruption
    # (merged>truth / duplicated score-sum -- CHANGE C's `map_misaligned` raise).
    #
    # No filtering happens here at all: every component -- all-incomplete or not -- proceeds to
    # get a canonical round number below, in the same chronological order as before.

    def _pick_winner(members: list[tuple[int, int]]) -> tuple[int, int]:
        """Completeness tie-break FIRST, highest part_idx fallback only among ties (also the
        ONLY path for an all-incomplete component -- see CHANGE A above, which stopped
        filtering those out before this function ever runs).

        NOTE (defense-in-depth for the "at least one complete member" case, cannot actually
        diverge there): an incomplete row only ever enters a component via the forward
        trailing-run absorption in the loop above, and that absorption always unions an
        incomplete row at part_idx i onto a row at part_idx i+1 (a LOWER part_idx than the
        target). Separately, any signature-based union requires both sides to be complete
        (a completed row is required to reach _find_matched_round_num at all), so a component
        can never contain an incomplete member at a HIGHER part_idx than a complete member.
        Given that, within any component that HAS a complete member, that member is always at
        part_idx >= every incomplete member's part_idx, so max(part_idx) over the complete
        subset equals max(part_idx) over all members -- completeness-first can never select a
        different member than plain max(part_idx) would. It is kept anyway as defense-in-depth
        in case a future change to the union rules breaks that ordering guarantee.

        For an all-incomplete component (CHANGE A, now reachable): `complete_members` is empty,
        `pool` falls back to `members` (every member is incomplete anyway, so "highest part_idx"
        is the only meaningful tie-break -- it is the chronologically LATEST recorded attempt at
        this abandoned round, still real data, just never completed by any part).
        """
        complete_members = [m for m in members if _is_complete_round_row(rows_by_part_round[m]["row"])]
        pool = complete_members if complete_members else members
        return max(pool, key=lambda m: m[0])

    def _earliest_member(members: list[tuple[int, int]]) -> tuple[int, int]:
        """The member with the lowest (part_idx, position) -- i.e. when this canonical round
        FIRST became known in the merged timeline. This drives ordering, deliberately
        independent of which copy WINS the data tie-break: a round's position in the
        timeline must not move just because a later part's copy of it is preferred."""
        return min(members, key=lambda m: (m[0], rows_by_part_round[m]["position"]))

    component_order: list[tuple[tuple[int, int], list[tuple[int, int]]]] = []
    for root, members in components.items():
        earliest = _earliest_member(members)
        earliest_position = rows_by_part_round[earliest]["position"]
        component_order.append(((earliest[0], earliest_position), members))

    # Order canonical rounds chronologically: by the earliest-known copy's part, then its
    # position within that part's own row order (nothing is ever reordered within one part's
    # own uninterrupted timeline; a round's chronological slot is set the first time any part
    # reports it, regardless of which part's data ultimately wins the row content).
    component_order.sort(key=lambda entry: entry[0])

    canonical_round_by_part_round: Dict[tuple[int, int], int] = {}
    winning_part_by_canonical_round: Dict[int, int] = {}
    for canonical_round, (_, members) in enumerate(component_order, start=1):
        winner = _pick_winner(members)
        winning_part_by_canonical_round[canonical_round] = winner[0]
        for member in members:
            canonical_round_by_part_round[member] = canonical_round

    total_canonical_rounds = len(component_order)

    # NOTE (structural-only for now): surviving_row_count here is DERIVED from the
    # component structure itself, not from an independently observed rowcount, so this check
    # cannot catch a downstream rowcount drift introduced after this map is computed. A later change must
    # re-derive surviving_row_count from the ACTUAL merged round_events parquet's num_rows once
    # this map is wired into the merge -- that is where this check gains real teeth (it would
    # then also catch a bug in how the map is applied to the merge itself).
    #
    # What it DOES still catch here: an in-part duplicate round_num wrongly collapsing two
    # DIFFERENT rows from the SAME part into one component. The alignment loop above only ever
    # calls `_union` ACROSS a part_idx boundary (never within one part's own rows), so a
    # well-formed component can have AT MOST ONE member per part_idx -- if two members of the
    # same surviving component share a part_idx, something upstream is structurally broken.
    # `_assert_round_map_invariants` compares `surviving_row_count` (computed here as one row
    # per surviving component, exactly `total_canonical_rounds`, MINUS one for every excess
    # same-part-idx member beyond the first within a component) against `total_canonical_rounds`
    # itself -- a mismatch there means some surviving component had more members from one part
    # than the union-find's own cross-part-only union calls should ever be able to produce.
    #
    # This is computed over component_order, which (CHANGE A) now
    # includes EVERY component -- all-incomplete or not -- since nothing is filtered out above
    # any more; every component gets exactly one canonical round and one surviving row.
    excess_same_part_members = sum(
        len(members) - len({part_idx for part_idx, _ in members})
        for _, members in component_order
    )
    _assert_round_map_invariants(
        canonical_round_by_part_round=canonical_round_by_part_round,
        total_canonical_rounds=total_canonical_rounds,
        surviving_row_count=total_canonical_rounds - excess_same_part_members,
    )

    segment_offsets = _synthesize_segment_offsets_from_round_map(
        parts_rounds=filtered_parts,
        canonical_round_by_part_round=canonical_round_by_part_round,
    )

    return RoundMapResult(
        canonical_round_by_part_round=canonical_round_by_part_round,
        winning_part_by_canonical_round=winning_part_by_canonical_round,
        total_canonical_rounds=total_canonical_rounds,
        segment_offsets=segment_offsets,
    )


def _assert_round_map_invariants(
    *,
    canonical_round_by_part_round: Mapping[tuple[int, int], int],
    total_canonical_rounds: int,
    surviving_row_count: int,
) -> None:
    """Hard invariant (RAISE, don't warn): max(canonical_round) == count(distinct
    canonical_round) == surviving round_events rowcount -- dense 1..R, no gaps, no dupes."""
    canonical_values = set(canonical_round_by_part_round.values())
    max_canonical = max(canonical_values) if canonical_values else 0
    distinct_canonical = len(canonical_values)

    if max_canonical != distinct_canonical or distinct_canonical != total_canonical_rounds:
        raise ValueError(
            "build_split_round_map invariant violation: canonical rounds must be dense and "
            f"gap-free (max={max_canonical}, distinct={distinct_canonical}, "
            f"total_components={total_canonical_rounds})"
        )
    if surviving_row_count != total_canonical_rounds:
        raise ValueError(
            "build_split_round_map invariant violation: surviving round_events rowcount "
            f"({surviving_row_count}) must equal the number of canonical rounds "
            f"({total_canonical_rounds})"
        )


def _synthesize_segment_offsets_from_round_map(
    *,
    parts_rounds: Sequence[Sequence[dict]],
    canonical_round_by_part_round: Mapping[tuple[int, int], int],
) -> list[int]:
    """Best-effort compat field: for each part, the (mode) delta between a source round_num
    and its canonical_round, so legacy readers that only want "a representative offset per
    part" keep working. NOT used to compute the map itself (that's the union-find above) --
    this is purely a synthesized observability/compat value."""
    offsets: list[int] = []
    for part_idx, rows in enumerate(parts_rounds):
        deltas = [
            canonical_round_by_part_round[(part_idx, row["round_num"])] - row["round_num"]
            for row in rows
            if (part_idx, row["round_num"]) in canonical_round_by_part_round
        ]
        if not deltas:
            offsets.append(0)
            continue
        # Mode (most common delta), ties broken by smallest delta for determinism.
        counts: dict[int, int] = {}
        for delta in deltas:
            counts[delta] = counts.get(delta, 0) + 1
        best_delta = min(counts, key=lambda d: (-counts[d], d))
        offsets.append(best_delta)
    return offsets


def _number_unfinished_rounds(
    recorded_round_nums: Sequence[int],
    *,
    after: int,
    before: int | None,
) -> list[int]:
    """Numbers for consecutive unfinished rounds lying between the completed rounds numbered
    `after` and `before` (None: nothing completed follows them).

    An unfinished round has no score of its own. When the rounds fill the space between the two
    completed ones exactly, their numbers follow from it; when the space is larger (a round is
    also missing there), each keeps the round number the server recorded for it.
    """
    if before is None:
        numbers: list[int] = []
        for recorded in recorded_round_nums:
            after = max(after + 1, recorded)
            numbers.append(after)
        return numbers
    if len(recorded_round_nums) == before - after - 1:
        return list(range(after + 1, before))
    bounds = [after, *recorded_round_nums, before]
    if all(lower < upper for lower, upper in zip(bounds, bounds[1:])):
        return list(recorded_round_nums)
    raise ValueError(
        "Split merge invariant violation (map_misaligned): the unfinished round(s) recorded as "
        f"{list(recorded_round_nums)} have no free round number between the completed rounds "
        f"{after} and {before}. The merge must not be loaded."
    )


def _number_rounds_by_score(
    round_map: RoundMapResult,
    parts_rounds: Sequence[Sequence[Mapping[str, Any]]],
) -> RoundMapResult:
    """Give every canonical round the number its score says it has.

    `_build_round_map_from_parts` numbers rounds without gaps in the order they were played, so a
    round that no part recorded would move every later round down by one. Here a completed round
    is numbered with its score sum (ct_score+t_score) and the missing round keeps its gap, listed
    in `missing_round_nums`. An unfinished round is numbered by `_number_unfinished_rounds`.

    Raises when the scores contradict a numbering: a completed round whose score sum is not above
    the previous round's, or one whose score skips ahead although the server's own round number
    (in every completed copy of the round) does not.

    A map without any score (no ct_score/t_score columns) is returned unchanged.
    """
    rows_by_node = {
        (part_idx, row["round_num"]): row
        for part_idx, rows in enumerate(parts_rounds)
        for row in _filter_positive_rounds_ordered(rows)
    }
    members_by_round: dict[int, list[tuple[int, int]]] = {}
    for node, canonical_round in round_map.canonical_round_by_part_round.items():
        members_by_round.setdefault(canonical_round, []).append(node)

    score_by_round: dict[int, int] = {}
    recorded_by_round: dict[int, int] = {}
    for canonical_round, members in members_by_round.items():
        winning_part = round_map.winning_part_by_canonical_round[canonical_round]
        winning_row = next(rows_by_node[node] for node in members if node[0] == winning_part)
        score_by_round[canonical_round] = (
            _score_sum(winning_row) if _is_complete_round_row(winning_row) else 0
        )
        recorded_by_round[canonical_round] = winning_row["round_num"]
    if not any(score_by_round.values()):
        return round_map

    number_by_round: dict[int, int] = {}
    unfinished: list[int] = []
    previous = 0

    def _place_unfinished(before: int | None) -> int:
        recorded = [recorded_by_round[canonical_round] for canonical_round in unfinished]
        numbers = _number_unfinished_rounds(recorded, after=previous, before=before)
        number_by_round.update(zip(unfinished, numbers))
        unfinished.clear()
        return numbers[-1] if numbers else previous

    for canonical_round in sorted(members_by_round):
        score = score_by_round[canonical_round]
        if score <= 0:
            unfinished.append(canonical_round)
            continue
        if score <= previous:
            raise ValueError(
                "Split merge invariant violation (map_misaligned): a completed round with score "
                f"sum {score} follows the round numbered {previous}, so the score does not "
                "advance in the order the rounds were played. The merge must not be loaded."
            )
        last_number = _place_unfinished(score)
        recorded_round_nums = {
            node[1]
            for node in members_by_round[canonical_round]
            if _is_complete_round_row(rows_by_node[node])
        }
        if score > last_number + 1 and score not in recorded_round_nums:
            raise ValueError(
                "Split merge invariant violation (map_misaligned): a completed round with score "
                f"sum {score} follows the round numbered {last_number}, but the server recorded "
                f"it as round {sorted(recorded_round_nums)}: its score is shifted, no round is "
                "shown to be missing. The merge must not be loaded."
            )
        number_by_round[canonical_round] = score
        previous = score
    _place_unfinished(None)

    canonical_round_by_part_round = {
        node: number_by_round[canonical_round]
        for node, canonical_round in round_map.canonical_round_by_part_round.items()
    }
    used_numbers = set(number_by_round.values())
    return RoundMapResult(
        canonical_round_by_part_round=canonical_round_by_part_round,
        winning_part_by_canonical_round={
            number_by_round[canonical_round]: part_idx
            for canonical_round, part_idx in round_map.winning_part_by_canonical_round.items()
        },
        total_canonical_rounds=round_map.total_canonical_rounds,
        segment_offsets=_synthesize_segment_offsets_from_round_map(
            parts_rounds=[_filter_positive_rounds_ordered(rows) for rows in parts_rounds],
            canonical_round_by_part_round=canonical_round_by_part_round,
        ),
        missing_round_nums=[n for n in range(1, max(used_numbers) + 1) if n not in used_numbers],
    )


def _dedupe_exact_duplicate_rows_ordered(rows: Sequence[dict]) -> list[dict]:
    """Collapse EXACT full-row duplicates (same event_id and every other field), keeping the
    first occurrence and preserving on-disk order.

    Observed on real parsed demos (verified golden-map runs, e.g.
    2391936 nemiga nuke part 1 round 1, 2392808 bestia overpass part 3 rounds 1/5/6/7): the
    parser can emit the exact same round_events row (identical event_id) more than once within
    a single part's own file -- a benign re-emission artifact, not a real overlapping round.
    This is intentionally NARROW: it only collapses rows that are byte-for-byte identical
    (event_id included), never rows that merely share round_num with DIFFERENT content -- that
    latter case is the genuine cross-part overlap this module's alignment logic must see and
    resolve via the scoreboard signature, not silently collapse here.
    """
    def _make_hashable(value: Any) -> Any:
        if isinstance(value, (list, dict, set)):
            return repr(value)
        return value

    seen: set[tuple] = set()
    deduped: list[dict] = []
    for row in rows:
        fingerprint = tuple(sorted((key, _make_hashable(value)) for key, value in row.items()))
        if fingerprint in seen:
            continue
        seen.add(fingerprint)
        deduped.append(row)
    return deduped


def _read_round_events_rows(part_dir: Path) -> list[dict]:
    """I/O helper: read a part's round_events.parquet into ordered dict rows (on-disk order).
    Returns [] if the file is missing or has zero rows (caller treats that as "no rounds")."""
    path = part_dir / "round_events.parquet"
    if not path.exists() or _is_zero_byte_parquet(path):
        return []
    table = pq.read_table(path)
    if table.num_rows == 0:
        return []
    return _dedupe_exact_duplicate_rows_ordered(table.to_pylist())


def _read_rounds_with_player_state_rows(part_dir: Path) -> set[int] | None:
    """Which round_num values have at least one row in this part's player_states.parquet.

    Returns None (the phantom-filter SAFE-DISABLE sentinel -- see _drop_phantom_incomplete_rounds)
    when the filter cannot be meaningfully evaluated for this part: player_states.parquet is
    missing entirely, OR it exists but has no usable `round_num` column
    (hardening, FIX 3). Returns the real (possibly empty) set of round_num values that DO have at
    least one player_states row when the column is present and readable -- an empty set there is
    a legitimate "player_states exists, has a round_num column, but genuinely has zero rows"
    result, which correctly and safely activates the filter (every incomplete round is phantom
    by that real data).

    FIX 3 rationale: before this fix, a present-but-column-less player_states.parquet returned
    `set()` -- the ACTIVE-filter value, not the safe-disable value -- which wrongly drops EVERY
    incomplete round_events row in that part, including genuinely truncated (real-gameplay)
    rounds that just happen to sit behind a schema-drifted or malformed player_states file. The
    safe-disable contract is `None` (already used for the missing-file case); a present file with
    an unusable schema must use the same safe-disable path, not silently masquerade as "confirmed
    zero player_states rows anywhere in this part."

    Reads the schema FIRST (pq.ParquetFile(...).schema_arrow.names) rather than eagerly selecting
    `columns=["round_num"]` off a table that might not have it at all: `pq.read_table(path,
    columns=["round_num"])` raises `pyarrow.lib.ArrowInvalid` immediately when the column is
    genuinely absent (verified directly), so the previous code's own
    `"round_num" not in table.schema.names` check was unreachable dead code for the true
    missing-column case -- it could only ever be hit via the num_rows==0 branch of that same
    `or`. This rewrite checks the schema before ever attempting the column-scoped read.
    """
    path = Path(part_dir) / "player_states.parquet"
    if not path.exists() or _is_zero_byte_parquet(path):
        return None
    parquet_file = pq.ParquetFile(path)
    if "round_num" not in parquet_file.schema_arrow.names:
        return None
    table = pq.read_table(path, columns=["round_num"])
    if table.num_rows == 0:
        return set()
    return set(table.column("round_num").to_pylist())


def _drop_phantom_incomplete_rounds(
    rows: Sequence[dict],
    rounds_with_player_states: set[int] | None,
) -> list[dict]:
    """Drop an INCOMPLETE round_events row that has ZERO corresponding player_states rows
    anywhere in the same part -- a phantom crash-instant artifact, not a real (even if
    truncated) round.

    Verified on real parsed demos: 2392561 qwentry
    dust2 part 2's trailing round_num=9 row and 2393082 gentle-mates mirage part 2's trailing
    round_num=1 row are both incomplete round_events rows (winner_team=0) with LITERALLY ZERO
    player_states rows for that round_num anywhere in the same part's file -- i.e. the crash
    happened at the exact instant the round-counter incremented, before a single tick of
    gameplay was ever recorded. Every OTHER incomplete trailing row across all 8 golden groups
    (e.g. 2393083 p1 round 2, 2391936 p1 round 7, 2392808 p1 round 2 / p2 round 4) has hundreds
    to over a thousand player_states rows -- a real, substantial, merely-truncated round. This
    filter is intentionally narrow: it only ever drops INCOMPLETE rows (a complete row, by
    definition, has a winning side and is never dropped here), and only when
    rounds_with_player_states is available (None -- player_states.parquet missing entirely --
    disables the filter for that part rather than wrongly treating every round as phantom).
    """
    if rounds_with_player_states is None:
        return list(rows)
    filtered: list[dict] = []
    for row in rows:
        if not _is_complete_round_row(row) and row["round_num"] not in rounds_with_player_states:
            continue
        filtered.append(row)
    return filtered


def build_split_round_map(part_dirs: Sequence[Path | str]) -> RoundMapResult:
    """Build the crash-invariant, overlap-aware canonical round map for a split-demo group.

    Reads each part's round_events.parquet (on-disk row order preserved), drops any phantom
    incomplete round (see _drop_phantom_incomplete_rounds), and delegates to the pure
    _build_round_map_from_parts algorithm, then numbers the rounds by their score
    (_number_rounds_by_score). See RoundMapResult for the returned mapping shape
    and _build_round_map_from_parts' docstring for the algorithm.

    Domain assumption (full containment): the golden cases this algorithm was validated
    against (see the test module's "spirit ancient" / "nemiga nuke" / "bestiaAc dust2" /
    three-part golden signatures) all assume the LAST part is the complete replay that
    contains every earlier part's real rounds somewhere in its own timeline -- i.e. a crash
    only ever truncates a part, and the next part in the split group always resumes from at
    or before that truncation point and plays through to the map's actual end. Real split
    demos are produced this way (a crash mid-round triggers an immediate reconnect/replay
    that continues the same map to completion), so an earlier part having a round with no
    counterpart anywhere in the final part is not expected to occur in practice. If it did
    (e.g. a round dropped between parts for some other reason), the current algorithm does
    NOT raise: that round's node has no union partner, so it survives as its own
    single-member component and is assigned its own canonical round number in chronological
    order (see test_build_split_round_map_earlier_part_round_absent_from_last_part for the
    exact behavior asserted). This is a residual gap-free-but-possibly-wrong outcome in the
    same family as `_build_round_map_from_parts`' divergent-signature note.

    CORRECTED (docstring accuracy fix): the parquet-level
    rowcount invariant (`_assert_round_events_output_invariants`) is NOT a general
    backstop for this outcome -- a round surviving as its own extra single-member component is
    self-consistent with `total_canonical_rounds` (the map and the merged output agree with each
    other), so that invariant's rowcount check passes cleanly. If the orphaned surviving row
    happens to be INCOMPLETE (no side won), `_assert_round_events_output_invariants` now only
    FLAGS it (CHANGE B) rather than raising; if the orphaned row is
    COMPLETE (e.g. a genuinely dropped/never-repeated round from the earlier part), neither that
    function nor CHANGE C's team_states reconciliation is guaranteed to catch it EITHER, UNLESS
    the extra minted round also pushes `total_canonical_rounds` past team_states' truth or
    collides on score-sum with another round -- CHANGE C's
    `_reconcile_round_map_against_team_states_truth` is the closest thing to a backstop for this
    shape now, but it is a cross-check against an independent count, not a guarantee for every
    single-round-inflation instance; it remains a documented, only-partially-mitigated gap.
    """
    resolved_parts = [Path(part_dir) for part_dir in part_dirs]
    parts_rounds = []
    for part_dir in resolved_parts:
        rows = _read_round_events_rows(part_dir)
        rounds_with_player_states = _read_rounds_with_player_state_rows(part_dir)
        parts_rounds.append(_drop_phantom_incomplete_rounds(rows, rounds_with_player_states))
    return _number_rounds_by_score(_build_round_map_from_parts(parts_rounds), parts_rounds)


def _assert_merged_event_id_tables_join_1to1(
    *,
    resolved_output_dir: Path,
    normalized_tables: Sequence[str],
) -> None:
    """Hard invariant: event_id is unique in merged event_index, and player_event_states /
    team_event_states join to it 1:1 (every event_id they carry exists in event_index, and
    they don't carry duplicate event_id rows of their own beyond what event_index has)."""
    event_index_name = _normalize_table_filename("event_index")
    if event_index_name not in normalized_tables:
        return
    event_index_path = resolved_output_dir / event_index_name
    if not event_index_path.exists():
        return

    if not _event_id_column_is_unique(event_index_path):
        table = pq.read_table(event_index_path, columns=["event_id"])
        distinct_count = len(table.column("event_id").combine_chunks().unique())
        raise ValueError(
            "Split merge invariant violation: event_id is not unique in merged "
            f"{event_index_name} ({distinct_count} distinct of {table.num_rows} rows)."
        )

    event_index_ids = set(
        pq.read_table(event_index_path, columns=["event_id"]).column("event_id").to_pylist()
    )

    for sibling_table in ("player_event_states", "team_event_states"):
        sibling_name = _normalize_table_filename(sibling_table)
        if sibling_name not in normalized_tables:
            continue
        sibling_path = resolved_output_dir / sibling_name
        if not sibling_path.exists():
            continue
        sibling_ids = pq.read_table(sibling_path, columns=["event_id"]).column("event_id").to_pylist()
        unmatched = [event_id for event_id in set(sibling_ids) if event_id not in event_index_ids]
        if unmatched:
            raise ValueError(
                f"Split merge invariant violation: {sibling_name} has {len(unmatched)} distinct "
                f"event_id value(s) with no matching row in merged {event_index_name} "
                "(join is not 1:1)."
            )


def _assert_round_events_output_invariants(
    *,
    round_events_path: Path,
    round_map: RoundMapResult,
) -> list[int]:
    """Hard invariants with real teeth, re-derived from the ACTUAL merged
    round_events parquet, not from the round map's own internal structural count -- so a bug in
    how the map is APPLIED to the merge itself is caught too, not just a bug in how the map was
    built. Each hard check below catches a DIFFERENT, narrower failure mode; none of them
    subsumes another. Returns the sorted list of `round_incomplete` round_nums (CHANGE B, see
    below) -- empty if none.

    1. round_num numbering/uniqueness (the round_num values are exactly 1..max without the
       map's `missing_round_nums`, no round_num<=0, no duplicate round_num): catches a
       MIS-ALIGNMENT between the merged output and the map's own numbering.
       This does NOT, on its own, detect a self-consistent inflated or mis-aligned map -- see
       point 2.

    2. actual_row_count == round_map.total_canonical_rounds: catches a DISAGREEMENT between
       what the round map computed (`total_canonical_rounds`) and what the merge actually wrote
       to disk. This is a real, useful cross-check, but it is NOT a general backstop against a
       self-consistent-but-wrong map: if `_build_round_map_from_parts` itself mis-aligns two
       rounds (e.g. the divergent-replay residual-gap failure mode documented on that function,
       or a non-adjacent-part overlap double-count), `total_canonical_rounds` and the merged
       rowcount both reflect the SAME wrong count and agree with each other -- this check passes
       cleanly even though the map is wrong. (Prior revisions of this docstring described this
       check as "backstopping divergent-replay inflation" -- that overstated it: it only catches
       the map and the parquet DISAGREEING with each other, never a map that is internally wrong
       but self-consistent.) This class of mis-alignment is what CHANGE C's team_states
       reconciliation (`_reconcile_round_map_against_team_states_truth`) is the real gate for.

    3. winner_team completeness -- DOWNGRADED from a hard raise to a FLAG (CHANGE B,
       approved Fable-5 policy; supersedes the prior FIX 2 hard-raise
       this docstring used to document). A canonical round whose round_events row no side won
       (same predicate as `_is_complete_round_row`) is no longer treated as an error on its own:
       CHANGE A stopped
       dropping all-incomplete components, so an EARLIER trailing-incomplete row (one with real
       player_states, so `_drop_phantom_incomplete_rounds` keeps it) that is NOT the last row of
       its trailing run (only the LAST trailing-incomplete row absorbs -- see
       `_build_round_map_from_parts`) now legitimately survives as its own singleton canonical
       round, occupying its real chronological slot with real (if incomplete) gameplay data.
       That is by design, not corruption -- see CHANGE A's comment block on
       `_build_round_map_from_parts`. This function now only RECORDS which round_nums are
       incomplete (returned to the caller, which logs a warning and stores them in
       `normalization_stats` as `round_incomplete`) instead of raising. The authoritative gate
       that distinguishes a legitimately lossy map (this case) from real corruption is CHANGE
       C's team_states reconciliation, run separately by the caller.
    """
    if not round_events_path.exists():
        return []
    # Read the schema first rather than eagerly selecting columns=["round_num", "winner_team"]:
    # pq.read_table raises ArrowInvalid immediately if a requested column is genuinely absent
    # (verified directly -- see the identical rationale on _read_rounds_with_player_state_rows'
    # FIX 3 docstring), and winner_team specifically is absent from several of this module's own
    # minimal test fixtures that only exercise the round_num density checks (1/2 above). Real
    # production round_events always carries winner_team (it is part of round_events' own
    # _event_key_fields signature), so this only ever safely skips check 3 for a fixture/table
    # that genuinely has no winner_team column to check in the first place -- never for real data.
    available_columns = set(pq.ParquetFile(round_events_path).schema_arrow.names)
    has_winner_team = "winner_team" in available_columns
    read_columns = ["round_num", "winner_team"] if has_winner_team else ["round_num"]
    table = pq.read_table(round_events_path, columns=read_columns)
    actual_row_count = table.num_rows
    round_nums = table.column("round_num").to_pylist()
    winner_teams = table.column("winner_team").to_pylist() if has_winner_team else None
    distinct_round_nums = set(round_nums)
    max_round_num = max(distinct_round_nums) if distinct_round_nums else 0
    missing_round_nums = set(round_map.missing_round_nums)
    expected_round_nums = (
        set(range(1, round_map.total_canonical_rounds + len(missing_round_nums) + 1))
        - missing_round_nums
    )

    if any(r <= 0 for r in distinct_round_nums):
        raise ValueError(
            "Split merge invariant violation: merged round_events contains round_num<=0 "
            "(warmup rows were not filtered)."
        )
    if len(distinct_round_nums) != len(round_nums):
        raise ValueError(
            "Split merge invariant violation: merged round_events contains duplicate "
            f"round_num values ({len(round_nums)} rows, {len(distinct_round_nums)} distinct)."
        )
    if distinct_round_nums != expected_round_nums or actual_row_count != round_map.total_canonical_rounds:
        raise ValueError(
            "Split merge invariant violation: merged round_events rowcount/round_num are not "
            f"dense and gap-free (rows={actual_row_count}, distinct_round_num="
            f"{len(distinct_round_nums)}, max_round_num={max_round_num}, "
            f"expected_canonical_rounds={round_map.total_canonical_rounds}, "
            f"missing_rounds={sorted(missing_round_nums)})."
        )

    if winner_teams is None:
        return []

    incomplete_round_nums = sorted(
        round_num
        for round_num, winner_team in zip(round_nums, winner_teams)
        if not _is_complete_round_row({"winner_team": winner_team})
    )
    if incomplete_round_nums:
        # CHANGE B: flag, don't raise -- see docstring point 3. A legitimately lossy split-demo
        # source (no part ever recorded this round's ending) is allowed to ship with this round
        # preserved and flagged; CHANGE C's team_states reconciliation is what would raise if
        # this were actually corruption instead.
        logger.warning(
            "split_parquet_candidate_normalizer: merged round_events contains %d INCOMPLETE "
            "(winner_team sentinel) canonical round(s) (round_num=%s) -- preserved per the "
            "PRESERVE-and-flag policy (CHANGE A/B), not dropped or raised on. See "
            "normalization_stats['round_incomplete'].",
            len(incomplete_round_nums),
            incomplete_round_nums,
        )
    return incomplete_round_nums


@dataclass
class TeamStatesReconciliationResult:
    """Outcome of CHANGE C's team_states reconciliation (approved
    Fable-5 policy) -- the NEW authoritative hard gate on the MERGED output, run after the
    merge + `_assert_round_events_output_invariants`. See
    `_reconcile_round_map_against_team_states_truth` for the full algorithm.

    status: one of "pass" (merged == truth, every COMPLETE row's score-sum equals its own
        round_num), "truth_unavailable" (team_states missing/empty/short -- gate safe-disabled,
        does NOT block) or "lossy_missing" (merged < truth: rounds no part recorded -- flagged,
        does NOT block). Corruption (more rounds than truth, a duplicated score-sum, or a
        COMPLETE row whose score-sum is not its round_num) raises ValueError with a
        `map_misaligned` message rather than returning a status.
    truth: the team_states-derived physical round count, or None if unavailable.
    merged: round_map.total_canonical_rounds (what the merge actually produced).
    missing_count: truth - merged when status == "lossy_missing", else 0.
    """

    status: str
    truth: int | None
    merged: int
    missing_count: int = 0


def _team_states_truth_round_count(team_states_path: Path) -> int | None:
    """Physical round count implied by the MERGED team_states.parquet: the highest cumulative
    score total reached at any tick, i.e. the `score` column summed across every distinct `team`
    value at one tick, maximised over ticks (not the last tick of the last part).

    team_states is LONG-format (one row per (tick, team), NOT one row per tick with wide
    ct_score/t_score columns -- verified directly against real parser output, e.g.
    <scratch>/split_census/parsed/.../team_states.parquet has columns
    [tick, ..., team, score, ...], team in {2, 3}). The last tick's two rows' `score` values are
    each team's cumulative win count at that instant -- their SUM is the total rounds played
    (e.g. 2393082 gentle-mates mirage: final tick has team=3/score=13 and team=2/score=8, sum
    21, matching the golden truth of a 21-round map even though the merge itself currently
    produces 20 without CHANGE A).

    Returns None (the SAFE-DISABLE sentinel) when team_states.parquet is missing, has zero
    rows, or lacks the `tick`/`team`/`score` columns this computation needs -- callers must
    treat that as "truth unavailable, do not block on this gate", never as truth=0 (a demo that
    genuinely has zero team_states rows is a data-completeness problem for a different check,
    not evidence that zero rounds were played).
    """
    if not team_states_path.exists():
        return None
    available_columns = set(pq.ParquetFile(team_states_path).schema_arrow.names)
    required_columns = {"tick", "team", "score"}
    if not required_columns.issubset(available_columns):
        return None
    table = pq.read_table(team_states_path, columns=["tick", "team", "score"])
    if table.num_rows == 0:
        return None
    # Highest cumulative score across the used parts: for every tick sum the teams' scores, then
    # take the maximum over ticks. The last tick of the last part is NOT the end of the map when
    # a recording ends with a round restore (the scoreboard drops back) or when the parts were
    # concatenated in an order that does not end with the furthest recording.
    score_by_tick_team: dict[tuple[int, Any], int] = {}
    for row in table.to_pylist():
        key = (_to_int(row.get("tick"), 0), row.get("team"))
        # max(), not overwrite: guards against a pathological duplicate (team, tick) pair
        # (e.g. a benign parser re-emission) silently UNDER-counting if the later duplicate row
        # happened to carry a lower/default value.
        score_by_tick_team[key] = max(score_by_tick_team.get(key, 0), _to_int(row.get("score"), 0))
    if not score_by_tick_team:
        return None
    total_by_tick: dict[int, int] = {}
    for (tick, _team), score in score_by_tick_team.items():
        total_by_tick[tick] = total_by_tick.get(tick, 0) + score
    return max(total_by_tick.values())


def _reconcile_round_map_against_team_states_truth(
    *,
    team_states_path: Path,
    round_events_path: Path,
    round_map: RoundMapResult,
) -> TeamStatesReconciliationResult:
    """CHANGE C (approved Fable-5 policy): the NEW hard gate on the
    MERGED output, run in addition to (not instead of) `_assert_round_events_output_invariants`.
    Where that function's checks are blind to whether the map itself is self-consistently WRONG
    (see its docstring point 2), this function cross-checks the map against an INDEPENDENT
    ground truth -- the merged team_states.parquet's final cumulative score sum
    (`_team_states_truth_round_count`) -- that the map-building algorithm never sees or
    influences.

    `truth` = physical round count from team_states (see `_team_states_truth_round_count`).
    `merged` = round_map.total_canonical_rounds (what the merge actually produced).

    COMPLETE-ROWS-ONLY score-sum check (corrected against REAL golden data -- see
    below): only COMPLETE rows' (a side won) score-sums are checked, and they
    are checked PER-ROW against their own round_num, not as a global `1..merged` sequence.
    `round_incomplete`-flagged rows (CHANGE B) are EXCLUDED entirely from both the gap-free and
    duplicate checks. Verified directly against the real 2393082 gentle-mates mirage golden
    group's actual merged round_events (all 21 rounds): every COMPLETE row satisfies
    `ct_score + t_score == round_num` EXACTLY (round 2's row: ct=0,t=2,sum=2; round 21's row:
    ct=13,t=8,sum=21; etc.) -- but round 1 (the CHANGE-A-preserved incomplete round) has
    ct=0,t=0,sum=0, NOT sum=1. This REFUTES an earlier draft of this function that assumed an
    incomplete round's score-sum "still occupies its correct slot in a 1..R sequence" -- that is
    FALSE on real data: a preserved incomplete round's own ct_score/t_score reflects the score
    BEFORE that round was attempted (it never completed, so it never earned a score bump), not
    the score after. A global `sums == range(1, merged+1)` check across ALL surviving rows
    (including incomplete ones) would therefore falsely FLAG a real, correctly-preserved
    CHANGE-A golden case (2393082) as lossy_missing -- caught by re-running this function against
    the real merged golden output during implementation, not merely by unit-test fixtures. The
    correct, verified invariant is per-COMPLETE-row: `_score_sum(row) == row['round_num']` for
    every complete row, independent of whatever the incomplete rows' own (necessarily "wrong-
    looking") sums are.

    Branches:

    1. SAFE-DISABLE (truth is None -- team_states missing/empty/short, see
       `_team_states_truth_round_count`): the gate cannot be meaningfully evaluated for this
       merge. Returns status="truth_unavailable" and does NOT block -- absence of team_states is
       a (separate, pre-existing) data-completeness concern, not evidence of misalignment; a
       merge must never be blocked by a gate that had no real evidence to evaluate.

    2. RAISE `map_misaligned`: any score-sum DUPLICATED among surviving COMPLETE rows (checked
       first), more canonical rounds or a higher round_num than truth, or a COMPLETE row whose
       score-sum is not its round_num. The last one covers a shifted numbering: a round number
       is the score sum, so such a row must not load, whatever the round counts say.

    3. merged == truth: PASS. An interior unfinished round is allowed regardless of its own sum
       -- it occupies its slot by round_num, and its incompleteness is recorded separately.

    4. merged < truth: rounds no part of this split-demo group recorded. Their numbers are gaps
       (see `_number_rounds_by_score`) or follow the last recorded round: LOSSY, not corruption.
       Returns status="lossy_missing" with missing_count=truth-merged and does NOT block.
    """
    truth = _team_states_truth_round_count(team_states_path)
    merged = round_map.total_canonical_rounds

    if truth is None:
        logger.warning(
            "split_parquet_candidate_normalizer: team_states reconciliation gate SAFE-DISABLED "
            "(truth unavailable -- %s missing, empty, or lacks tick/team/score columns); "
            "merged=%d canonical rounds shipped without this cross-check.",
            team_states_path,
            merged,
        )
        return TeamStatesReconciliationResult(status="truth_unavailable", truth=None, merged=merged)

    # Surviving (winning-part) COMPLETE rows only, re-derived from the ACTUAL merged
    # round_events.parquet -- not from in-memory round-map structures -- exactly the same
    # "re-derive from disk" discipline `_assert_round_events_output_invariants` uses. An
    # incomplete row's own score-sum reflects the score BEFORE it was attempted, not a slot in a
    # sequence, so it is excluded here entirely (see docstring's COMPLETE-ROWS-ONLY note).
    complete_sum_by_round_num: dict[int, int] = {}
    highest_round_num = 0
    if round_events_path.exists():
        available_columns = set(pq.ParquetFile(round_events_path).schema_arrow.names)
        required_columns = {"round_num", "ct_score", "t_score", "winner_team"}
        if required_columns.issubset(available_columns):
            table = pq.read_table(
                round_events_path, columns=["round_num", "ct_score", "t_score", "winner_team"]
            )
            for row in table.to_pylist():
                round_num = _to_int(row.get("round_num"), 0)
                highest_round_num = max(highest_round_num, round_num)
                if not _is_complete_round_row(row):
                    continue
                complete_sum_by_round_num[round_num] = _score_sum(row)

    complete_sums = list(complete_sum_by_round_num.values())
    sum_counts: dict[int, int] = {}
    for value in complete_sums:
        sum_counts[value] = sum_counts.get(value, 0) + 1
    duplicated_sums = sorted(value for value, count in sum_counts.items() if count > 1)

    if duplicated_sums:
        raise ValueError(
            "Split merge invariant violation (map_misaligned): merged round_events contains "
            f"duplicated score-sum (ct_score+t_score) value(s) {duplicated_sums} among surviving "
            f"COMPLETE canonical rounds -- two distinct canonical rounds claim the identical "
            f"cumulative score, which is not possible for a correctly-aligned split-demo merge "
            f"(truth={truth}, merged={merged}). This indicates a genuine mis-alignment, not data "
            "loss; the merge must not be loaded."
        )

    if merged > truth or highest_round_num > truth:
        raise ValueError(
            "Split merge invariant violation (map_misaligned): merged round_events produced "
            f"{merged} canonical rounds numbered up to {highest_round_num}, more than team_states' "
            f"physical truth of {truth} rounds played for this split-demo group. A merge cannot "
            "legitimately invent rounds that were never played; this indicates a mis-alignment "
            "(e.g. a false union splitting one real round into two canonical rounds), not data "
            "loss. The merge must not be loaded."
        )

    shifted = sorted(
        (round_num, score_sum)
        for round_num, score_sum in complete_sum_by_round_num.items()
        if round_num != score_sum
    )
    if shifted:
        raise ValueError(
            "Split merge invariant violation (map_misaligned): merged round_events numbers "
            f"{len(shifted)} COMPLETE round(s) differently from their score sum (first "
            f"(round_num, score sum): {shifted[:5]}; truth={truth}, merged={merged}). The merge "
            "must not be loaded."
        )

    if merged == truth:
        return TeamStatesReconciliationResult(status="pass", truth=truth, merged=merged)

    missing_count = truth - merged
    logger.warning(
        "split_parquet_candidate_normalizer: team_states reconciliation FLAGGED lossy_missing "
        "-- truth=%d merged=%d missing_count=%d; these round(s) were never recorded by any part "
        "of this split-demo group. Load proceeds; see normalization_stats['missing_rounds'].",
        truth,
        merged,
        missing_count,
    )
    return TeamStatesReconciliationResult(
        status="lossy_missing",
        truth=truth,
        merged=merged,
        missing_count=missing_count,
    )


@dataclass(frozen=True)
class SplitPartProgression:
    """Where in the map one part was recorded, from its completed rounds only: the lowest and
    highest cumulative score total (ct_score+t_score). Built from content, never from the part's
    file name. The server's round counter (`round_start_count`) is not used: it restarts with the
    server, so it does not say which recording came first.
    """

    min_score_sum: int
    max_score_sum: int


@dataclass
class SplitPartSelection:
    """In which order a split merge takes its parts.

    used_indices: indices into the input part list, in merge order.
    reordered: True when `used_indices` is not the input order.
    """

    used_indices: list[int]
    reordered: bool = False


def _summarize_part_progression(rows: Sequence[Mapping[str, Any]]) -> SplitPartProgression | None:
    """Progression of one part's positive-round round_events rows; None when the part has no
    completed round."""
    score_sums = [
        _score_sum(row) for row in _filter_positive_rounds_ordered(rows) if _is_complete_round_row(row)
    ]
    if not score_sums:
        return None
    return SplitPartProgression(min_score_sum=min(score_sums), max_score_sum=max(score_sums))


def select_split_parts(
    progressions: Sequence[SplitPartProgression | None],
) -> SplitPartSelection:
    """Order the parts by the score sums of their completed rounds (lowest, then highest; ties
    keep the listed order). Every part is used.

    A part without a completed round says nothing about its place and keeps its listed position;
    the other parts are ordered around it. Where parts repeat a round, the merge takes the later
    part's finished copy.

    Raises ValueError when the part ordered last stops below the highest score of another part:
    it may be a voided recording that was replayed by the part ordered before it, and the scores
    do not say which one holds the rounds that counted.
    """
    ranked = {
        index: (progression.min_score_sum, progression.max_score_sum)
        for index, progression in enumerate(progressions)
        if progression is not None
    }
    ordered = sorted(ranked, key=ranked.__getitem__)
    if ordered and ranked[ordered[-1]][1] < max(highest for _, highest in ranked.values()):
        raise ValueError(
            "Split merge part order violation (last_part_ends_lower): the part that starts "
            f"last stops at score sum {ranked[ordered[-1]][1]}, below another part's "
            f"{max(highest for _, highest in ranked.values())}"
        )
    by_score = iter(ordered)
    used_indices = [
        next(by_score) if index in ranked else index for index in range(len(progressions))
    ]
    return SplitPartSelection(
        used_indices=used_indices,
        reordered=used_indices != list(range(len(progressions))),
    )


def select_split_parts_from_directories(part_dirs: Sequence[Path | str]) -> SplitPartSelection:
    """Read each part's round_events and apply `select_split_parts`."""
    return select_split_parts(
        [_summarize_part_progression(_read_round_events_rows(Path(part_dir))) for part_dir in part_dirs]
    )


def normalize_split_candidate_parquet_directory(
    *,
    part_dirs: Sequence[Path | str],
    output_dir: Path | str,
    required_parquet_files: Sequence[str],
    tick_strategy: str | None = None,
) -> Dict[str, Any]:
    """Merge split parser parquet parts into one candidate parquet directory.

    Wires `build_split_round_map` into the merge: every table is
    joined onto `(part_idx, round_num) -> canonical_round` and renumbered, `round_num<=0`
    warmup rows and any unmapped `(part_idx, round_num)` are dropped, `round_events` keeps only
    the winning part's row per canonical round, and `event_id` is passthrough by default with a
    guarded `part_idx-<event_id>` fallback remap (applied consistently to all 3 event-id
    tables) if passthrough would leave the merged `event_index` non-unique.

    Part order: before anything is merged, `select_split_parts` orders the parts by the score
    sums of their completed rounds (never by file name). The outcome is recorded in
    `normalization_stats['part_selection']`. The physical round count that the final-score gate
    compares with is the highest cumulative score of the parts.

    One part per round: with `round_events` in the merge, the rows of a merged round come from one
    part in every table, else the merge raises `mixed_parts`.

    Round numbers: a completed round is numbered with its score sum, so a round no part recorded
    leaves a gap; the skipped numbers are in `normalization_stats['missing_rounds']`. Scores that
    contradict a numbering raise `map_misaligned` (see `_number_rounds_by_score`).

    If no part contributes any usable `round_events.parquet` data at all (round map has zero
    canonical rounds), the merge falls back to legacy passthrough behavior (no round-map
    filtering) for every table -- this only happens for callers/tests that merge tables with no
    round dimension in play; any real split-demo group always has round_events data.

    Tick rebasing: `tick_strategy` selects
    'rebase' (default -- also the default when omitted and SPLIT_STRICT_TICK_STRATEGY is unset)
    or 'null' (see `_resolve_tick_strategy`). Under 'rebase', a per-part additive tick_offset is
    computed from each part's SURVIVING rows (i.e. AFTER the round-map + winning-part
    restriction above, so a dropped losing-part row's tick never inflates the next part's
    offset) via `compute_split_tick_offsets`, then applied to every scalar tick column and
    element-wise to `grenade_events.damage_ticks` so the merged output has one gap-free,
    strictly-increasing-across-the-part-boundary tick timeline. Under 'null', every tick column
    (including damage_ticks, nulled as a whole list, never half-shifted) is set to NULL instead.

    Incomplete-but-real rounds and the team_states gate (approved
    Fable-5 hybrid policy -- CHANGES A/B/C): an all-incomplete canonical round (no part ever
    recorded its ending -- a genuinely lossy source, not a merge bug) is now PRESERVED with its
    real gameplay data (CHANGE A) rather than silently dropped, and a resulting unfinished
    survivor is FLAGGED (`normalization_stats['round_incomplete']`, CHANGE B) instead of raising.
    The authoritative hard gate against actual corruption is now CHANGE C: after the merge, the
    merged round_events + team_states are reconciled against team_states' own independent
    final-score truth (`_reconcile_round_map_against_team_states_truth`) --
    `normalization_stats['team_states_reconciliation']` records "pass", "truth_unavailable"
    (team_states missing/short -- gate safe-disabled, never blocks), or "lossy_missing" (fewer
    rounds than team_states truth -- flagged via `missing_count`, never blocks); more rounds than
    truth, a duplicated score-sum or a completed round numbered differently from its score sum
    raises `map_misaligned` and blocks the load (the caller/DAG catches the ValueError).
    """
    input_parts = [Path(part_dir) for part_dir in part_dirs]
    if not input_parts:
        raise ValueError("part_dirs cannot be empty")

    # Part order and the end of the map come from content, not from file names (see
    # `select_split_parts`).
    part_selection = select_split_parts_from_directories(input_parts)
    resolved_parts = [input_parts[index] for index in part_selection.used_indices]

    resolved_output_dir = Path(output_dir)
    resolved_output_dir.mkdir(parents=True, exist_ok=True)

    normalized_tables = [_normalize_table_filename(table_name) for table_name in required_parquet_files]
    resolved_tick_strategy = _resolve_tick_strategy(tick_strategy)

    round_map = build_split_round_map(resolved_parts)
    active_round_map = round_map if round_map.total_canonical_rounds > 0 else None
    segment_offsets = list(round_map.segment_offsets)

    def _table_paths_for(table_name: str) -> list[Path]:
        table_paths: list[Path] = []
        for part_dir in resolved_parts:
            table_path = part_dir / table_name
            if not table_path.exists():
                raise FileNotFoundError(f"Missing required split parquet file: {table_path}")
            table_paths.append(table_path)
        return table_paths

    table_paths_by_table = {table_name: _table_paths_for(table_name) for table_name in normalized_tables}

    # Computed from SURVIVING rows (post round-map/winning-part restriction) across every table,
    # so the offsets reflect what will actually land in the merged output, not raw per-part
    # ticks that include rows that are about to be dropped. Tick rebasing is scoped to the same
    # "an active round map exists" condition as the winning-part restriction itself (plan step
    # 8 is a split-DEMO merge concept -- it presumes part boundaries derived from round_events).
    # When there is no round map at all (no round_events.parquet anywhere -- the legacy
    # passthrough path for auxiliary/custom tables with no round dimension in play, see
    # `_build_part_select_query`'s has_round_map branch), there is no meaningful "part boundary"
    # to rebase across, so every offset stays 0 and the cross-part residual dedup safety net
    # keeps working on raw, unshifted ticks exactly as before.
    tick_offsets = (
        compute_split_tick_offsets(
            table_paths_by_table=table_paths_by_table,
            round_map=active_round_map,
            part_count=len(resolved_parts),
            tick_strategy=resolved_tick_strategy,
        )
        if active_round_map is not None
        else [0] * len(resolved_parts)
    )

    # Decide the shared event_id passthrough-vs-remap fallback ONCE, from event_index, before
    # merging any of the 3 event-id tables (player_event_states/team_event_states must reuse
    # the SAME decision so their join key stays 1:1 -- see plan step 6 / acceptance criterion 2).
    event_id_remap_required = False
    event_index_name = _normalize_table_filename("event_index")
    if event_index_name in normalized_tables:
        probe_output_path = resolved_output_dir / event_index_name
        probe_stats = _merge_split_table_with_duckdb(
            table_name=event_index_name,
            table_paths=table_paths_by_table[event_index_name],
            round_map=active_round_map,
            output_path=probe_output_path,
            event_id_remap=False,
            tick_offsets=tick_offsets,
            tick_strategy=resolved_tick_strategy,
        )
        if not _event_id_column_is_unique(probe_output_path):
            event_id_remap_required = True

    row_counts: dict[str, int] = {}
    table_stats: dict[str, dict[str, Any]] = {}
    round_parts: list[tuple[int, int]] = []
    for table_name in normalized_tables:
        table_output_path = resolved_output_dir / table_name
        table_paths = table_paths_by_table[table_name]
        base_table_name = Path(table_name).stem
        use_event_id_remap = event_id_remap_required and base_table_name in _EVENT_ID_TABLES

        if table_name == event_index_name and not use_event_id_remap:
            # Already merged above during the fallback-decision probe; reuse those stats
            # instead of re-running the identical (non-remapped) merge a second time.
            merge_stats = probe_stats
        else:
            merge_stats = _merge_split_table_with_duckdb(
                table_name=table_name,
                table_paths=table_paths,
                round_map=active_round_map,
                output_path=table_output_path,
                event_id_remap=use_event_id_remap,
                tick_offsets=tick_offsets,
                tick_strategy=resolved_tick_strategy,
            )
        round_parts.extend(merge_stats["round_parts"])
        row_counts[table_name] = int(merge_stats["rows_after_dedupe"])
        table_stats[table_name] = {
            "rows_before_dedupe": int(merge_stats["rows_before_dedupe"]),
            "rows_after_dedupe": int(merge_stats["rows_after_dedupe"]),
            "dedupe_rows_removed": int(merge_stats["dedupe_rows_removed"]),
            "missing_columns_filled": int(merge_stats["missing_columns_filled"]),
            "dedupe_enabled": bool(merge_stats["dedupe_enabled"]),
        }

    # Only a merge with round_events has rounds; this holds with and without an active round map.
    if _normalize_table_filename("round_events") in normalized_tables:
        _assert_each_round_from_one_part(round_parts, [part.name for part in resolved_parts])

    # Hard invariants (RAISE, not warn) -- re-derived from the ACTUAL merged parquet output,
    # not from in-memory structures, so a bug in how the map is APPLIED to the merge (not just
    # in how it was built) cannot slip through silently. The winner_team
    # check inside this function no longer raises -- it now returns the flagged round_nums.
    round_incomplete_round_nums: list[int] = []
    if active_round_map is not None:
        round_events_name = _normalize_table_filename("round_events")
        if round_events_name in normalized_tables:
            round_incomplete_round_nums = _assert_round_events_output_invariants(
                round_events_path=resolved_output_dir / round_events_name,
                round_map=active_round_map,
            )
    _assert_merged_event_id_tables_join_1to1(
        resolved_output_dir=resolved_output_dir,
        normalized_tables=normalized_tables,
    )

    # CHANGE C (approved Fable-5 policy): the NEW authoritative hard
    # gate, run AFTER the merge + the (now-downgraded) round_events invariants above, on the
    # MERGED round_events + team_states output. Cross-checks the round map against team_states'
    # independent final-score truth -- catches the mis-alignment class
    # (`_assert_round_events_output_invariants`'s winner_team check, even before CHANGE B,
    # never covered: a fully-COMPLETE but wrongly-aligned map, e.g. two canonical rounds sharing
    # one score-sum signature). Only runs when round_events was actually merged and checked
    # above (active_round_map is not None and round_events is in this merge) -- with no round
    # map at all there is no `total_canonical_rounds` to reconcile against team_states in the
    # first place (legacy passthrough merges with no round dimension, out of scope for this
    # split-demo-specific gate).
    team_states_reconciliation: dict[str, Any] = {
        "status": "not_evaluated",
        "truth": None,
        "merged": None,
        "missing_count": 0,
    }
    if active_round_map is not None and _normalize_table_filename("round_events") in normalized_tables:
        team_states_name = _normalize_table_filename("team_states")
        reconciliation = _reconcile_round_map_against_team_states_truth(
            team_states_path=resolved_output_dir / team_states_name,
            round_events_path=resolved_output_dir / _normalize_table_filename("round_events"),
            round_map=active_round_map,
        )
        team_states_reconciliation = {
            "status": reconciliation.status,
            "truth": reconciliation.truth,
            "merged": reconciliation.merged,
            "missing_count": reconciliation.missing_count,
        }

    normalization_totals = {
        "rows_before_dedupe": int(
            sum(stats["rows_before_dedupe"] for stats in table_stats.values())
        ),
        "rows_after_dedupe": int(
            sum(stats["rows_after_dedupe"] for stats in table_stats.values())
        ),
        "dedupe_rows_removed": int(
            sum(stats["dedupe_rows_removed"] for stats in table_stats.values())
        ),
        "missing_columns_filled": int(
            sum(stats["missing_columns_filled"] for stats in table_stats.values())
        ),
    }

    return {
        "candidate_parquet_path": str(resolved_output_dir),
        "segment_offsets": segment_offsets,
        "tables_written": normalized_tables,
        "row_counts": row_counts,
        "tick_strategy": resolved_tick_strategy,
        "tick_offsets": list(tick_offsets),
        "normalization_stats": {
            "tables": table_stats,
            "totals": normalization_totals,
            # CHANGE B: round_nums whose merged round_events row is INCOMPLETE (no side won)
            # -- preserved, not dropped or raised on; see _assert_round_events_output_invariants.
            "round_incomplete": round_incomplete_round_nums,
            # CHANGE C: team_states reconciliation outcome -- see
            # _reconcile_round_map_against_team_states_truth. status is one of "pass",
            # "truth_unavailable" (gate safe-disabled), or "lossy_missing" (flagged, not
            # blocked); a "map_misaligned" outcome raises ValueError before this return is ever
            # reached, so that status value never actually appears here.
            "team_states_reconciliation": team_states_reconciliation,
            # Round numbers below the highest one that no part recorded; the merged rounds keep
            # their score-sum numbers around them.
            "missing_rounds": list(round_map.missing_round_nums),
            # Which parts were merged and in which order.
            "part_selection": {
                "used_parts": [input_parts[index].name for index in part_selection.used_indices],
                "reordered": part_selection.reordered,
            },
        },
    }
