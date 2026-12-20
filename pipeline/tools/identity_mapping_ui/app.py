"""Local Streamlit app for reviewing identity mapping audit rows."""

from __future__ import annotations

import json
import math
import sys
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Sequence


REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from cs_data_pipeline.identity_resolution import normalize_team_alias
from tools.identity_mapping_ui import db, deferred_matches, queries


STATUS_OPTIONS = ("confirmed", "auto_confident", "needs_review", "unresolved")
METHOD_OPTIONS = (
    "manual_override",
    "known_steam_id",
    "team_alias",
    "normalized_exact",
    "safe_affix",
    "fuzzy_unique",
    "conflict",
    "unresolved",
)
SOURCE_LAYER_OPTIONS = ("parser_dag", "silver", "silver_backfill")
LOG_LEVEL_OPTIONS = ("debug", "info", "warning", "error")
LOG_STAGE_OPTIONS = ("context", "overrides", "resolve", "persist", "run", "silver")
OVERRIDE_SAVED_MESSAGE = (
    "Override saved. Rebuild/reprocess affected silver/gold data to materialize it."
)
DEFERRED_RELEASE_NOTE = (
    "A match is released by the next select run once none of its maps has a blocking "
    "ID left. It leaves this list after that date is rebuilt; then reload from the lake."
)
DEFERRED_TABLES_STATE_KEY = "identity_mapping_deferred_tables"
NEEDS_ACTION_LABEL = "Needs action"
OVERRIDE_APPLIED_LABEL = "Override applied"
ALL_REVIEW_ROWS_LABEL = "All"
NEEDS_REVIEW_OVERRIDE_FILTER_OPTIONS = (
    NEEDS_ACTION_LABEL,
    OVERRIDE_APPLIED_LABEL,
    ALL_REVIEW_ROWS_LABEL,
)
PLAYER_OVERRIDE_TARGET_COLUMN = "override_hltv_player_id"
TEAM_OVERRIDE_TARGET_COLUMN = "override_hltv_team_id"

PLAYER_TABLE_COLUMNS = (
    "match_id",
    "map_partition",
    "source_layer",
    "raw_identity",
    "steam_id_64",
    "hltv_player_id",
    "canonical_nickname",
    "hltv_team_id",
    "status",
    "method",
    "score",
)
TEAM_TABLE_COLUMNS = (
    "match_id",
    "map_partition",
    "source_layer",
    "raw_name",
    "raw_name_normalized",
    "hltv_team_id",
    "canonical_team_name",
    "status",
    "method",
    "score",
)
PLAYER_CONFLICT_TABLE_COLUMNS = (
    "steam_id_64",
    "stored_hltv_player_id",
    "stored_canonical_nickname",
    "stored_status",
    "observed_hltv_player_id",
    "observed_canonical_nickname",
    "observed_method",
    "observed_score",
    "match_id",
    "map_partition",
    "source_layer",
    "observation_is_older",
    "stored_last_seen_match_id",
    "observed_at",
)
LOG_TABLE_COLUMNS = (
    "created_at",
    "level",
    "stage",
    "event_type",
    "message",
    "match_id",
    "map_partition",
    "source_layer",
    "resolution_run_id",
    "run_status",
)


def main() -> None:
    st, pd = _load_ui_dependencies()
    st.set_page_config(page_title="Identity Mapping Review", layout="wide")
    _apply_style(st)

    st.title("Identity Mapping Review")
    if not _render_connection_status(st):
        st.stop()
    _render_pending_notice(st)

    player_tab, team_tab, review_tab, override_tab, logs_tab, deferred_tab = st.tabs(
        [
            "Player Audit",
            "Team Audit",
            "Needs Review",
            "Manual Override",
            "Run Logs",
            "Deferred matches",
        ]
    )
    with player_tab:
        _render_player_audit(st, pd, key_prefix="player")
    with team_tab:
        _render_team_audit(st, pd, key_prefix="team")
    with review_tab:
        _render_needs_review(st, pd)
    with override_tab:
        _render_manual_override(st, pd)
    with logs_tab:
        _render_run_logs(st, pd)
    # Last: the first lake read takes a while and the other tabs are already drawn.
    with deferred_tab:
        _render_deferred_matches(st, pd)


def build_override_preview(
    entity_type: str,
    target_id: int | str,
    *,
    match_id: int | None,
    map_partition: int | None,
    is_global: bool,
) -> str:
    scope = "global" if is_global else _scope_label(match_id, map_partition)
    return f"{entity_type} -> {target_id} ({scope})"


def build_player_inline_override_defaults(row: dict[str, Any]) -> dict[str, Any]:
    aliases = _json_value(row.get("raw_aliases"))
    return {
        "entity_type": "player",
        "match_id": _optional_int(row.get("match_id")),
        "map_partition": _optional_int(row.get("map_partition")),
        "steam_id_64": _optional_text(row.get("steam_id_64")) or "",
        "raw_aliases": aliases if isinstance(aliases, list | tuple) else [],
        "raw_identity": _format_aliases(aliases)
        or _display_value(row.get("steam_id_64")),
        "current_hltv_id": row.get("hltv_player_id"),
        "current_name": row.get("canonical_nickname"),
        "status": row.get("status"),
        "method": row.get("method"),
    }


def build_team_inline_override_defaults(row: dict[str, Any]) -> dict[str, Any]:
    alias = _optional_text(row.get("raw_name")) or ""
    alias_normalized = _optional_text(row.get("raw_name_normalized"))
    return {
        "entity_type": "team",
        "match_id": _optional_int(row.get("match_id")),
        "map_partition": _optional_int(row.get("map_partition")),
        "alias": alias,
        "alias_normalized": alias_normalized or normalize_team_alias(alias),
        "raw_identity": alias or "-",
        "current_hltv_id": row.get("hltv_team_id"),
        "current_name": row.get("canonical_team_name"),
        "status": row.get("status"),
        "method": row.get("method"),
    }


def build_deferred_override_row(
    entry: deferred_matches.BlockingId, match_id: int
) -> dict[str, Any]:
    """The row that prefills the player override form for a blocking Steam ID.

    It names no map, so a scoped override covers every map of the match.
    """
    return {
        "match_id": match_id,
        "map_partition": None,
        "steam_id_64": entry.steam_id_64,
        "raw_aliases": list(entry.names),
        "hltv_player_id": None,
        "canonical_nickname": None,
        "status": "unresolved",
        "method": ", ".join(entry.reasons),
    }


def build_inline_override_source_label(defaults: dict[str, Any]) -> str:
    identity = defaults.get("raw_identity") or "-"
    target = defaults.get("current_name") or defaults.get("current_hltv_id") or "-"
    return (
        f"{identity} -> {target} | "
        f"{defaults.get('status') or '-'} / {defaults.get('method') or '-'}"
    )


def validate_player_inline_override_submission(
    defaults: dict[str, Any],
    *,
    target_hltv_player_id: object,
    reason: object,
    author: object,
    is_global: bool,
) -> dict[str, Any]:
    match_id, map_partition = _validated_override_scope(defaults, is_global=is_global)
    return {
        "steam_id_64": _required_text(defaults.get("steam_id_64"), "steam_id_64"),
        "hltv_player_id": _required_int(
            target_hltv_player_id,
            "Target HLTV player",
        ),
        "reason": _required_text(reason, "Reason"),
        "author": _required_text(author, "Author"),
        "match_id": match_id,
        "map_partition": map_partition,
        "is_global": is_global,
    }


def validate_team_inline_override_submission(
    defaults: dict[str, Any],
    *,
    target_hltv_team_id: object,
    reason: object,
    author: object,
    is_global: bool,
) -> dict[str, Any]:
    match_id, map_partition = _validated_override_scope(defaults, is_global=is_global)
    return {
        "alias": _required_text(defaults.get("alias"), "Raw alias"),
        "hltv_team_id": _required_int(target_hltv_team_id, "Target HLTV team"),
        "reason": _required_text(reason, "Reason"),
        "author": _required_text(author, "Author"),
        "match_id": match_id,
        "map_partition": map_partition,
        "is_global": is_global,
    }


def build_table_override_changes(
    rows: Sequence[dict[str, Any]],
    edited_rows: Sequence[dict[str, Any]],
    *,
    entity_type: str,
) -> list[dict[str, Any]]:
    if entity_type not in {"player", "team"}:
        raise ValueError(f"unsupported entity_type: {entity_type}")

    override_column = _override_target_column(entity_type)
    changes: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        if index >= len(edited_rows):
            break
        edited_target = _optional_editor_int(
            edited_rows[index].get(override_column),
            override_column,
        )
        if edited_target is None:
            continue
        defaults = (
            build_player_inline_override_defaults(row)
            if entity_type == "player"
            else build_team_inline_override_defaults(row)
        )
        changes.append(
            {
                "row_index": index,
                "entity_type": entity_type,
                "target_id": edited_target,
                "defaults": defaults,
                "source_label": build_inline_override_source_label(defaults),
            }
        )
    return changes


def filter_review_rows_by_override_state(
    rows: Sequence[dict[str, Any]],
    active_overrides: Sequence[dict[str, Any]],
    *,
    entity_type: str,
    selected_state: str,
) -> list[dict[str, Any]]:
    if selected_state == ALL_REVIEW_ROWS_LABEL:
        return list(rows)
    want_applied = selected_state == OVERRIDE_APPLIED_LABEL
    if selected_state != NEEDS_ACTION_LABEL and not want_applied:
        raise ValueError(f"unsupported review override state: {selected_state}")
    return [
        row
        for row in rows
        if has_applicable_override(
            row,
            active_overrides,
            entity_type=entity_type,
        )
        is want_applied
    ]


def count_review_rows_by_override_state(
    rows: Sequence[dict[str, Any]],
    active_overrides: Sequence[dict[str, Any]],
    *,
    entity_type: str,
) -> dict[str, int]:
    applied = sum(
        1
        for row in rows
        if has_applicable_override(row, active_overrides, entity_type=entity_type)
    )
    return {
        NEEDS_ACTION_LABEL: len(rows) - applied,
        OVERRIDE_APPLIED_LABEL: applied,
        ALL_REVIEW_ROWS_LABEL: len(rows),
    }


def has_applicable_override(
    row: dict[str, Any],
    active_overrides: Sequence[dict[str, Any]],
    *,
    entity_type: str,
) -> bool:
    if entity_type == "player":
        row_key = _optional_text(row.get("steam_id_64"))
        override_type = "player"
        key_matches = lambda override: (
            _optional_text(override.get("steam_id_64")) == row_key
        )
    elif entity_type == "team":
        row_key = _team_row_alias_normalized(row)
        override_type = "team"
        key_matches = (
            lambda override: _optional_text(override.get("alias_normalized")) == row_key
        )
    else:
        raise ValueError(f"unsupported entity_type: {entity_type}")

    if not row_key:
        return False
    return any(
        override.get("override_type") == override_type
        and key_matches(override)
        and _override_scope_matches_row(row, override)
        for override in active_overrides
    )


def load_player_audit_rows(filters: queries.PlayerAuditFilters) -> list[dict[str, Any]]:
    query, params = queries.build_player_audit_query(filters)
    with closing(db.connect()) as conn:
        return db.fetch_rows(conn, query, params)


def load_team_audit_rows(filters: queries.TeamAuditFilters) -> list[dict[str, Any]]:
    query, params = queries.build_team_audit_query(filters)
    with closing(db.connect()) as conn:
        return db.fetch_rows(conn, query, params)


def load_log_rows(filters: queries.LogFilters) -> list[dict[str, Any]]:
    query, params = queries.build_log_query(filters)
    with closing(db.connect()) as conn:
        return db.fetch_rows(conn, query, params)


def load_player_identity_conflicts(
    *, include_manual_overrides: bool = False
) -> list[dict[str, Any]]:
    query, params = queries.build_player_identity_conflicts_query(
        include_manual_overrides=include_manual_overrides
    )
    with closing(db.connect()) as conn:
        return db.fetch_rows(conn, query, params)


def load_active_overrides() -> list[dict[str, Any]]:
    with closing(db.connect()) as conn:
        player_query, player_params = queries.build_active_player_overrides_query()
        team_query, team_params = queries.build_active_team_overrides_query()
        player_rows = db.fetch_rows(conn, player_query, player_params)
        team_rows = db.fetch_rows(conn, team_query, team_params)
    return [
        {"override_type": "player", **row}
        for row in player_rows
    ] + [
        {"override_type": "team", **row}
        for row in team_rows
    ]


def load_do_not_map_entries() -> list[dict[str, Any]]:
    query, params = queries.build_active_do_not_map_query()
    with closing(db.connect()) as conn:
        return db.fetch_rows(conn, query, params)


def load_do_not_map_entity_types() -> list[str]:
    query, params = queries.build_do_not_map_entity_types_query()
    with closing(db.connect()) as conn:
        return [row["entity_type"] for row in db.fetch_rows(conn, query, params)]


def _load_ui_dependencies() -> tuple[Any, Any]:
    try:
        import pandas as pd  # type: ignore
        import streamlit as st  # type: ignore
    except Exception as exc:  # pragma: no cover - depends on local environment
        raise RuntimeError(
            "Install the UI dependencies with "
            "`python -m pip install -r tools/identity_mapping_ui/requirements.txt`."
        ) from exc
    return st, pd


def _apply_style(st: Any) -> None:
    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.25rem; }
        div[data-testid="stMetric"] {
            border: 1px solid rgba(49, 51, 63, 0.16);
            border-radius: 6px;
            padding: 0.55rem 0.7rem;
        }
        div[data-testid="stDataFrame"] { border-radius: 6px; }
        </style>
        """,
        unsafe_allow_html=True,
    )


def _render_connection_status(st: Any) -> bool:
    try:
        dsn = db.get_dsn()
        if st.session_state.get("identity_mapping_schema_ready") != dsn:
            db.ensure_schema(dsn)
            st.session_state["identity_mapping_schema_ready"] = dsn
        st.success("Connected. identity_resolution schema is ready.")
        return True
    except Exception as exc:
        st.error(f"Connection/schema check failed: {exc}")
        return False


def _render_pending_notice(st: Any) -> None:
    message = st.session_state.pop("identity_mapping_notice", None)
    if message:
        st.success(message)


def _render_player_audit(st: Any, pd: Any, *, key_prefix: str) -> None:
    filters = _player_filter_controls(st, key_prefix=key_prefix)
    rows = _safe_load(st, lambda: load_player_audit_rows(filters))
    if rows is None:
        return
    _render_audit_rows(
        st,
        pd,
        rows,
        entity_type="player",
        table_columns=PLAYER_TABLE_COLUMNS,
        key_prefix=key_prefix,
    )


def _render_team_audit(st: Any, pd: Any, *, key_prefix: str) -> None:
    filters = _team_filter_controls(st, key_prefix=key_prefix)
    rows = _safe_load(st, lambda: load_team_audit_rows(filters))
    if rows is None:
        return
    _render_audit_rows(
        st,
        pd,
        rows,
        entity_type="team",
        table_columns=TEAM_TABLE_COLUMNS,
        key_prefix=key_prefix,
    )


def _render_needs_review(st: Any, pd: Any) -> None:
    active_overrides = _safe_load(st, load_active_overrides)
    if active_overrides is None:
        return

    player_tab, team_tab, conflict_tab = st.tabs(
        ["Players", "Teams", "Dictionary conflicts"]
    )
    with player_tab:
        review_state = _review_override_state_control(st, key_prefix="review_player")
        filters = _player_filter_controls(
            st,
            key_prefix="review_player",
            default_statuses=queries.REVIEW_STATUSES,
        )
        rows = _safe_load(st, lambda: load_player_audit_rows(filters))
        if rows is not None:
            rows = _apply_review_override_state_filter(
                st,
                rows,
                active_overrides,
                entity_type="player",
                selected_state=review_state,
            )
            _render_audit_rows(
                st,
                pd,
                rows,
                entity_type="player",
                table_columns=PLAYER_TABLE_COLUMNS,
                key_prefix="review_player",
                inline_override=True,
            )
    with team_tab:
        review_state = _review_override_state_control(st, key_prefix="review_team")
        filters = _team_filter_controls(
            st,
            key_prefix="review_team",
            default_statuses=queries.REVIEW_STATUSES,
        )
        rows = _safe_load(st, lambda: load_team_audit_rows(filters))
        if rows is not None:
            rows = _apply_review_override_state_filter(
                st,
                rows,
                active_overrides,
                entity_type="team",
                selected_state=review_state,
            )
            _render_audit_rows(
                st,
                pd,
                rows,
                entity_type="team",
                table_columns=TEAM_TABLE_COLUMNS,
                key_prefix="review_team",
                inline_override=True,
            )
    with conflict_tab:
        _render_player_identity_conflicts(st, pd)


def _render_player_identity_conflicts(st: Any, pd: Any) -> None:
    st.caption(
        "Stored steam ids that a confirmed or auto-confident observation gives to "
        "another HLTV player. An older observation does not change the stored row, "
        "so it is listed only here (observation_is_older = true)."
    )
    include_manual_overrides = st.checkbox(
        "Show manual-override conflicts",
        value=False,
        key="conflicts_include_manual_overrides",
        help="Conflicts whose observation came from a manual override are hidden "
        "by default.",
    )
    rows = _safe_load(
        st,
        lambda: load_player_identity_conflicts(
            include_manual_overrides=include_manual_overrides
        ),
    )
    if rows is None:
        return
    if not rows:
        st.info(
            "No dictionary conflicts."
            if include_manual_overrides
            else "No dictionary conflicts outside manual overrides."
        )
        return
    frame = pd.DataFrame([_compact_conflict_row(row) for row in rows])
    visible_columns = [
        column for column in PLAYER_CONFLICT_TABLE_COLUMNS if column in frame.columns
    ]
    st.dataframe(
        frame.loc[:, visible_columns],
        hide_index=True,
        use_container_width=True,
        height=min(560, 92 + 36 * min(len(rows), 12)),
    )


def _review_override_state_control(st: Any, *, key_prefix: str) -> str:
    label = "Show rows"
    if hasattr(st, "segmented_control"):
        selected = st.segmented_control(
            label,
            NEEDS_REVIEW_OVERRIDE_FILTER_OPTIONS,
            default=NEEDS_ACTION_LABEL,
            key=f"{key_prefix}_override_state",
        )
    else:
        selected = st.radio(
            label,
            NEEDS_REVIEW_OVERRIDE_FILTER_OPTIONS,
            index=0,
            horizontal=True,
            key=f"{key_prefix}_override_state",
        )
    return selected or NEEDS_ACTION_LABEL


def _apply_review_override_state_filter(
    st: Any,
    rows: Sequence[dict[str, Any]],
    active_overrides: Sequence[dict[str, Any]],
    *,
    entity_type: str,
    selected_state: str,
) -> list[dict[str, Any]]:
    counts = count_review_rows_by_override_state(
        rows,
        active_overrides,
        entity_type=entity_type,
    )
    filtered_rows = filter_review_rows_by_override_state(
        rows,
        active_overrides,
        entity_type=entity_type,
        selected_state=selected_state,
    )
    st.caption(
        f"{NEEDS_ACTION_LABEL}: {counts[NEEDS_ACTION_LABEL]} | "
        f"{OVERRIDE_APPLIED_LABEL}: {counts[OVERRIDE_APPLIED_LABEL]} | "
        f"{ALL_REVIEW_ROWS_LABEL}: {counts[ALL_REVIEW_ROWS_LABEL]}"
    )
    if selected_state == OVERRIDE_APPLIED_LABEL:
        st.info("These rows already have an active override and are pending rebuild.")
    elif selected_state == NEEDS_ACTION_LABEL and counts[OVERRIDE_APPLIED_LABEL]:
        st.caption(
            f"{counts[OVERRIDE_APPLIED_LABEL]} row(s) hidden because an active "
            "override already exists."
        )
    return filtered_rows


def _render_manual_override(st: Any, pd: Any) -> None:
    player_tab, team_tab, active_tab = st.tabs(
        ["Player Override", "Team Override", "Active Overrides"]
    )
    with player_tab:
        _render_player_override_form(st)
    with team_tab:
        _render_team_override_form(st)
    with active_tab:
        _render_active_overrides(st, pd)


def _render_run_logs(st: Any, pd: Any) -> None:
    filters = _log_filter_controls(st, key_prefix="logs")
    rows = _safe_load(st, lambda: load_log_rows(filters))
    if rows is None:
        return
    if not rows:
        st.info("No log rows match the current filters.")
        return

    frame = pd.DataFrame([_compact_log_row(row) for row in rows])
    visible_columns = [column for column in LOG_TABLE_COLUMNS if column in frame.columns]
    st.dataframe(
        frame.loc[:, visible_columns],
        use_container_width=True,
        hide_index=True,
    )
    selected_index = st.selectbox(
        "Detail log",
        options=list(range(len(rows))),
        format_func=lambda index: _log_detail_label(rows[index]),
        key="logs_detail_row",
    )
    selected = rows[int(selected_index)]
    st.json(_json_ready(_json_value(selected.get("payload")) or {}))


def _log_filter_controls(st: Any, *, key_prefix: str) -> queries.LogFilters:
    with st.container():
        cols = st.columns((1, 1, 1.2, 1.5))
        match_id = _optional_int(
            cols[0].text_input("Match ID", key=f"{key_prefix}_match_id")
        )
        map_partition = _optional_int(
            cols[1].text_input("Map", key=f"{key_prefix}_map_partition")
        )
        source_layer = cols[2].selectbox(
            "Source layer",
            ["", *SOURCE_LAYER_OPTIONS],
            key=f"{key_prefix}_source_layer",
        )
        levels = cols[3].multiselect(
            "Level",
            LOG_LEVEL_OPTIONS,
            default=[],
            key=f"{key_prefix}_levels",
        )

        cols = st.columns((1, 1.6, 1))
        stage = cols[0].selectbox(
            "Stage",
            ["", *LOG_STAGE_OPTIONS],
            key=f"{key_prefix}_stage",
        )
        event_type = _optional_text(
            cols[1].text_input("Event type", key=f"{key_prefix}_event_type")
        )
        limit = cols[2].number_input(
            "Limit",
            min_value=1,
            max_value=queries.MAX_LIMIT,
            value=queries.DEFAULT_LIMIT,
            step=50,
            key=f"{key_prefix}_limit",
        )
    return queries.LogFilters(
        match_id=match_id,
        map_partition=map_partition,
        source_layer=_optional_text(source_layer),
        levels=tuple(levels),
        event_type=event_type,
        stage=_optional_text(stage),
        limit=int(limit),
    )


def _player_filter_controls(
    st: Any,
    *,
    key_prefix: str,
    default_statuses: Sequence[str] = (),
) -> queries.PlayerAuditFilters:
    with st.container():
        cols = st.columns((1, 1, 1.2, 1.5))
        match_id = _optional_int(
            cols[0].text_input("Match ID", key=f"{key_prefix}_match_id")
        )
        map_partition = _optional_int(
            cols[1].text_input("Map", key=f"{key_prefix}_map_partition")
        )
        source_layer = cols[2].selectbox(
            "Source layer",
            ["", *SOURCE_LAYER_OPTIONS],
            key=f"{key_prefix}_source_layer",
        )
        statuses = cols[3].multiselect(
            "Status",
            STATUS_OPTIONS,
            default=list(default_statuses),
            key=f"{key_prefix}_statuses",
        )

        cols = st.columns((1.6, 1, 1.6, 1))
        methods = cols[0].multiselect(
            "Method",
            METHOD_OPTIONS,
            key=f"{key_prefix}_methods",
        )
        hltv_player_id = _optional_int(
            cols[1].text_input("HLTV player", key=f"{key_prefix}_hltv_player")
        )
        steam_id_64 = _optional_text(
            cols[2].text_input("SteamID64", key=f"{key_prefix}_steam_id")
        )
        limit = cols[3].number_input(
            "Limit",
            min_value=1,
            max_value=queries.MAX_LIMIT,
            value=queries.DEFAULT_LIMIT,
            step=50,
            key=f"{key_prefix}_limit",
        )
    return queries.PlayerAuditFilters(
        match_id=match_id,
        map_partition=map_partition,
        source_layer=_optional_text(source_layer),
        statuses=tuple(statuses),
        methods=tuple(methods),
        steam_id_64=steam_id_64,
        hltv_player_id=hltv_player_id,
        limit=int(limit),
    )


def _team_filter_controls(
    st: Any,
    *,
    key_prefix: str,
    default_statuses: Sequence[str] = (),
) -> queries.TeamAuditFilters:
    with st.container():
        cols = st.columns((1, 1, 1.2, 1.5))
        match_id = _optional_int(
            cols[0].text_input("Match ID", key=f"{key_prefix}_match_id")
        )
        map_partition = _optional_int(
            cols[1].text_input("Map", key=f"{key_prefix}_map_partition")
        )
        source_layer = cols[2].selectbox(
            "Source layer",
            ["", *SOURCE_LAYER_OPTIONS],
            key=f"{key_prefix}_source_layer",
        )
        statuses = cols[3].multiselect(
            "Status",
            STATUS_OPTIONS,
            default=list(default_statuses),
            key=f"{key_prefix}_statuses",
        )

        cols = st.columns((1.6, 1.6, 1))
        methods = cols[0].multiselect(
            "Method",
            METHOD_OPTIONS,
            key=f"{key_prefix}_methods",
        )
        raw_name = _optional_text(
            cols[1].text_input("Raw alias", key=f"{key_prefix}_raw_alias")
        )
        hltv_team_id = _optional_int(
            cols[2].text_input("HLTV team", key=f"{key_prefix}_hltv_team")
        )
        limit = st.number_input(
            "Limit",
            min_value=1,
            max_value=queries.MAX_LIMIT,
            value=queries.DEFAULT_LIMIT,
            step=50,
            key=f"{key_prefix}_limit",
        )
    return queries.TeamAuditFilters(
        match_id=match_id,
        map_partition=map_partition,
        source_layer=_optional_text(source_layer),
        statuses=tuple(statuses),
        methods=tuple(methods),
        raw_name=raw_name,
        hltv_team_id=hltv_team_id,
        limit=int(limit),
    )


def _render_audit_rows(
    st: Any,
    pd: Any,
    rows: Sequence[dict[str, Any]],
    *,
    entity_type: str,
    table_columns: Sequence[str],
    key_prefix: str,
    inline_override: bool = False,
) -> None:
    if not rows:
        st.info("No audit rows match the current filters.")
        return

    display_rows = [
        _compact_player_row(row) if entity_type == "player" else _compact_team_row(row)
        for row in rows
    ]
    frame = pd.DataFrame(display_rows)
    visible_columns = [column for column in table_columns if column in frame.columns]
    visible_frame = frame.loc[:, visible_columns]
    if inline_override:
        visible_frame = _with_override_target_column(visible_frame, entity_type)
        edited_frame = _render_editable_override_table(
            st,
            visible_frame,
            entity_type=entity_type,
            key_prefix=key_prefix,
        )
        _render_table_override_actions(
            st,
            rows,
            edited_frame,
            entity_type=entity_type,
            key_prefix=key_prefix,
        )
    else:
        st.dataframe(
            visible_frame,
            hide_index=True,
            use_container_width=True,
            height=min(560, 92 + 36 * min(len(rows), 12)),
        )

    selected_index = st.selectbox(
        "Detail row",
        options=list(range(len(rows))),
        format_func=lambda index: _detail_label(rows[index], entity_type),
        key=f"{key_prefix}_detail_row",
    )
    selected_row = rows[int(selected_index)]
    _render_row_detail(st, selected_row, entity_type=entity_type)
    if inline_override:
        _render_inline_override(
            st,
            selected_row,
            entity_type=entity_type,
            key_prefix=f"{key_prefix}_inline_{selected_index}",
        )


def _render_editable_override_table(
    st: Any,
    frame: Any,
    *,
    entity_type: str,
    key_prefix: str,
) -> Any:
    target_column = _override_target_column(entity_type)
    disabled_columns = [
        column for column in frame.columns.tolist() if column != target_column
    ]
    entity_label = "player" if entity_type == "player" else "team"
    column_config = {
        target_column: st.column_config.NumberColumn(
            f"Override HLTV {entity_label} ID",
            help=f"Type the HLTV {entity_label} ID to save as a manual override.",
            min_value=1,
            step=1,
            format="%d",
        )
    }
    editor_version = st.session_state.get(f"{key_prefix}_editor_version", 0)
    st.caption(
        f"Edit only `{target_column}`. The audit columns to the right are read-only."
    )
    return st.data_editor(
        frame,
        column_config=column_config,
        disabled=disabled_columns,
        hide_index=True,
        use_container_width=True,
        height=min(560, 92 + 36 * min(len(frame), 12)),
        key=f"{key_prefix}_override_editor_{editor_version}",
    )


def _with_override_target_column(frame: Any, entity_type: str) -> Any:
    target_column = "hltv_player_id" if entity_type == "player" else "hltv_team_id"
    override_column = _override_target_column(entity_type)
    edited_frame = frame.copy()
    if override_column in edited_frame.columns:
        return edited_frame
    insert_at = (
        edited_frame.columns.get_loc(target_column)
        if target_column in edited_frame.columns
        else len(edited_frame.columns)
    )
    edited_frame.insert(insert_at, override_column, None)
    return edited_frame


def _render_table_override_actions(
    st: Any,
    rows: Sequence[dict[str, Any]],
    edited_frame: Any,
    *,
    entity_type: str,
    key_prefix: str,
) -> None:
    try:
        changes = build_table_override_changes(
            rows,
            edited_frame.to_dict("records"),
            entity_type=entity_type,
        )
    except Exception as exc:
        st.error(f"Table override edits are invalid: {exc}")
        return

    cols = st.columns((1.4, 1, 0.8, 1))
    reason = cols[0].text_input("Reason for table edits", key=f"{key_prefix}_reason")
    author = cols[1].text_input("Author", key=f"{key_prefix}_author")
    is_global = cols[2].checkbox("Global", value=False, key=f"{key_prefix}_global")
    submitted = cols[3].button(
        f"Save {len(changes)} table edit(s)",
        disabled=not changes,
        key=f"{key_prefix}_save_table_edits",
    )
    if changes:
        st.caption(_table_override_changes_label(changes))
    if not submitted:
        return

    try:
        saved_count = _save_table_override_changes(
            changes,
            reason=reason,
            author=author,
            is_global=is_global,
        )
        st.session_state["identity_mapping_notice"] = (
            f"{OVERRIDE_SAVED_MESSAGE} Saved {saved_count} override(s)."
        )
        st.session_state[f"{key_prefix}_editor_version"] = (
            st.session_state.get(f"{key_prefix}_editor_version", 0) + 1
        )
        st.rerun()
    except Exception as exc:
        st.error(f"Table override edits were not saved: {exc}")


def _save_table_override_changes(
    changes: Sequence[dict[str, Any]],
    *,
    reason: object,
    author: object,
    is_global: bool,
) -> int:
    saved_count = 0
    with closing(db.connect()) as conn:
        for change in changes:
            if change["entity_type"] == "player":
                payload = validate_player_inline_override_submission(
                    change["defaults"],
                    target_hltv_player_id=change["target_id"],
                    reason=reason,
                    author=author,
                    is_global=is_global,
                )
                db.insert_player_override(conn, **payload)
            else:
                payload = validate_team_inline_override_submission(
                    change["defaults"],
                    target_hltv_team_id=change["target_id"],
                    reason=reason,
                    author=author,
                    is_global=is_global,
                )
                db.insert_team_override(conn, **payload)
            saved_count += 1
    return saved_count


def _render_row_detail(
    st: Any,
    row: dict[str, Any],
    *,
    entity_type: str,
) -> None:
    cols = st.columns(5)
    cols[0].metric("Status", _display_value(row.get("status")))
    cols[1].metric("Method", _display_value(row.get("method")))
    cols[2].metric("Score", _display_score(row.get("score")))
    cols[3].metric("Match", _display_value(row.get("match_id")))
    cols[4].metric("Map", _display_value(row.get("map_partition")))

    evidence = _json_value(row.get("evidence"))
    candidates = _json_value(row.get("candidates"))
    raw_aliases = _json_value(row.get("raw_aliases")) if entity_type == "player" else None
    dominant_clan = _dominant_clan_evidence(evidence)
    override_evidence = _override_evidence(evidence)

    detail_tabs = st.tabs(
        [
            "Evidence",
            "Candidates",
            "Dominant Clan",
            "Override",
            "Raw Aliases" if entity_type == "player" else "Raw Alias",
        ]
    )
    with detail_tabs[0]:
        st.json(_json_ready(evidence))
    with detail_tabs[1]:
        st.json(_json_ready(candidates))
    with detail_tabs[2]:
        st.json(_json_ready(dominant_clan or {}))
    with detail_tabs[3]:
        st.json(_json_ready(override_evidence or {}))
    with detail_tabs[4]:
        if entity_type == "player":
            st.json(_json_ready(raw_aliases or []))
        else:
            st.json(
                _json_ready(
                    {
                        "raw_name": row.get("raw_name"),
                        "raw_name_normalized": row.get("raw_name_normalized"),
                    }
                )
            )


def _render_inline_override(
    st: Any,
    row: dict[str, Any],
    *,
    entity_type: str,
    key_prefix: str,
) -> None:
    st.divider()
    st.subheader("Manual Override")
    if entity_type == "player":
        _render_inline_player_override(st, row, key_prefix=key_prefix)
    else:
        _render_inline_team_override(st, row, key_prefix=key_prefix)


def _render_inline_player_override(
    st: Any,
    row: dict[str, Any],
    *,
    key_prefix: str,
) -> None:
    defaults = build_player_inline_override_defaults(row)
    _render_inline_override_context(st, defaults)

    can_save = bool(defaults["steam_id_64"])
    if not can_save:
        st.warning("Cannot save player override because SteamID64 is missing.")

    is_global = st.checkbox("Global override", value=False, key=f"{key_prefix}_global")
    with st.form(f"{key_prefix}_player_override_form", clear_on_submit=False):
        cols = st.columns((1, 1, 1.8, 1.5))
        cols[0].text_input(
            "Match ID",
            value=_display_value(defaults["match_id"]),
            disabled=True,
            key=f"{key_prefix}_match_id",
        )
        cols[1].text_input(
            "Map",
            value=_display_value(defaults["map_partition"]),
            disabled=True,
            key=f"{key_prefix}_map_partition",
        )
        cols[2].text_input(
            "SteamID64",
            value=defaults["steam_id_64"],
            disabled=True,
            key=f"{key_prefix}_steam_id",
        )
        target_id = cols[3].text_input(
            "Target HLTV player",
            key=f"{key_prefix}_target_player",
        )
        reason = st.text_area("Reason", key=f"{key_prefix}_reason")
        author = st.text_input("Author", key=f"{key_prefix}_author")
        submitted = st.form_submit_button("Save player override", disabled=not can_save)

    if not submitted:
        return

    try:
        payload = validate_player_inline_override_submission(
            defaults,
            target_hltv_player_id=target_id,
            reason=reason,
            author=author,
            is_global=is_global,
        )
        with closing(db.connect()) as conn:
            override_id = db.insert_player_override(conn, **payload)
        preview = build_override_preview(
            "player",
            payload["hltv_player_id"],
            match_id=payload["match_id"],
            map_partition=payload["map_partition"],
            is_global=payload["is_global"],
        )
        st.session_state["identity_mapping_notice"] = (
            f"{OVERRIDE_SAVED_MESSAGE} {preview} override_id={override_id}"
        )
        st.rerun()
    except Exception as exc:
        st.error(f"Player override was not saved: {exc}")


def _render_inline_team_override(
    st: Any,
    row: dict[str, Any],
    *,
    key_prefix: str,
) -> None:
    defaults = build_team_inline_override_defaults(row)
    _render_inline_override_context(st, defaults)
    can_save = bool(defaults["alias"])
    if not can_save:
        st.warning("Cannot save team override because raw alias is missing.")

    is_global = st.checkbox("Global override", value=False, key=f"{key_prefix}_global")
    with st.form(f"{key_prefix}_team_override_form", clear_on_submit=False):
        cols = st.columns((1, 1, 1.8, 1.5))
        cols[0].text_input(
            "Match ID",
            value=_display_value(defaults["match_id"]),
            disabled=True,
            key=f"{key_prefix}_match_id",
        )
        cols[1].text_input(
            "Map",
            value=_display_value(defaults["map_partition"]),
            disabled=True,
            key=f"{key_prefix}_map_partition",
        )
        cols[2].text_input(
            "Raw alias",
            value=defaults["alias"],
            disabled=True,
            key=f"{key_prefix}_alias",
        )
        target_id = cols[3].text_input(
            "Target HLTV team",
            key=f"{key_prefix}_target_team",
        )
        reason = st.text_area("Reason", key=f"{key_prefix}_reason")
        author = st.text_input("Author", key=f"{key_prefix}_author")
        submitted = st.form_submit_button("Save team override", disabled=not can_save)

    if not submitted:
        return

    try:
        payload = validate_team_inline_override_submission(
            defaults,
            target_hltv_team_id=target_id,
            reason=reason,
            author=author,
            is_global=is_global,
        )
        with closing(db.connect()) as conn:
            override_id = db.insert_team_override(conn, **payload)
        preview = build_override_preview(
            "team",
            payload["hltv_team_id"],
            match_id=payload["match_id"],
            map_partition=payload["map_partition"],
            is_global=payload["is_global"],
        )
        st.session_state["identity_mapping_notice"] = (
            f"{OVERRIDE_SAVED_MESSAGE} {preview} override_id={override_id}"
        )
        st.rerun()
    except Exception as exc:
        st.error(f"Team override was not saved: {exc}")


def _render_inline_override_context(st: Any, defaults: dict[str, Any]) -> None:
    cols = st.columns(5)
    cols[0].metric("Match", _display_value(defaults.get("match_id")))
    cols[1].metric("Map", _display_value(defaults.get("map_partition")))
    cols[2].metric("Status", _display_value(defaults.get("status")))
    cols[3].metric("Method", _display_value(defaults.get("method")))
    cols[4].metric(
        "Current HLTV",
        _display_value(defaults.get("current_hltv_id")),
    )
    st.caption(build_inline_override_source_label(defaults))


def _render_player_override_form(st: Any) -> None:
    is_global = st.checkbox("Global override", value=False, key="player_global")
    with st.form("player_override_form", clear_on_submit=False):
        cols = st.columns(4)
        match_id = _optional_int(
            cols[0].text_input(
                "Match ID",
                key="player_override_match_id",
                disabled=is_global,
            )
        )
        map_partition = _optional_int(
            cols[1].text_input(
                "Map",
                key="player_override_map_partition",
                disabled=is_global,
            )
        )
        steam_id_64 = cols[2].text_input("SteamID64", key="player_override_steam")
        hltv_player_id = cols[3].text_input(
            "Target HLTV player",
            key="player_override_hltv",
        )
        reason = st.text_area("Reason", key="player_override_reason")
        author = st.text_input("Author", key="player_override_author")

        submitted = st.form_submit_button("Save player override")
    if not submitted:
        return

    try:
        target_id = _required_int(hltv_player_id, "Target HLTV player")
        with closing(db.connect()) as conn:
            override_id = db.insert_player_override(
                conn,
                steam_id_64=steam_id_64,
                hltv_player_id=target_id,
                reason=reason,
                author=author,
                match_id=None if is_global else match_id,
                map_partition=None if is_global else map_partition,
                is_global=is_global,
            )
        st.success(OVERRIDE_SAVED_MESSAGE)
        st.caption(
            build_override_preview(
                "player",
                target_id,
                match_id=None if is_global else match_id,
                map_partition=None if is_global else map_partition,
                is_global=is_global,
            )
            + f" override_id={override_id}"
        )
    except Exception as exc:
        st.error(f"Player override was not saved: {exc}")


def _render_team_override_form(st: Any) -> None:
    is_global = st.checkbox("Global override", value=False, key="team_global")
    with st.form("team_override_form", clear_on_submit=False):
        cols = st.columns(4)
        match_id = _optional_int(
            cols[0].text_input(
                "Match ID",
                key="team_override_match_id",
                disabled=is_global,
            )
        )
        map_partition = _optional_int(
            cols[1].text_input(
                "Map",
                key="team_override_map_partition",
                disabled=is_global,
            )
        )
        alias = cols[2].text_input("Raw alias", key="team_override_alias")
        hltv_team_id = cols[3].text_input(
            "Target HLTV team",
            key="team_override_hltv",
        )
        reason = st.text_area("Reason", key="team_override_reason")
        author = st.text_input("Author", key="team_override_author")

        submitted = st.form_submit_button("Save team override")
    if not submitted:
        return

    try:
        target_id = _required_int(hltv_team_id, "Target HLTV team")
        alias_normalized = normalize_team_alias(alias)
        with closing(db.connect()) as conn:
            override_id = db.insert_team_override(
                conn,
                alias=alias,
                hltv_team_id=target_id,
                reason=reason,
                author=author,
                match_id=None if is_global else match_id,
                map_partition=None if is_global else map_partition,
                is_global=is_global,
            )
        st.success(OVERRIDE_SAVED_MESSAGE)
        st.caption(
            build_override_preview(
                "team",
                target_id,
                match_id=None if is_global else match_id,
                map_partition=None if is_global else map_partition,
                is_global=is_global,
            )
            + f" alias_normalized={alias_normalized} override_id={override_id}"
        )
    except Exception as exc:
        st.error(f"Team override was not saved: {exc}")


def _render_active_overrides(st: Any, pd: Any) -> None:
    rows = _safe_load(st, load_active_overrides)
    if rows is None:
        return
    if not rows:
        st.info("No active overrides.")
        return

    frame = pd.DataFrame([_compact_override_row(row) for row in rows])
    st.dataframe(frame, hide_index=True, use_container_width=True, height=420)
    selected_index = st.selectbox(
        "Override row",
        options=list(range(len(rows))),
        format_func=lambda index: _override_label(rows[index]),
        key="active_override_row",
    )
    selected = rows[int(selected_index)]
    st.json(_json_ready(selected))

    if st.button("Deactivate selected override", type="secondary"):
        try:
            with closing(db.connect()) as conn:
                if selected.get("override_type") == "player":
                    db.deactivate_player_override(conn, int(selected["override_id"]))
                else:
                    db.deactivate_team_override(conn, int(selected["override_id"]))
            st.success("Override deactivated.")
            st.rerun()
        except Exception as exc:
            st.error(f"Override was not deactivated: {exc}")


def _render_deferred_matches(st: Any, pd: Any) -> None:
    tables = _load_deferred_tables(st)
    if tables is not None:
        st.caption(f"Read from {tables.location}. {DEFERRED_RELEASE_NOTE}")
        _render_blocking_ids(
            st, pd, deferred_matches.group_blocking_ids(tables.map_rows)
        )
        _render_held_matches(
            st, pd, deferred_matches.held_match_rows(tables.history)
        )
    # Postgres only, so it works without the lake settings.
    _render_do_not_map_entries(st, pd)


def _load_deferred_tables(st: Any) -> deferred_matches.DeferredMatchTables | None:
    """The lake tables, read once per session: every click redraws all tabs."""
    if st.button("Reload from the lake", key="deferred_reload"):
        st.session_state.pop(DEFERRED_TABLES_STATE_KEY, None)
    if DEFERRED_TABLES_STATE_KEY not in st.session_state:
        try:
            tables = deferred_matches.load_deferred_match_tables()
        except Exception as exc:
            st.error(f"Deferred matches were not loaded: {exc}")
            return None
        st.session_state[DEFERRED_TABLES_STATE_KEY] = tables
    return st.session_state[DEFERRED_TABLES_STATE_KEY]


def _render_blocking_ids(
    st: Any, pd: Any, entries: Sequence[deferred_matches.BlockingId]
) -> None:
    st.subheader("Blocking Steam IDs")
    if not entries:
        st.info("No match is waiting for a player.")
        return
    frame = pd.DataFrame(
        [
            {
                "steam_id_64": entry.steam_id_64,
                "names": ", ".join(entry.names),
                "reason": ", ".join(entry.reasons),
                "matches_waiting": entry.matches_waiting,
                "match_dates": ", ".join(day.isoformat() for day in entry.match_dates),
            }
            for entry in entries
        ]
    )
    st.dataframe(
        frame,
        hide_index=True,
        use_container_width=True,
        height=min(560, 92 + 36 * min(len(entries), 12)),
    )

    by_steam_id = {entry.steam_id_64: entry for entry in entries}
    steam_id = st.selectbox(
        "Blocking Steam ID",
        list(by_steam_id),
        format_func=lambda value: (
            f"{value} | {', '.join(by_steam_id[value].names) or '-'} | "
            f"{by_steam_id[value].matches_waiting} match(es)"
        ),
        key="deferred_blocking_id",
    )
    entry = by_steam_id[steam_id]
    assign_tab, declare_tab = st.tabs(["Assign HLTV player", "Declare not a player"])
    with assign_tab:
        dates = {match_id: day for day, match_id in entry.matches}
        match_id = st.selectbox(
            "Match of a scoped override",
            list(dates),
            format_func=lambda value: f"match {value} ({dates[value].isoformat()})",
            key=f"deferred_{steam_id}_match",
        )
        st.caption(
            "The override covers the selected match. Tick Global override to cover "
            "every match of this Steam ID."
        )
        _render_inline_player_override(
            st,
            build_deferred_override_row(entry, match_id),
            key_prefix=f"deferred_{steam_id}_{match_id}",
        )
    with declare_tab:
        _render_do_not_map_form(st, steam_id)


def _render_do_not_map_form(st: Any, steam_id: str) -> None:
    entity_types = _safe_load(st, load_do_not_map_entity_types)
    if entity_types is None:
        return
    key_prefix = f"deferred_{steam_id}_do_not_map"
    with st.form(f"{key_prefix}_form", clear_on_submit=False):
        if entity_types:
            entity_type = st.selectbox(
                "Entity type",
                entity_types,
                index=None,
                key=f"{key_prefix}_entity_type",
            )
        else:
            entity_type = st.text_input(
                "Entity type", max_chars=32, key=f"{key_prefix}_entity_type"
            )
        reason = st.text_area("Reason", key=f"{key_prefix}_reason")
        author = st.text_input("Author", max_chars=64, key=f"{key_prefix}_author")
        submitted = st.form_submit_button("Declare not a player")
    if not submitted:
        return

    try:
        with closing(db.connect()) as conn:
            db.add_do_not_map_entry(
                conn,
                steam_id_64=steam_id,
                entity_type=entity_type,
                reason=reason,
                author=author,
            )
        st.session_state["identity_mapping_notice"] = (
            f"{steam_id} declared not a player. {DEFERRED_RELEASE_NOTE}"
        )
        st.rerun()
    except Exception as exc:
        st.error(f"Do-not-map entry was not saved: {exc}")


def _render_held_matches(st: Any, pd: Any, rows: Sequence[dict[str, Any]]) -> None:
    st.subheader("Held matches")
    if not rows:
        st.info("No match has been held yet.")
        return
    st.dataframe(
        pd.DataFrame(rows),
        hide_index=True,
        use_container_width=True,
        height=min(560, 92 + 36 * min(len(rows), 12)),
    )


def _render_do_not_map_entries(st: Any, pd: Any) -> None:
    st.subheader("Do-not-map entries")
    rows = _safe_load(st, load_do_not_map_entries)
    if rows is None:
        return
    if not rows:
        st.info("No active do-not-map entries.")
        return

    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
    by_steam_id = {row["steam_id_64"]: row for row in rows}
    steam_id = st.selectbox(
        "Do-not-map entry",
        list(by_steam_id),
        format_func=lambda value: f"{value} | {by_steam_id[value]['entity_type']}",
        key="deferred_do_not_map_entry",
    )
    if not st.button("Deactivate do-not-map entry", key="deferred_do_not_map_deactivate"):
        return
    try:
        with closing(db.connect()) as conn:
            deactivated = db.deactivate_do_not_map_entry(conn, steam_id)
        st.session_state["identity_mapping_notice"] = (
            f"Do-not-map entry of {steam_id} deactivated."
            if deactivated
            else f"{steam_id} had no active do-not-map entry."
        )
        st.rerun()
    except Exception as exc:
        st.error(f"Do-not-map entry was not deactivated: {exc}")


def _safe_load(st: Any, loader: Any) -> list[dict[str, Any]] | None:
    try:
        return loader()
    except Exception as exc:
        st.error(f"Load failed: {exc}")
        return None


def _compact_player_row(row: dict[str, Any]) -> dict[str, Any]:
    aliases = _json_value(row.get("raw_aliases"))
    return {
        **row,
        "raw_identity": _format_aliases(aliases) or row.get("steam_id_64"),
        "score": _display_score(row.get("score")),
    }


def _compact_team_row(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "score": _display_score(row.get("score"))}


def _compact_conflict_row(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "observed_score": _display_score(row.get("observed_score"))}


def _compact_log_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "created_at": row.get("created_at"),
        "level": row.get("level"),
        "stage": row.get("stage"),
        "event_type": row.get("event_type"),
        "message": row.get("message"),
        "match_id": row.get("match_id"),
        "map_partition": row.get("map_partition"),
        "source_layer": row.get("source_layer"),
        "resolution_run_id": row.get("resolution_run_id"),
        "run_status": row.get("run_status"),
    }


def _compact_override_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": row.get("override_type"),
        "override_id": row.get("override_id"),
        "scope": _scope_label(row.get("match_id"), row.get("map_partition")),
        "raw_key": row.get("steam_id_64") or row.get("alias"),
        "normalized_key": row.get("alias_normalized"),
        "target_hltv_id": row.get("hltv_player_id") or row.get("hltv_team_id"),
        "author": row.get("author"),
        "reason": row.get("reason"),
        "updated_at": row.get("updated_at"),
    }


def _detail_label(row: dict[str, Any], entity_type: str) -> str:
    if entity_type == "player":
        identity = _format_aliases(_json_value(row.get("raw_aliases"))) or row.get(
            "steam_id_64"
        )
        target = row.get("canonical_nickname") or row.get("hltv_player_id") or "-"
    else:
        identity = row.get("raw_name") or "-"
        target = row.get("canonical_team_name") or row.get("hltv_team_id") or "-"
    return (
        f"match {row.get('match_id')} map {row.get('map_partition')} | "
        f"{identity} -> {target} | {row.get('status')}/{row.get('method')}"
    )


def _override_label(row: dict[str, Any]) -> str:
    target = row.get("hltv_player_id") or row.get("hltv_team_id") or "-"
    key = row.get("steam_id_64") or row.get("alias") or row.get("alias_normalized")
    scope = _scope_label(row.get("match_id"), row.get("map_partition"))
    return (
        f"{row.get('override_type')} #{row.get('override_id')} | "
        f"{key} -> {target} | {scope}"
    )


def _log_detail_label(row: dict[str, Any]) -> str:
    return (
        f"{row.get('created_at')} | {row.get('level')} | "
        f"{row.get('stage')}/{row.get('event_type')} | "
        f"match {row.get('match_id')} map {row.get('map_partition')}"
    )


def _table_override_changes_label(changes: Sequence[dict[str, Any]]) -> str:
    visible = [
        f"row {change['row_index'] + 1}: {change['source_label']} -> {change['target_id']}"
        for change in changes[:3]
    ]
    suffix = f" and {len(changes) - 3} more" if len(changes) > 3 else ""
    return "; ".join(visible) + suffix


def _override_target_column(entity_type: str) -> str:
    if entity_type == "player":
        return PLAYER_OVERRIDE_TARGET_COLUMN
    if entity_type == "team":
        return TEAM_OVERRIDE_TARGET_COLUMN
    raise ValueError(f"unsupported entity_type: {entity_type}")


def _team_row_alias_normalized(row: dict[str, Any]) -> str | None:
    existing = _optional_text(row.get("raw_name_normalized"))
    if existing:
        return existing
    raw_name = _optional_text(row.get("raw_name"))
    return normalize_team_alias(raw_name) if raw_name else None


def _override_scope_matches_row(
    row: dict[str, Any],
    override: dict[str, Any],
) -> bool:
    override_match_id = _optional_int(override.get("match_id"))
    override_map_partition = _optional_int(override.get("map_partition"))
    if override_match_id is None:
        return True

    row_match_id = _optional_int(row.get("match_id"))
    if override_match_id != row_match_id:
        return False
    if override_map_partition is None:
        return True
    return override_map_partition == _optional_int(row.get("map_partition"))


def _dominant_clan_evidence(evidence: Any) -> Any:
    if not isinstance(evidence, dict):
        return None
    observed = evidence.get("observed")
    if isinstance(observed, dict) and "dominant_clan" in observed:
        return observed["dominant_clan"]
    return evidence.get("dominant_clan")


def _override_evidence(evidence: Any) -> Any:
    return evidence.get("override") if isinstance(evidence, dict) else None


def _format_aliases(value: Any) -> str:
    if isinstance(value, list | tuple):
        visible = [str(item) for item in value[:3] if item is not None]
        suffix = "..." if len(value) > 3 else ""
        return ", ".join(visible) + suffix
    return str(value) if value else ""


def _json_value(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _json_ready(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _json_ready(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_json_ready(item) for item in value]
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime | date):
        return value.isoformat()
    return value


def _display_score(value: Any) -> str:
    if value is None:
        return "-"
    try:
        return f"{float(value):.4f}"
    except (TypeError, ValueError):
        return str(value)


def _display_value(value: Any) -> str:
    if value is None or value == "":
        return "-"
    return str(value)


def _optional_text(value: object) -> str | None:
    text = "" if value is None else str(value).strip()
    return text or None


def _optional_int(value: object) -> int | None:
    text = _optional_text(value)
    if text is None:
        return None
    try:
        return _required_int(text, "integer")
    except ValueError:
        return None


def _optional_editor_int(value: object, field_name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    text = str(value).strip()
    if text.lower() in {"", "none", "nan", "nat", "<na>"}:
        return None
    if text.endswith(".0"):
        text = text[:-2]
    return _required_int(text, field_name)


def _required_text(value: object, field_name: str) -> str:
    text = _optional_text(value)
    if text is None:
        raise ValueError(f"{field_name} is required")
    return text


def _required_int(value: object, field_name: str) -> int:
    try:
        return int(str(value).strip())
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be an integer") from exc


def _validated_override_scope(
    defaults: dict[str, Any],
    *,
    is_global: bool,
) -> tuple[int | None, int | None]:
    if is_global:
        return None, None
    match_id = defaults.get("match_id")
    if match_id is None:
        raise ValueError("match_id is required unless global override is explicit")
    return _required_int(match_id, "match_id"), _optional_int(
        defaults.get("map_partition")
    )


def _scope_label(match_id: Any, map_partition: Any) -> str:
    if match_id is None:
        return "global"
    if map_partition is None:
        return f"match {match_id}"
    return f"match {match_id} map {map_partition}"


if __name__ == "__main__":
    main()
