"""
Nickname audit logging for parser vs PostgreSQL mismatches.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd

from tasks.shared.postgres_helper import get_postgres_hook, execute_batch_insert

logger = logging.getLogger(__name__)

AUDIT_TABLE = "hltv_metadata_bronze.nickname_match_audit"


def _normalize_nickname(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).strip().lower()
    if not text or text == "nan":
        return ""
    return re.sub(r"[^a-z0-9\\s]", "", text)


def _ensure_audit_table() -> None:
    hook = get_postgres_hook()
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
            audit_key BIGSERIAL PRIMARY KEY,
            match_id BIGINT NOT NULL,
            match_key BIGINT,
            match_date DATE,
            team_side TEXT NOT NULL,
            team_hltv_id INTEGER,
            team_name TEXT,
            source TEXT NOT NULL,
            nickname TEXT NOT NULL,
            nickname_normalized TEXT NOT NULL,
            created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            data_source TEXT NOT NULL DEFAULT 'cs2_demo_processing_s3'
        );
    """
    hook.run(create_sql)


def _resolve_team_side(
    clan_name: Any,
    team1_name: Optional[str],
    team2_name: Optional[str],
) -> Optional[str]:
    clan_norm = _normalize_nickname(clan_name)
    if not clan_norm:
        return None
    if team1_name and clan_norm == _normalize_nickname(team1_name):
        return "team1"
    if team2_name and clan_norm == _normalize_nickname(team2_name):
        return "team2"
    return None


def _load_postgres_team_rosters(
    team1_hltv_id: Optional[int],
    team2_hltv_id: Optional[int],
) -> pd.DataFrame:
    team_ids = [tid for tid in [team1_hltv_id, team2_hltv_id] if tid is not None]
    if not team_ids:
        return pd.DataFrame(columns=["current_team_hltv_id", "nickname"])

    hook = get_postgres_hook()
    query = """
        SELECT
            btp.hltv_team_id AS current_team_hltv_id,
            p.nickname
        FROM hltv_metadata_bronze.bridge_team_players btp
        JOIN hltv_metadata_bronze.dim_players p
            ON p.player_key = btp.player_key
        WHERE btp.is_active = true
          AND btp.hltv_team_id = ANY(%s)
    """
    return hook.get_pandas_df(query, parameters=(team_ids,))


def log_match_nickname_mismatches(
    match_id: int,
    match_metadata: Dict[str, Any],
    player_states_df: pd.DataFrame,
) -> None:
    """
    Log unmatched nicknames grouped by team for a single match.

    - postgres not paired nicknames from team1/team2
    - parser not paired nicknames from team1/team2
    """
    team1_name = match_metadata.get("team1_name")
    team2_name = match_metadata.get("team2_name")
    team1_hltv_id = match_metadata.get("team1_hltv_id")
    team2_hltv_id = match_metadata.get("team2_hltv_id")
    match_key = match_metadata.get("match_key")
    match_datetime = match_metadata.get("match_datetime")
    match_date = None
    if match_datetime is not None:
        match_date = pd.to_datetime(match_datetime, errors="coerce").date()

    if not team1_name or not team2_name:
        logger.warning("Skipping nickname audit: missing team names for match_id=%s", match_id)
        return

    parser_df = player_states_df.copy()
    if "player_name" not in parser_df.columns:
        logger.warning("Skipping nickname audit: player_name missing for match_id=%s", match_id)
        return

    parser_df["team_side"] = parser_df.get("clan_name").apply(
        lambda value: _resolve_team_side(value, team1_name, team2_name)
    )
    parser_df = parser_df[parser_df["team_side"].notnull()]
    if parser_df.empty:
        logger.warning("Skipping nickname audit: no team mapping for match_id=%s", match_id)
        return

    parser_df["nickname_normalized"] = parser_df["player_name"].apply(_normalize_nickname)
    parser_df = parser_df[parser_df["nickname_normalized"] != ""]
    parser_df["is_matched"] = parser_df.get("player_hltv_id").notnull()

    team_rosters = _load_postgres_team_rosters(team1_hltv_id, team2_hltv_id)
    if not team_rosters.empty:
        team_rosters["nickname_normalized"] = team_rosters["nickname"].apply(_normalize_nickname)

    records: List[Tuple] = []

    def _add_records(
        source: str,
        team_side: str,
        team_hltv_id: Optional[int],
        team_name: Optional[str],
        nicknames: List[Tuple[str, str]],
    ) -> None:
        for nickname, nickname_normalized in nicknames:
            records.append(
                (
                    match_id,
                    match_key,
                    match_date,
                    team_side,
                    team_hltv_id,
                    team_name,
                    source,
                    nickname,
                    nickname_normalized,
                    datetime.utcnow(),
                    "cs2_demo_processing_s3",
                )
            )

    for team_side, team_name, team_hltv_id in [
        ("team1", team1_name, team1_hltv_id),
        ("team2", team2_name, team2_hltv_id),
    ]:
        parser_team = parser_df[parser_df["team_side"] == team_side]
        parser_names = set(parser_team["nickname_normalized"].unique().tolist())

        parser_unmatched = parser_team[~parser_team["is_matched"]]
        parser_unmatched = (
            parser_unmatched[["player_name", "nickname_normalized"]]
            .drop_duplicates()
            .values.tolist()
        )
        _add_records("parser", team_side, team_hltv_id, team_name, parser_unmatched)

        postgres_unmatched: List[Tuple[str, str]] = []
        if team_hltv_id is not None and not team_rosters.empty:
            roster = team_rosters[team_rosters["current_team_hltv_id"] == team_hltv_id]
            if not roster.empty:
                for _, row in roster.iterrows():
                    nickname_norm = row["nickname_normalized"]
                    if nickname_norm and nickname_norm not in parser_names:
                        postgres_unmatched.append((row["nickname"], nickname_norm))
        _add_records("postgres", team_side, team_hltv_id, team_name, postgres_unmatched)

    if not records:
        logger.info("No nickname mismatches to log for match_id=%s", match_id)
        return

    _ensure_audit_table()
    columns = [
        "match_id",
        "match_key",
        "match_date",
        "team_side",
        "team_hltv_id",
        "team_name",
        "source",
        "nickname",
        "nickname_normalized",
        "created_at",
        "data_source",
    ]
    execute_batch_insert(
        get_postgres_hook(),
        AUDIT_TABLE,
        columns,
        records,
        page_size=500,
    )
