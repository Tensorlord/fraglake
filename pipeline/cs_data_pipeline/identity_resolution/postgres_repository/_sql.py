"""SQL text for the Postgres identity-resolution repository.

The SQL below assumes the existing HLTV metadata schema exposes:
- ``hltv_metadata_bronze.dim_matches`` with match/team columns
- ``hltv_metadata_bronze.dim_teams`` with ``hltv_team_id`` and ``team_name``
- ``hltv_metadata_bronze.dim_players`` with ``player_key``, ``hltv_player_id``,
  and ``nickname``
- ``hltv_metadata_bronze.player_map_performances`` with map-level player rows
  (HLTV publishes them for matches from 2026-02-21)
- ``hltv_metadata_bronze.player_match_performances`` with one scoreboard row per
  player of the whole match (``match_key``, team and player ids)
- ``hltv_metadata_bronze.bridge_team_players`` with dated roster rows keyed by
  ``player_key`` and ``hltv_team_id`` (``start_date``, ``end_date``,
  ``is_benched``)

Those query assumptions are intentionally centralized here so Task 3 can adjust
them without changing resolver behavior.
"""

from __future__ import annotations

from ..constants import (
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    STATUS_UNRESOLVED,
)
from ._common import DO_NOT_MAP_TABLE, IDENTITY_SCHEMA, METADATA_SCHEMA
from .observation_order import replaces_stored_sql

_LOG_LEVELS_SQL = "'debug', 'info', 'warning', 'error'"

MATCH_TEAMS_SQL = f"""
    SELECT
        m.hltv_match_id,
        m.match_key,
        CAST(m.match_datetime AS date) AS match_date,
        m.team1_hltv_id,
        m.team1_name,
        m.team2_hltv_id,
        m.team2_name
    FROM {METADATA_SCHEMA}.dim_matches m
    WHERE m.hltv_match_id = %s
"""

MATCH_TEAMS_BATCH_SQL = f"""
    SELECT
        m.hltv_match_id,
        m.match_key,
        CAST(m.match_datetime AS date) AS match_date,
        m.team1_hltv_id,
        m.team1_name,
        m.team2_hltv_id,
        m.team2_name
    FROM {METADATA_SCHEMA}.dim_matches m
    WHERE m.hltv_match_id = ANY(%s)
"""

# Bridge roster of a team on a match date, parameters: team ids and dates as
# two parallel arrays. A player counts when the membership started on or before
# the match date and had not ended before it (both ends inclusive: a transfer
# recorded on the match day may already have taken effect), and is not benched.
# A loan row is kept: the loan is recorded on the destination team's row, where
# the player plays. A NULL date (match without a known date) falls back to the
# currently active membership.
MATCH_ROSTER_SQL = f"""
    SELECT DISTINCT ON (q.team_id, q.match_date, p.hltv_player_id)
        btp.hltv_team_id,
        q.match_date,
        p.hltv_player_id,
        COALESCE(btp.player_nickname, p.nickname) AS canonical_nickname
    FROM unnest(%s::bigint[], %s::date[]) AS q(team_id, match_date)
    JOIN {METADATA_SCHEMA}.bridge_team_players btp
        ON btp.hltv_team_id = q.team_id
    JOIN {METADATA_SCHEMA}.dim_players p
        ON p.player_key = btp.player_key
    WHERE COALESCE(btp.is_benched, false) = false
      AND (
            (q.match_date IS NULL AND btp.is_active = true)
         OR (
                q.match_date IS NOT NULL
            AND (btp.start_date IS NULL OR btp.start_date <= q.match_date)
            AND (btp.end_date IS NULL OR btp.end_date >= q.match_date)
            )
      )
    ORDER BY
        q.team_id,
        q.match_date,
        p.hltv_player_id,
        btp.start_date DESC NULLS LAST
"""

MATCH_ROSTER_BATCH_SQL = MATCH_ROSTER_SQL

# Every map row of one match. The context loader picks the demo map by map name
# (map order only breaks ties) and uses the other maps as the second roster
# source, before the bridge.
MAP_PERFORMANCE_ROSTER_SQL = f"""
    SELECT
        pmp.match_key,
        pmp.map_order,
        pmp.map_name,
        pmp.team_hltv_id,
        pmp.team_name,
        pmp.player_hltv_id,
        COALESCE(pmp.player_nickname, p.nickname) AS canonical_nickname,
        pmp.map_stats_id
    FROM {METADATA_SCHEMA}.player_map_performances pmp
    LEFT JOIN {METADATA_SCHEMA}.dim_players p
        ON p.hltv_player_id = pmp.player_hltv_id
    WHERE pmp.match_key = ANY(%s)
      AND pmp.player_hltv_id IS NOT NULL
      AND pmp.team_hltv_id IS NOT NULL
    ORDER BY pmp.match_key, pmp.map_order, pmp.team_hltv_id, pmp.player_hltv_id
"""

MAP_PERFORMANCE_ROSTER_BATCH_SQL = MAP_PERFORMANCE_ROSTER_SQL

# The HLTV scoreboard of the whole match: the players that played it, per team.
# It is the only HLTV roster of a match that has no per-map scoreboards, and it
# is consulted after the rows of the match's other maps and before the bridge.
MATCH_SCOREBOARD_ROSTER_SQL = f"""
    SELECT
        pm.match_key,
        pm.team_hltv_id,
        pm.team_name,
        pm.player_hltv_id,
        COALESCE(pm.player_nickname, p.nickname) AS canonical_nickname
    FROM {METADATA_SCHEMA}.player_match_performances pm
    LEFT JOIN {METADATA_SCHEMA}.dim_players p
        ON p.hltv_player_id = pm.player_hltv_id
    WHERE pm.match_key = ANY(%s)
      AND pm.player_hltv_id IS NOT NULL
      AND pm.team_hltv_id IS NOT NULL
    ORDER BY pm.match_key, pm.team_hltv_id, pm.player_hltv_id
"""

MATCH_SCOREBOARD_ROSTER_BATCH_SQL = MATCH_SCOREBOARD_ROSTER_SQL

KNOWN_STEAM_MAPPINGS_SQL = f"""
    SELECT
        steam_id_64,
        hltv_player_id
    FROM {IDENTITY_SCHEMA}.player_steam_identities
    WHERE status IN (%s, %s)
      AND hltv_player_id = ANY(%s)
"""

KNOWN_STEAM_MAPPINGS_BATCH_SQL = KNOWN_STEAM_MAPPINGS_SQL

PLAYER_OVERRIDES_SQL = f"""
    SELECT DISTINCT ON (o.steam_id_64)
        o.override_id,
        o.match_id,
        o.map_partition,
        o.steam_id_64,
        o.hltv_player_id,
        p.nickname AS canonical_nickname,
        o.reason,
        o.author
    FROM {IDENTITY_SCHEMA}.player_identity_overrides o
    LEFT JOIN {METADATA_SCHEMA}.dim_players p
        ON p.hltv_player_id = o.hltv_player_id
    WHERE o.is_active = true
      AND o.steam_id_64 = ANY(%s)
      AND (o.match_id IS NULL OR o.match_id = %s)
      AND (o.map_partition IS NULL OR o.map_partition = %s)
    ORDER BY
        o.steam_id_64,
        (o.match_id IS NOT NULL) DESC,
        (o.map_partition IS NOT NULL) DESC,
        o.updated_at DESC,
        o.override_id DESC
"""

PLAYER_OVERRIDES_BATCH_SQL = f"""
    SELECT
        o.override_id,
        o.match_id,
        o.map_partition,
        o.steam_id_64,
        o.hltv_player_id,
        p.nickname AS canonical_nickname,
        o.reason,
        o.author,
        o.updated_at
    FROM {IDENTITY_SCHEMA}.player_identity_overrides o
    LEFT JOIN {METADATA_SCHEMA}.dim_players p
        ON p.hltv_player_id = o.hltv_player_id
    WHERE o.is_active = true
      AND o.steam_id_64 = ANY(%s)
      AND (o.match_id IS NULL OR o.match_id = ANY(%s::bigint[]))
      AND (o.map_partition IS NULL OR o.map_partition = ANY(%s::bigint[]))
"""

TEAM_OVERRIDES_SQL = f"""
    SELECT DISTINCT ON (o.alias_normalized)
        o.override_id,
        o.match_id,
        o.map_partition,
        o.alias_normalized AS raw_name_normalized,
        o.hltv_team_id,
        t.team_name AS canonical_team_name,
        o.reason,
        o.author
    FROM {IDENTITY_SCHEMA}.team_identity_overrides o
    LEFT JOIN {METADATA_SCHEMA}.dim_teams t
        ON t.hltv_team_id = o.hltv_team_id
    WHERE o.is_active = true
      AND o.alias_normalized = ANY(%s)
      AND (o.match_id IS NULL OR o.match_id = %s)
      AND (o.map_partition IS NULL OR o.map_partition = %s)
    ORDER BY
        o.alias_normalized,
        (o.match_id IS NOT NULL) DESC,
        (o.map_partition IS NOT NULL) DESC,
        o.updated_at DESC,
        o.override_id DESC
"""

TEAM_OVERRIDES_BATCH_SQL = f"""
    SELECT
        o.override_id,
        o.match_id,
        o.map_partition,
        o.alias_normalized AS raw_name_normalized,
        o.hltv_team_id,
        t.team_name AS canonical_team_name,
        o.reason,
        o.author,
        o.updated_at
    FROM {IDENTITY_SCHEMA}.team_identity_overrides o
    LEFT JOIN {METADATA_SCHEMA}.dim_teams t
        ON t.hltv_team_id = o.hltv_team_id
    WHERE o.is_active = true
      AND o.alias_normalized = ANY(%s)
      AND (o.match_id IS NULL OR o.match_id = ANY(%s::bigint[]))
      AND (o.map_partition IS NULL OR o.map_partition = ANY(%s::bigint[]))
"""

ACTIVE_DO_NOT_MAP_SQL = f"""
    SELECT
        steam_id_64,
        entity_type,
        reason,
        author,
        hltv_person_id
    FROM {IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE}
    WHERE is_active = true
      AND steam_id_64 = ANY(%s)
"""

UPSERT_DO_NOT_MAP_SQL = f"""
    INSERT INTO {IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE}
        (steam_id_64, hltv_person_id, entity_type, reason, author)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (steam_id_64) DO UPDATE SET
        hltv_person_id = COALESCE(
            EXCLUDED.hltv_person_id, {DO_NOT_MAP_TABLE}.hltv_person_id
        ),
        entity_type = EXCLUDED.entity_type,
        reason = EXCLUDED.reason,
        author = EXCLUDED.author,
        is_active = true
"""

DEACTIVATE_DO_NOT_MAP_SQL = f"""
    UPDATE {IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE}
    SET is_active = false
    WHERE steam_id_64 = %s
      AND is_active = true
    RETURNING steam_id_64
"""

# DQ check: a GLOBAL team override is mis-directed when its
# ``alias_normalized`` equals the normalization of the official ``team_name``
# of a DIFFERENT ``dim_teams`` team (e.g. global 'teamnova' -> 9000002 Team Nova fe
# while dim_teams 9000001 Team Nova is the team whose official name normalizes to
# 'teamnova'). The normalization below mirrors normalization.normalize_alias:
# lowercase, '$' -> 's', strip non-[a-z0-9]. A healthy override either
# targets the team whose own official name matches the alias (excluded by
# ``t.hltv_team_id <> o.hltv_team_id``) or is a rename with no dim_teams
# name that normalizes to the alias (no join row).
# Rebrand overrides are EXCLUDED via the 11-id allowlist below: a renamed
# team legitimately keeps its old name as a valid alias (e.g. 'futacademy'
# -> 13675 ex-FUT Academy), unlike a female/academy SIBLING team which is a
# different team. Single source: gold/tests/gold/dq_team_canonical_name_per_id.sql:39
# (``legit_rename_allowlist``), documented in gold/docs/identity_dq_and_normalizer_rules.md
# (rebrand ALLOWLIST; DON'T-COLLAPSE female-vs-main "Team Nova 9000001 vs Team Nova fe
# 9000002 ... needs a guard, not a merge").
MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL = f"""
    SELECT
        o.override_id,
        o.alias_normalized,
        o.hltv_team_id AS override_hltv_team_id,
        o.reason,
        o.author,
        t.hltv_team_id AS dim_team_hltv_team_id,
        t.team_name AS dim_team_name,
        regexp_replace(
            lower(translate(t.team_name, '$', 's')),
            '[^a-z0-9]',
            '',
            'g'
        ) AS dim_team_name_normalized
    FROM {IDENTITY_SCHEMA}.team_identity_overrides o
    JOIN {METADATA_SCHEMA}.dim_teams t
        ON regexp_replace(
               lower(translate(t.team_name, '$', 's')),
               '[^a-z0-9]',
               '',
               'g'
           ) = o.alias_normalized
       AND t.hltv_team_id <> o.hltv_team_id
    WHERE o.is_active = true
      AND o.match_id IS NULL
      AND o.hltv_team_id NOT IN (
          13355, 13573, 13664, 13675, 13665, 13624,
          10997, 11581, 13719, 13586, 13617
      )
    ORDER BY o.override_id
"""

_IDENTITY_STATUSES_SQL = (
    f"'{STATUS_CONFIRMED}', "
    f"'{STATUS_AUTO_CONFIDENT}', "
    f"'{STATUS_NEEDS_REVIEW}', "
    f"'{STATUS_UNRESOLVED}'"
)

_RUN_STATUSES_SQL = "'running', 'completed', 'failed'"

# Held to the end of the transaction that takes it; every schema setup and dictionary write takes it.
# Lake runs of several date windows, and parser tasks of several maps, may run at once: they would
# deadlock on the players and teams they share.
IDENTITY_WRITE_LOCK_SQL = f"SELECT pg_advisory_xact_lock(hashtext('{IDENTITY_SCHEMA}'));"


def schema_sql() -> tuple[str, ...]:
    """Return ordered, idempotent Postgres DDL for identity resolution."""

    return (
        f"CREATE SCHEMA IF NOT EXISTS {IDENTITY_SCHEMA};",
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.player_steam_identities (
            steam_id_64 TEXT PRIMARY KEY,
            hltv_player_id INTEGER NOT NULL,
            canonical_nickname TEXT,
            confidence NUMERIC(6,4) NOT NULL DEFAULT 0,
            status TEXT NOT NULL CHECK (
                status IN ({_IDENTITY_STATUSES_SQL})
            ),
            source TEXT NOT NULL,
            first_seen_match_id BIGINT,
            first_seen_map_partition BIGINT,
            last_seen_match_id BIGINT,
            last_seen_map_partition BIGINT,
            evidence JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.team_aliases (
            team_alias_id BIGSERIAL PRIMARY KEY,
            alias TEXT NOT NULL,
            alias_normalized TEXT NOT NULL,
            hltv_team_id INTEGER NOT NULL,
            canonical_team_name TEXT,
            confidence NUMERIC(6,4) NOT NULL DEFAULT 0,
            status TEXT NOT NULL CHECK (
                status IN ({_IDENTITY_STATUSES_SQL})
            ),
            source TEXT NOT NULL,
            evidence JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            last_seen_match_id BIGINT,
            last_seen_map_partition BIGINT,
            CONSTRAINT uq_team_aliases_alias_team
                UNIQUE (alias_normalized, hltv_team_id)
        );
        """,
        # Upgrade of a table without the observation columns. Guarded because
        # ALTER TABLE takes an exclusive lock even when there is nothing to add,
        # and every writer runs this DDL.
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = '{IDENTITY_SCHEMA}'
                  AND table_name = 'team_aliases'
                  AND column_name = 'last_seen_match_id'
            ) THEN
                ALTER TABLE {IDENTITY_SCHEMA}.team_aliases
                    ADD COLUMN IF NOT EXISTS last_seen_match_id BIGINT,
                    ADD COLUMN IF NOT EXISTS last_seen_map_partition BIGINT;
            END IF;
        END
        $$;
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.player_identity_overrides (
            override_id BIGSERIAL PRIMARY KEY,
            match_id BIGINT,
            map_partition BIGINT,
            steam_id_64 TEXT NOT NULL,
            hltv_player_id INTEGER NOT NULL,
            reason TEXT,
            author TEXT,
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT ck_player_identity_overrides_scope
                CHECK (match_id IS NOT NULL OR map_partition IS NULL),
            CONSTRAINT uq_player_identity_overrides_scope
                UNIQUE NULLS NOT DISTINCT (match_id, map_partition, steam_id_64)
        );
        """,
        # Databases exist where this table was created before it was part of
        # this DDL: the columns match it, and no statement here alters or
        # indexes it, so running the DDL takes no lock on it.
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE} (
            steam_id_64 VARCHAR(17) PRIMARY KEY,
            hltv_person_id INTEGER,
            entity_type VARCHAR(32) NOT NULL,
            reason TEXT NOT NULL,
            author VARCHAR(64) NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.team_identity_overrides (
            override_id BIGSERIAL PRIMARY KEY,
            match_id BIGINT,
            map_partition BIGINT,
            alias TEXT NOT NULL,
            alias_normalized TEXT NOT NULL,
            hltv_team_id INTEGER NOT NULL,
            reason TEXT,
            author TEXT,
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT ck_team_identity_overrides_scope
                CHECK (match_id IS NOT NULL OR map_partition IS NULL),
            CONSTRAINT uq_team_identity_overrides_scope
                UNIQUE NULLS NOT DISTINCT (match_id, map_partition, alias_normalized)
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.identity_resolution_runs (
            resolution_run_id BIGSERIAL PRIMARY KEY,
            match_id BIGINT NOT NULL,
            map_partition BIGINT,
            source_layer TEXT NOT NULL,
            resolver_version TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ({_RUN_STATUSES_SQL})),
            summary_counts JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at TIMESTAMPTZ,
            CONSTRAINT uq_identity_resolution_runs_source
                UNIQUE NULLS NOT DISTINCT (
                    match_id,
                    map_partition,
                    source_layer,
                    resolver_version
                )
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.identity_resolution_logs (
            log_id BIGSERIAL PRIMARY KEY,
            resolution_run_id BIGINT
                REFERENCES {IDENTITY_SCHEMA}.identity_resolution_runs(resolution_run_id)
                ON DELETE SET NULL,
            match_id BIGINT,
            map_partition BIGINT,
            source_layer TEXT,
            resolver_version TEXT,
            stage TEXT NOT NULL,
            level TEXT NOT NULL CHECK (level IN ({_LOG_LEVELS_SQL})),
            event_type TEXT NOT NULL,
            message TEXT NOT NULL,
            payload JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.player_resolution_evidence (
            resolution_run_id BIGINT NOT NULL
                REFERENCES {IDENTITY_SCHEMA}.identity_resolution_runs(resolution_run_id)
                ON DELETE CASCADE,
            steam_id_64 TEXT NOT NULL,
            hltv_player_id INTEGER,
            hltv_team_id INTEGER,
            canonical_nickname TEXT,
            raw_aliases JSONB NOT NULL DEFAULT '[]'::jsonb,
            score NUMERIC(6,4) NOT NULL DEFAULT 0,
            status TEXT NOT NULL CHECK (
                status IN ({_IDENTITY_STATUSES_SQL})
            ),
            method TEXT NOT NULL,
            candidates JSONB NOT NULL DEFAULT '[]'::jsonb,
            evidence JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (resolution_run_id, steam_id_64)
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {IDENTITY_SCHEMA}.team_resolution_evidence (
            resolution_run_id BIGINT NOT NULL
                REFERENCES {IDENTITY_SCHEMA}.identity_resolution_runs(resolution_run_id)
                ON DELETE CASCADE,
            raw_name TEXT NOT NULL,
            raw_name_normalized TEXT NOT NULL,
            hltv_team_id INTEGER,
            canonical_team_name TEXT,
            score NUMERIC(6,4) NOT NULL DEFAULT 0,
            status TEXT NOT NULL CHECK (
                status IN ({_IDENTITY_STATUSES_SQL})
            ),
            method TEXT NOT NULL,
            candidates JSONB NOT NULL DEFAULT '[]'::jsonb,
            evidence JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (resolution_run_id, raw_name_normalized)
        );
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_player_resolution_evidence_status
            ON {IDENTITY_SCHEMA}.player_resolution_evidence(status);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_team_resolution_evidence_status
            ON {IDENTITY_SCHEMA}.team_resolution_evidence(status);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_player_steam_identities_hltv_player
            ON {IDENTITY_SCHEMA}.player_steam_identities(hltv_player_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_player_steam_identities_promotable_lookup
            ON {IDENTITY_SCHEMA}.player_steam_identities(hltv_player_id, steam_id_64)
            WHERE status IN ('{STATUS_CONFIRMED}', '{STATUS_AUTO_CONFIDENT}');
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_team_aliases_hltv_team
            ON {IDENTITY_SCHEMA}.team_aliases(hltv_team_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_team_aliases_promotable_lookup
            ON {IDENTITY_SCHEMA}.team_aliases(alias_normalized, hltv_team_id)
            WHERE status IN ('{STATUS_CONFIRMED}', '{STATUS_AUTO_CONFIDENT}');
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_player_identity_overrides_lookup
            ON {IDENTITY_SCHEMA}.player_identity_overrides(steam_id_64, match_id, map_partition)
            WHERE is_active = true;
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_player_identity_overrides_scope_active
            ON {IDENTITY_SCHEMA}.player_identity_overrides(match_id, map_partition, steam_id_64)
            INCLUDE (hltv_player_id, updated_at, override_id)
            WHERE is_active = true;
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_team_identity_overrides_lookup
            ON {IDENTITY_SCHEMA}.team_identity_overrides(alias_normalized, match_id, map_partition)
            WHERE is_active = true;
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_team_identity_overrides_scope_active
            ON {IDENTITY_SCHEMA}.team_identity_overrides(match_id, map_partition, alias_normalized)
            INCLUDE (hltv_team_id, updated_at, override_id)
            WHERE is_active = true;
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_identity_resolution_runs_review_lookup
            ON {IDENTITY_SCHEMA}.identity_resolution_runs(match_id, map_partition, source_layer, resolver_version);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_identity_resolution_logs_run
            ON {IDENTITY_SCHEMA}.identity_resolution_logs(resolution_run_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_identity_resolution_logs_match_map
            ON {IDENTITY_SCHEMA}.identity_resolution_logs(match_id, map_partition);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_identity_resolution_logs_created_at
            ON {IDENTITY_SCHEMA}.identity_resolution_logs(created_at DESC);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_identity_resolution_logs_level_event
            ON {IDENTITY_SCHEMA}.identity_resolution_logs(level, event_type);
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_player_resolution_audit AS
        SELECT
            e.resolution_run_id,
            r.match_id,
            r.map_partition,
            r.source_layer,
            r.resolver_version,
            e.steam_id_64,
            e.hltv_player_id,
            e.hltv_team_id,
            e.canonical_nickname,
            e.raw_aliases,
            e.score,
            e.status,
            e.method,
            e.candidates,
            e.evidence,
            e.updated_at
        FROM {IDENTITY_SCHEMA}.player_resolution_evidence e
        JOIN {IDENTITY_SCHEMA}.identity_resolution_runs r
            ON r.resolution_run_id = e.resolution_run_id;
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_team_resolution_audit AS
        SELECT
            e.resolution_run_id,
            r.match_id,
            r.map_partition,
            r.source_layer,
            r.resolver_version,
            e.raw_name,
            e.raw_name_normalized,
            e.hltv_team_id,
            e.canonical_team_name,
            e.score,
            e.status,
            e.method,
            e.candidates,
            e.evidence,
            e.updated_at
        FROM {IDENTITY_SCHEMA}.team_resolution_evidence e
        JOIN {IDENTITY_SCHEMA}.identity_resolution_runs r
            ON r.resolution_run_id = e.resolution_run_id;
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_identity_resolution_logs AS
        SELECT
            l.log_id,
            l.resolution_run_id,
            COALESCE(l.match_id, r.match_id) AS match_id,
            COALESCE(l.map_partition, r.map_partition) AS map_partition,
            COALESCE(l.source_layer, r.source_layer) AS source_layer,
            COALESCE(l.resolver_version, r.resolver_version) AS resolver_version,
            l.stage,
            l.level,
            l.event_type,
            l.message,
            l.payload,
            l.created_at,
            r.status AS run_status
        FROM {IDENTITY_SCHEMA}.identity_resolution_logs l
        LEFT JOIN {IDENTITY_SCHEMA}.identity_resolution_runs r
            ON r.resolution_run_id = l.resolution_run_id;
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_player_resolution_review AS
        SELECT
            *
        FROM {IDENTITY_SCHEMA}.v_player_resolution_audit
        WHERE status IN ('{STATUS_NEEDS_REVIEW}', '{STATUS_UNRESOLVED}');
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_team_resolution_review AS
        SELECT
            *
        FROM {IDENTITY_SCHEMA}.v_team_resolution_audit
        WHERE status IN ('{STATUS_NEEDS_REVIEW}', '{STATUS_UNRESOLVED}');
        """,
        # A stored steam id that a promotable observation gives to another player.
        # The writer flags a newer such observation on the row; an older one leaves
        # the row as it is, so only this view shows it. Read-only.
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_player_identity_conflicts AS
        SELECT
            stored.steam_id_64,
            stored.hltv_player_id AS stored_hltv_player_id,
            stored.canonical_nickname AS stored_canonical_nickname,
            stored.status AS stored_status,
            stored.source AS stored_source,
            stored.last_seen_match_id AS stored_last_seen_match_id,
            stored.last_seen_map_partition AS stored_last_seen_map_partition,
            observed.hltv_player_id AS observed_hltv_player_id,
            observed.canonical_nickname AS observed_canonical_nickname,
            observed.status AS observed_status,
            observed.method AS observed_method,
            observed.score AS observed_score,
            observed.observed_match_id AS match_id,
            observed.observed_map_partition AS map_partition,
            observed.source_layer,
            observed.resolver_version,
            observed.resolution_run_id,
            NOT {replaces_stored_sql(
                "observed.observed", "stored.last_seen", "stored.updated_at"
            )} AS observation_is_older,
            observed.updated_at AS observed_at
        FROM {IDENTITY_SCHEMA}.player_steam_identities stored
        JOIN (
            SELECT
                resolution_run_id,
                match_id AS observed_match_id,
                map_partition AS observed_map_partition,
                source_layer,
                resolver_version,
                steam_id_64,
                hltv_player_id,
                canonical_nickname,
                score,
                status,
                method,
                updated_at
            FROM {IDENTITY_SCHEMA}.v_player_resolution_audit
            WHERE status IN ('{STATUS_CONFIRMED}', '{STATUS_AUTO_CONFIDENT}')
              AND hltv_player_id IS NOT NULL
        ) observed
            ON observed.steam_id_64 = stored.steam_id_64
           AND observed.hltv_player_id <> stored.hltv_player_id;
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_confirmed_player_identities AS
        SELECT
            steam_id_64,
            hltv_player_id,
            canonical_nickname,
            confidence,
            status,
            source,
            first_seen_match_id,
            first_seen_map_partition,
            last_seen_match_id,
            last_seen_map_partition,
            evidence,
            updated_at
        FROM {IDENTITY_SCHEMA}.player_steam_identities
        WHERE status IN ('{STATUS_CONFIRMED}', '{STATUS_AUTO_CONFIDENT}');
        """,
        f"""
        CREATE OR REPLACE VIEW {IDENTITY_SCHEMA}.v_confirmed_team_aliases AS
        SELECT
            team_alias_id,
            alias,
            alias_normalized,
            hltv_team_id,
            canonical_team_name,
            confidence,
            status,
            source,
            evidence,
            updated_at
        FROM {IDENTITY_SCHEMA}.team_aliases
        WHERE status IN ('{STATUS_CONFIRMED}', '{STATUS_AUTO_CONFIDENT}');
        """,
    )
