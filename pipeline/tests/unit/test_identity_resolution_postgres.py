import json
import re
from datetime import date

import pytest

from cs_data_pipeline.identity_resolution import (
    METHOD_COMPLEMENT_INFERRED,
    METHOD_CONFLICT,
    METHOD_KNOWN_STEAM_ID,
    METHOD_MANUAL_OVERRIDE,
    METHOD_NORMALIZED_EXACT,
    METHOD_UNRESOLVED,
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    CandidateEvidence,
    ExpectedPlayer,
    ExpectedTeam,
    IdentityResolutionResult,
    ManualPlayerOverride,
    ManualTeamOverride,
    MatchIdentityContext,
    ObservedPlayer,
    ObservedTeam,
    PlayerResolution,
    PostgresIdentityRepository,
    ROSTER_SOURCE_BRIDGE,
    ROSTER_SOURCE_COMPLETED,
    ROSTER_SOURCE_MAP_PERFORMANCE,
    ROSTER_SOURCE_MATCH_PERFORMANCE,
    TeamResolution,
    schema_sql,
)
from cs_data_pipeline.identity_resolution.postgres_repository import (
    MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL,
)


def test_schema_sql_contains_expected_tables_constraints_and_views():
    sql = "\n".join(schema_sql())

    assert "CREATE SCHEMA IF NOT EXISTS identity_resolution" in sql
    assert "identity_resolution.player_steam_identities" in sql
    assert "steam_id_64 TEXT PRIMARY KEY" in sql
    assert "identity_resolution.team_aliases" in sql
    assert "UNIQUE (alias_normalized, hltv_team_id)" in sql
    assert "identity_resolution.player_identity_overrides" in sql
    assert "UNIQUE NULLS NOT DISTINCT (match_id, map_partition, steam_id_64)" in sql
    assert "identity_resolution.team_identity_overrides" in sql
    assert "UNIQUE NULLS NOT DISTINCT (match_id, map_partition, alias_normalized)" in sql
    assert "identity_resolution.identity_resolution_runs" in sql
    assert "UNIQUE NULLS NOT DISTINCT" in sql
    assert "match_id" in sql
    assert "map_partition" in sql
    assert "source_layer" in sql
    assert "resolver_version" in sql
    assert "identity_resolution.identity_resolution_logs" in sql
    assert "v_identity_resolution_logs" in sql
    assert "idx_identity_resolution_logs_run" in sql
    assert "idx_identity_resolution_logs_match_map" in sql
    assert "idx_identity_resolution_logs_created_at" in sql
    assert "idx_identity_resolution_logs_level_event" in sql
    assert "identity_resolution.player_resolution_evidence" in sql
    assert "PRIMARY KEY (resolution_run_id, steam_id_64)" in sql
    assert "identity_resolution.team_resolution_evidence" in sql
    assert "PRIMARY KEY (resolution_run_id, raw_name_normalized)" in sql
    assert "v_player_resolution_review" in sql
    assert "v_team_resolution_review" in sql
    assert "v_player_resolution_audit" in sql
    assert "v_team_resolution_audit" in sql
    assert "v_confirmed_player_identities" in sql
    assert "v_confirmed_team_aliases" in sql
    assert "v_player_identity_conflicts" in sql
    assert "idx_player_identity_overrides_scope_active" in sql
    assert "idx_team_identity_overrides_scope_active" in sql
    assert "idx_player_steam_identities_promotable_lookup" in sql


def test_schema_sql_is_ordered_with_schema_before_tables_and_views():
    statements = schema_sql()

    assert statements[0].strip().startswith("CREATE SCHEMA")
    first_table_index = _first_statement_index(statements, "CREATE TABLE")
    first_view_index = _first_statement_index(statements, "CREATE OR REPLACE VIEW")
    assert first_table_index > 0
    assert first_view_index > first_table_index


def test_misdirected_global_team_overrides_sql_targets_team_nova_pattern():
    """The DQ query shape must flag active GLOBAL team overrides whose
    alias equals the normalized official dim_teams name of a DIFFERENT team
    (global 'teamnova' -> 9000002 while dim_teams 9000001 Team Nova normalizes to 'teamnova')."""
    sql = MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL

    assert "identity_resolution.team_identity_overrides" in sql
    assert "hltv_metadata_bronze.dim_teams" in sql
    assert "o.is_active = true" in sql
    assert "o.match_id IS NULL" in sql
    assert "o.alias_normalized" in sql
    assert "t.hltv_team_id <> o.hltv_team_id" in sql
    # Normalizer parity: lowercase, '$' -> 's', strip non-[a-z0-9]
    # (mirrors normalization.normalize_alias).
    assert "lower(translate(t.team_name, '$', 's'))" in sql
    assert "regexp_replace" in sql
    assert "'[^a-z0-9]'" in sql
    assert "ORDER BY o.override_id" in sql


def test_misdirected_global_team_overrides_sql_excludes_rebrand_allowlist():
    """Legit REBRAND overrides must NOT be flagged (a renamed
    team keeps its old name as a valid alias, e.g. 'futacademy' -> 13675
    ex-FUT Academy), while the Team Nova pattern (global override, target NOT a
    rebrand, alias = another team's official name) still must be flagged.

    Allowlist single source: gold/tests/gold/dq_team_canonical_name_per_id.sql:39
    (``legit_rename_allowlist``) / gold/docs/identity_dq_and_normalizer_rules.md.
    """
    sql = MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL

    exclusion = re.search(r"o\.hltv_team_id NOT IN \(([^)]*)\)", sql)
    assert exclusion is not None
    excluded_ids = [int(token.strip()) for token in exclusion.group(1).split(",")]
    assert excluded_ids == [
        13355,
        13573,
        13664,
        13675,
        13665,
        13624,
        10997,
        11581,
        13719,
        13586,
        13617,
    ]

    # Excluded direction: rebrand targets are not flagged.
    assert 13675 in excluded_ids  # ex-FUT Academy ('futacademy' override 82)
    assert 10997 in excluded_ids  # Procyon (formerly XABI ALONSO)

    # Flagged direction: Team Nova-pattern targets are NOT in the exclusion, and
    # the flagging conditions still select them.
    assert 9000002 not in excluded_ids  # Team Nova fe override target
    assert 9000001 not in excluded_ids  # main-roster Team Nova whose name matches
    assert "o.is_active = true" in sql
    assert "o.match_id IS NULL" in sql
    assert "t.hltv_team_id <> o.hltv_team_id" in sql


def test_find_misdirected_global_team_overrides_executes_dq_query():
    conn = FakeConnection(
        responses=[
            [
                {
                    "override_id": 11,
                    "alias_normalized": "teamnova",
                    "override_hltv_team_id": 9000002,
                    "reason": "Reviewed team CSV non-null mapping",
                    "author": "analyst",
                    "dim_team_hltv_team_id": 9000001,
                    "dim_team_name": "Team Nova",
                    "dim_team_name_normalized": "teamnova",
                }
            ]
        ]
    )
    repository = PostgresIdentityRepository(conn)

    rows = repository.find_misdirected_global_team_overrides()

    assert len(rows) == 1
    assert rows[0]["alias_normalized"] == "teamnova"
    assert rows[0]["override_hltv_team_id"] == 9000002
    assert rows[0]["dim_team_hltv_team_id"] == 9000001
    assert rows[0]["dim_team_name"] == "Team Nova"
    assert conn.commits == 0
    assert conn.rollbacks == 0


def test_find_misdirected_global_team_overrides_returns_empty_on_no_rows():
    conn = FakeConnection(responses=[[]])
    repository = PostgresIdentityRepository(conn)

    rows = repository.find_misdirected_global_team_overrides()

    assert rows == []
    executed_sql = conn.cursor_obj.executed[0][0]
    assert "team_identity_overrides" in executed_sql
    assert conn.commits == 0


def test_ensure_schema_executes_all_ddl_and_commits():
    conn = FakeConnection()
    repository = PostgresIdentityRepository(conn)

    repository.ensure_schema()

    assert [sql for sql, _params in conn.cursor_obj.executed] == list(schema_sql())
    # Taken before the first statement, so two runs never change the schema at once.
    assert conn.cursor_obj.write_locks == [0]
    assert conn.commits == 1
    assert conn.rollbacks == 0


def test_write_resolution_result_writes_evidence_and_promotes_only_confident_mappings():
    conn = FakeConnection()
    repository = PostgresIdentityRepository(conn)
    result = IdentityResolutionResult(
        player_resolutions=(
            PlayerResolution(
                steam_id_64="76561198990000014",
                hltv_player_id=9000001,
                hltv_team_id=9100009,
                canonical_nickname="707",
                score=1.0,
                status=STATUS_CONFIRMED,
                method=METHOD_KNOWN_STEAM_ID,
                raw_aliases=("707-",),
                candidates=(
                    CandidateEvidence(
                        entity_id=9000001,
                        label="707",
                        score=1.0,
                        method=METHOD_KNOWN_STEAM_ID,
                        details={"steam_id_64": "76561198990000014"},
                    ),
                ),
                evidence={"steam_id_64": "76561198990000014"},
            ),
            PlayerResolution(
                steam_id_64="conflict-steam",
                hltv_player_id=None,
                hltv_team_id=None,
                canonical_nickname=None,
                score=0.91,
                status=STATUS_NEEDS_REVIEW,
                method=METHOD_CONFLICT,
                raw_aliases=("duplicate",),
                candidates=(
                    CandidateEvidence(
                        entity_id=111,
                        label="duplicate",
                        score=0.96,
                        method=METHOD_NORMALIZED_EXACT,
                    ),
                    CandidateEvidence(
                        entity_id=222,
                        label="duplicate",
                        score=0.96,
                        method=METHOD_NORMALIZED_EXACT,
                    ),
                ),
                evidence={"reason": "duplicate_hltv_player_assignment"},
            ),
        ),
        team_resolutions=(
            TeamResolution(
                raw_name="ALPHA GAME",
                hltv_team_id=9100009,
                canonical_name="Alpha.Game",
                score=0.99,
                status=STATUS_AUTO_CONFIDENT,
                method=METHOD_NORMALIZED_EXACT,
                candidates=(
                    CandidateEvidence(
                        entity_id=9100009,
                        label="Alpha.Game",
                        score=0.99,
                        method=METHOD_NORMALIZED_EXACT,
                    ),
                ),
                evidence={"raw_normalized": "alphagame"},
            ),
        ),
        summary_counts={"players_total": 2, "teams_total": 1},
    )

    repository.write_resolution_result(42, result, source="parser_dag")

    executed_sql = [sql for sql, _params in conn.cursor_obj.executed]
    assert _count_sql(executed_sql, "player_resolution_evidence") == 2
    assert _count_sql(executed_sql, "team_resolution_evidence") == 1
    assert _count_sql(executed_sql, "player_steam_identities") == 1
    assert _count_sql(executed_sql, "team_aliases") == 1
    assert conn.commits == 1

    player_evidence_params = conn.cursor_obj.executed[0][1]
    assert player_evidence_params[1] == "76561198990000014"
    assert json.loads(player_evidence_params[5]) == ["707-"]
    assert json.loads(player_evidence_params[9])[0]["entity_id"] == 9000001
    assert json.loads(player_evidence_params[10]) == {
        "steam_id_64": "76561198990000014"
    }

    needs_review_evidence_params = conn.cursor_obj.executed[2][1]
    assert needs_review_evidence_params[1] == "conflict-steam"
    assert needs_review_evidence_params[7] == STATUS_NEEDS_REVIEW
    assert json.loads(needs_review_evidence_params[9])[1]["entity_id"] == 222

    team_alias_params = conn.cursor_obj.executed[-1][1]
    assert team_alias_params[0] == "ALPHA GAME"
    assert team_alias_params[1] == "alphagame"
    assert team_alias_params[2] == 9100009


def test_write_resolution_result_does_not_promote_unresolved_player_identity():
    conn = FakeConnection()
    repository = PostgresIdentityRepository(conn)
    result = IdentityResolutionResult(
        player_resolutions=(
            PlayerResolution(
                steam_id_64="unresolved-steam",
                hltv_player_id=None,
                hltv_team_id=None,
                canonical_nickname=None,
                score=0.0,
                status="unresolved",
                method=METHOD_UNRESOLVED,
                raw_aliases=("unknown",),
                evidence={"reason": "no_unique_player_candidate"},
            ),
        ),
        team_resolutions=(),
        summary_counts={"players_total": 1},
    )

    repository.write_resolution_result(42, result, source="parser_dag")

    executed_sql = [sql for sql, _params in conn.cursor_obj.executed]
    assert _count_sql(executed_sql, "player_resolution_evidence") == 1
    assert _count_sql(executed_sql, "player_steam_identities") == 0


def test_write_resolution_result_promotes_manual_override_player_and_team():
    conn = FakeConnection()
    repository = PostgresIdentityRepository(conn)
    result = IdentityResolutionResult(
        player_resolutions=(
            PlayerResolution(
                steam_id_64="manual-steam",
                hltv_player_id=9000001,
                hltv_team_id=9100009,
                canonical_nickname="707",
                score=1.0,
                status=STATUS_CONFIRMED,
                method=METHOD_MANUAL_OVERRIDE,
                raw_aliases=("707-",),
                candidates=(),
                evidence={"override": {"reason": "manual correction"}},
            ),
        ),
        team_resolutions=(
            TeamResolution(
                raw_name="ALPHA GAME",
                hltv_team_id=9100009,
                canonical_name="Alpha.Game",
                score=1.0,
                status=STATUS_CONFIRMED,
                method=METHOD_MANUAL_OVERRIDE,
                candidates=(),
                evidence={"override": {"reason": "manual team correction"}},
            ),
        ),
        summary_counts={"players_total": 1, "teams_total": 1},
    )

    repository.write_resolution_result(42, result, source="parser_dag")

    executed_sql = [sql for sql, _params in conn.cursor_obj.executed]
    assert _count_sql(executed_sql, "player_steam_identities") == 1
    assert _count_sql(executed_sql, "team_aliases") == 1
    player_identity_params = conn.cursor_obj.executed[1][1]
    team_alias_params = conn.cursor_obj.executed[-1][1]
    assert player_identity_params[4] == STATUS_CONFIRMED
    assert json.loads(player_identity_params[6])["resolution"]["method"] == METHOD_MANUAL_OVERRIDE
    assert team_alias_params[5] == STATUS_CONFIRMED


def test_write_resolution_result_audits_but_does_not_promote_complement_team():
    conn = FakeConnection()
    repository = PostgresIdentityRepository(conn)
    result = IdentityResolutionResult(
        player_resolutions=(),
        team_resolutions=(
            TeamResolution(
                raw_name="NOX-M 33",
                hltv_team_id=9100011,
                canonical_name="NOX-M",
                score=0.92,
                status=STATUS_AUTO_CONFIDENT,
                method=METHOD_COMPLEMENT_INFERRED,
                candidates=(
                    CandidateEvidence(
                        entity_id=9100011,
                        label="NOX-M",
                        score=0.92,
                        method=METHOD_COMPLEMENT_INFERRED,
                        details={"reason": "unique_two_team_complement"},
                    ),
                ),
                evidence={"reason": "unique_two_team_complement"},
            ),
        ),
        summary_counts={
            "teams_total": 1,
            "teams_auto_confident": 1,
            "teams_complement_inferred": 1,
        },
    )

    repository.write_resolution_result(42, result, source="silver_backfill")

    executed_sql = [sql for sql, _params in conn.cursor_obj.executed]
    assert _count_sql(executed_sql, "team_resolution_evidence") == 1
    assert _count_sql(executed_sql, "team_aliases") == 0
    team_evidence_params = conn.cursor_obj.executed[0][1]
    assert team_evidence_params[7] == METHOD_COMPLEMENT_INFERRED
    assert json.loads(team_evidence_params[9])["reason"] == "unique_two_team_complement"
    assert conn.commits == 1


def test_write_run_log_persists_sanitized_operational_payload():
    conn = FakeConnection()
    repository = PostgresIdentityRepository(conn)

    repository.write_run_log(
        resolution_run_id=11,
        match_id=2389331,
        map_partition=1,
        source_layer="silver_backfill",
        resolver_version="v1",
        stage="repository",
        level="debug",
        event_type="test_event",
        message="test log",
        payload={
            "postgres_dsn": "postgresql://user:secret@example/db",
            "rows": list(range(55)),
        },
    )

    executed_sql, params = conn.cursor_obj.executed[0]
    payload = json.loads(params[9])
    assert "identity_resolution.identity_resolution_logs" in executed_sql
    assert params[:9] == (
        11,
        2389331,
        1,
        "silver_backfill",
        "v1",
        "repository",
        "debug",
        "test_event",
        "test log",
    )
    assert payload["postgres_dsn"] == "<redacted>"
    assert len(payload["rows"]) == 51
    assert payload["rows"][-1] == "<truncated 5 items>"
    assert conn.commits == 1


def test_load_match_context_builds_expected_teams_players_and_steam_mappings():
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2389331,
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                }
            ],
            [
                {
                    "hltv_team_id": 9100009,
                    "match_date": None,
                    "hltv_player_id": 9000001,
                    "canonical_nickname": "707",
                },
                {
                    "hltv_team_id": 9100006,
                    "match_date": None,
                    "hltv_player_id": 9000003,
                    "canonical_nickname": "Kr4nix",
                },
            ],
            [
                {
                    "steam_id_64": "76561198990000014",
                    "hltv_player_id": 9000001,
                }
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_context(match_id=2389331, map_partition=1)

    assert context.match_id == 2389331
    assert context.map_partition == 1
    assert [team.hltv_team_id for team in context.expected_teams] == [9100009, 9100006]
    assert [team.side for team in context.expected_teams] == ["team1", "team2"]
    assert [player.hltv_player_id for player in context.expected_players] == [
        9000003,
        9000001,
    ]
    assert context.known_steam_mappings == {"76561198990000014": 9000001}

    executed = conn.cursor_obj.executed
    assert "dim_matches" in executed[0][0]
    assert executed[0][1] == ([2389331],)
    assert "bridge_team_players" in executed[1][0]
    assert executed[1][1] == ([9100006, 9100009], [None, None])
    assert "player_steam_identities" in executed[2][0]
    assert executed[2][1] == (STATUS_CONFIRMED, STATUS_AUTO_CONFIDENT, [9000001, 9000003])


def test_load_match_context_prefers_complete_map_performance_roster():
    map_rows = _map_performance_rows(match_key=9001, map_order=1, map_name="Mirage")
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2389331,
                    "match_key": 9001,
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                }
            ],
            map_rows,
            [
                {
                    "steam_id_64": "known-steam",
                    "hltv_player_id": map_rows[0]["player_hltv_id"],
                }
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_context(
        match_id=2389331, map_partition=1, map_name="mirage"
    )

    assert context.match_key == 9001
    assert context.roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert context.roster_evidence["selected_source"] == ROSTER_SOURCE_MAP_PERFORMANCE
    assert context.roster_evidence["expected_players"] == 10
    assert context.roster_evidence["expected_teams"] == 2
    assert context.roster_evidence["map_performance"]["is_complete"] is True
    assert len(context.expected_players) == 10
    first = next(p for p in context.expected_players if p.hltv_player_id == 21000)
    assert first.roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert first.map_stats_id == 5000
    assert first.source_team_name == "ALPHA GAME"
    assert context.known_steam_mappings == {
        "known-steam": map_rows[0]["player_hltv_id"]
    }

    executed = conn.cursor_obj.executed
    assert "dim_matches" in executed[0][0]
    assert "player_map_performances" in executed[1][0]
    assert executed[1][1] == ([9001],)
    assert "bridge_team_players" not in "\n".join(sql for sql, _params in executed)
    assert "player_steam_identities" in executed[2][0]
    assert executed[2][1] == (
        STATUS_CONFIRMED,
        STATUS_AUTO_CONFIDENT,
        [row["player_hltv_id"] for row in map_rows],
    )


def test_load_match_context_completes_incomplete_map_roster_from_bridge_as_of_date():
    incomplete_map_rows = _map_performance_rows(match_key=9001, map_order=1)[:8]
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2389331,
                    "match_key": 9001,
                    "match_date": date(2026, 1, 20),
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                }
            ],
            incomplete_map_rows,
            [
                {
                    "hltv_team_id": 9100006,
                    "match_date": date(2026, 1, 20),
                    "hltv_player_id": 9000003,
                    "canonical_nickname": "Kr4nix",
                },
            ],
            [],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_context(match_id=2389331, map_partition=1)

    assert context.roster_source == ROSTER_SOURCE_COMPLETED
    by_team = {}
    for player in context.expected_players:
        by_team.setdefault(player.hltv_team_id, set()).add(player.hltv_player_id)
    assert by_team[9100009] == set(range(21000, 21005))
    assert by_team[9100006] == {21005, 21006, 21007, 9000003}
    assert {
        p.hltv_player_id: p.roster_source for p in context.expected_players
    }[9000003] == ROSTER_SOURCE_BRIDGE
    assert context.roster_evidence["fallback_reason"] == (
        "incomplete_map_performance_roster"
    )
    assert context.roster_evidence["map_performance"]["distinct_players"] == 8
    assert context.roster_evidence["roster_as_of"] == "2026-01-20"
    assert context.roster_evidence["completed_from"]["9100006"]["bridge_team_players"] == 1

    executed = conn.cursor_obj.executed
    assert "player_map_performances" in executed[1][0]
    assert "bridge_team_players" in executed[2][0]
    # only the short team is looked up in the bridge, as of the match date
    assert executed[2][1] == ([9100006], [date(2026, 1, 20)])


def test_load_match_context_without_map_partition_keeps_bridge_roster_path():
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2389331,
                    "match_key": 9001,
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                }
            ],
            [
                {
                    "hltv_team_id": 9100009,
                    "hltv_player_id": 9000001,
                    "canonical_nickname": "707",
                }
            ],
            [],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_context(match_id=2389331, map_partition=None)

    assert context.roster_source == ROSTER_SOURCE_BRIDGE
    assert [player.hltv_player_id for player in context.expected_players] == [9000001]
    executed_sql = "\n".join(sql for sql, _params in conn.cursor_obj.executed)
    assert "player_map_performances" not in executed_sql
    assert "bridge_team_players" in executed_sql


def test_load_match_contexts_batches_map_rosters_bridge_fallback_and_known_mappings():
    map_rows = [
        {**row, "match_key": 9001, "map_order": 1, "map_name": "Mirage"}
        for row in _map_performance_rows()
    ]
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2389331,
                    "match_key": 9001,
                    "match_date": date(2026, 2, 3),
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                },
                {
                    "hltv_match_id": 2389332,
                    "match_key": None,
                    "match_date": date(2026, 2, 4),
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                },
            ],
            map_rows,
            [
                {
                    "hltv_team_id": 9100009,
                    "match_date": date(2026, 2, 4),
                    "hltv_player_id": 9000001,
                    "canonical_nickname": "707",
                },
                {
                    "hltv_team_id": 9100006,
                    "match_date": date(2026, 2, 4),
                    "hltv_player_id": 9000003,
                    "canonical_nickname": "Kr4nix",
                },
            ],
            [
                {"steam_id_64": "map-known", "hltv_player_id": 21000},
                {"steam_id_64": "bridge-known", "hltv_player_id": 9000001},
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    contexts = repository.load_match_contexts(
        [(2389331, 1), (2389331, 2), (2389332, 1)],
        map_names={(2389331, 1): "mirage", (2389331, 2): "inferno"},
    )

    assert contexts[(2389331, 1)].roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert contexts[(2389331, 1)].known_steam_mappings == {"map-known": 21000}
    # map 2 is not among the HLTV maps of the match: the team's other maps
    # of the same match come before the bridge
    other_maps = contexts[(2389331, 2)]
    assert other_maps.roster_source == ROSTER_SOURCE_MATCH_PERFORMANCE
    assert other_maps.roster_evidence["fallback_reason"] == (
        "map_name_not_in_match_performances"
    )
    assert len(other_maps.expected_players) == 10
    # no match key: bridge roster as of the match date
    bridge = contexts[(2389332, 1)]
    assert bridge.roster_source == ROSTER_SOURCE_BRIDGE
    assert bridge.roster_evidence["fallback_reason"] == "missing_match_key"
    assert bridge.known_steam_mappings == {"bridge-known": 9000001}

    executed = conn.cursor_obj.executed
    assert len(executed) == 4
    assert "dim_matches" in executed[0][0]
    assert executed[0][1] == ([2389331, 2389332],)
    assert "player_map_performances" in executed[1][0]
    assert executed[1][1] == ([9001],)
    assert "bridge_team_players" in executed[2][0]
    assert executed[2][1] == ([9100006, 9100009], [date(2026, 2, 4), date(2026, 2, 4)])


def test_load_match_contexts_isolates_multiple_matches_with_same_map_partition():
    match1_rows = _map_performance_rows(
        team1_id=11,
        team2_id=12,
        team1_name="Alpha",
        team2_name="Beta",
        player_start=11000,
        match_key=9001,
        map_order=1,
    )
    match2_rows = _map_performance_rows(
        team1_id=21,
        team2_id=22,
        team1_name="Gamma",
        team2_name="Delta",
        player_start=21000,
        match_key=9002,
        map_order=1,
    )
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2390001,
                    "match_key": 9001,
                    "team1_hltv_id": 11,
                    "team1_name": "Alpha",
                    "team2_hltv_id": 12,
                    "team2_name": "Beta",
                },
                {
                    "hltv_match_id": 2390002,
                    "match_key": 9002,
                    "team1_hltv_id": 21,
                    "team1_name": "Gamma",
                    "team2_hltv_id": 22,
                    "team2_name": "Delta",
                },
            ],
            match1_rows + match2_rows,
            [
                {"steam_id_64": "match1-steam", "hltv_player_id": 11000},
                {"steam_id_64": "match2-steam", "hltv_player_id": 21000},
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    contexts = repository.load_match_contexts([(2390001, 1), (2390002, 1)])

    match1 = contexts[(2390001, 1)]
    match2 = contexts[(2390002, 1)]
    assert match1.roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert match2.roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert {player.hltv_player_id for player in match1.expected_players} == set(
        range(11000, 11010)
    )
    assert {player.hltv_player_id for player in match2.expected_players} == set(
        range(21000, 21010)
    )
    assert match1.known_steam_mappings == {"match1-steam": 11000}
    assert match2.known_steam_mappings == {"match2-steam": 21000}
    assert [team.hltv_team_id for team in match1.expected_teams] == [11, 12]
    assert [team.hltv_team_id for team in match2.expected_teams] == [21, 22]

    executed = conn.cursor_obj.executed
    assert executed[1][1] == ([9001, 9002],)
    assert "bridge_team_players" not in "\n".join(sql for sql, _params in executed)


def test_load_match_contexts_missing_match_key_falls_back_to_bridge():
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2390001,
                    "match_key": None,
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                }
            ],
            [
                {
                    "hltv_team_id": 9100009,
                    "hltv_player_id": 9000001,
                    "canonical_nickname": "707",
                }
            ],
            [{"steam_id_64": "bridge-known", "hltv_player_id": 9000001}],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    contexts = repository.load_match_contexts([(2390001, 1)])
    context = contexts[(2390001, 1)]

    assert context.roster_source == ROSTER_SOURCE_BRIDGE
    assert context.roster_evidence["fallback_reason"] == "missing_match_key"
    assert [player.hltv_player_id for player in context.expected_players] == [9000001]
    assert context.known_steam_mappings == {"bridge-known": 9000001}
    executed_sql = "\n".join(sql for sql, _params in conn.cursor_obj.executed)
    assert "player_map_performances" not in executed_sql
    assert "bridge_team_players" in executed_sql


def test_load_match_contexts_incomplete_map_performance_is_per_map_only():
    map1_rows = _map_performance_rows(match_key=9001, map_order=1)
    map2_rows = _map_performance_rows(
        player_start=22000,
        match_key=9001,
        map_order=2,
    )[:8]
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2390001,
                    "match_key": 9001,
                    "team1_hltv_id": 9100009,
                    "team1_name": "Alpha.Game",
                    "team2_hltv_id": 9100006,
                    "team2_name": "Vanguard",
                }
            ],
            map1_rows + map2_rows,
            [{"steam_id_64": "map-known", "hltv_player_id": 21000}],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    contexts = repository.load_match_contexts([(2390001, 1), (2390001, 2)])

    map1 = contexts[(2390001, 1)]
    map2 = contexts[(2390001, 2)]
    assert map1.roster_source == ROSTER_SOURCE_MAP_PERFORMANCE
    assert len(map1.expected_players) == 10
    assert map1.known_steam_mappings == {"map-known": 21000}
    # map 2: team 9100009 is whole (5), team 9100006 has 3 and is completed from its
    # other map (5 more) without touching the bridge
    assert map2.roster_source == ROSTER_SOURCE_COMPLETED
    assert map2.roster_evidence["fallback_reason"] == (
        "incomplete_map_performance_roster"
    )
    assert map2.roster_evidence["map_performance"]["distinct_players"] == 8
    assert {
        p.hltv_player_id for p in map2.expected_players if p.hltv_team_id == 9100006
    } == {22005, 22006, 22007, 21005, 21006, 21007, 21008, 21009}
    executed_sql = " ".join(sql for sql, _params in conn.cursor_obj.executed)
    assert "bridge_team_players" not in executed_sql


def test_load_match_contexts_preserves_dim_match_team_slots():
    conn = FakeConnection(
        responses=[
            [
                {
                    "hltv_match_id": 2390001,
                    "match_key": 9001,
                    "team1_hltv_id": 9100006,
                    "team1_name": "Vanguard",
                    "team2_hltv_id": 9100009,
                    "team2_name": "Alpha.Game",
                }
            ],
            _map_performance_rows(
                team1_id=9100009,
                team2_id=9100006,
                team1_name="ALPHA GAME",
                team2_name="Team Vanguard",
                match_key=9001,
                map_order=1,
            ),
            [],
        ]
    )
    repository = PostgresIdentityRepository(conn)

    context = repository.load_match_contexts([(2390001, 1)])[(2390001, 1)]

    assert [(team.hltv_team_id, team.side, team.team_slot) for team in context.expected_teams] == [
        (9100006, "team1", "team1"),
        (9100009, "team2", "team2"),
    ]
    assert {player.hltv_team_id for player in context.expected_players} == {
        9100009,
        9100006,
    }
    assert context.roster_source == ROSTER_SOURCE_MAP_PERFORMANCE


def test_load_manual_overrides_uses_observed_keys_and_expected_metadata():
    conn = FakeConnection(
        responses=[
            [
                {
                    "override_id": 7,
                    "match_id": 2389331,
                    "map_partition": 1,
                    "steam_id_64": "manual-steam",
                    "hltv_player_id": 9000001,
                    "canonical_nickname": "fallback",
                    "reason": "player fix",
                    "author": "analyst",
                }
            ],
            [
                {
                    "override_id": 8,
                    "match_id": None,
                    "map_partition": None,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 9100009,
                    "canonical_team_name": "fallback team",
                    "reason": "team fix",
                    "author": "analyst",
                }
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)
    context = MatchIdentityContext(
        match_id=2389331,
        map_partition=1,
        expected_teams=(ExpectedTeam(9100009, "Alpha.Game"),),
        expected_players=(ExpectedPlayer(9000001, "707", 9100009),),
    )

    player_overrides, team_overrides = repository.load_manual_overrides(
        context,
        observed_players=(ObservedPlayer("manual-steam", aliases=("707-",)),),
        observed_teams=(ObservedTeam("ALPHA GAME"),),
    )

    assert player_overrides == {
        "manual-steam": ManualPlayerOverride(
            steam_id_64="manual-steam",
            hltv_player_id=9000001,
            canonical_nickname="707",
            hltv_team_id=9100009,
            reason="player fix",
            author="analyst",
            match_id=2389331,
            map_partition=1,
            override_id=7,
        )
    }
    assert team_overrides == {
        "alphagame": ManualTeamOverride(
            raw_name_normalized="alphagame",
            hltv_team_id=9100009,
            canonical_team_name="Alpha.Game",
            reason="team fix",
            author="analyst",
            override_id=8,
        )
    }
    executed = conn.cursor_obj.executed
    assert "player_identity_overrides" in executed[0][0]
    assert "is_active = true" in executed[0][0]
    assert executed[0][1] == (["manual-steam"], 2389331, 1)
    assert "team_identity_overrides" in executed[1][0]
    assert executed[1][1] == (["alphagame"], 2389331, 1)


def test_load_manual_overrides_many_preserves_map_match_global_precedence():
    conn = FakeConnection(
        responses=[
            [
                {
                    "override_id": 1,
                    "match_id": None,
                    "map_partition": None,
                    "steam_id_64": "manual-steam",
                    "hltv_player_id": 1001,
                    "canonical_nickname": "global",
                },
                {
                    "override_id": 2,
                    "match_id": 2389331,
                    "map_partition": None,
                    "steam_id_64": "manual-steam",
                    "hltv_player_id": 1002,
                    "canonical_nickname": "match",
                },
                {
                    "override_id": 3,
                    "match_id": 2389331,
                    "map_partition": 2,
                    "steam_id_64": "manual-steam",
                    "hltv_player_id": 1003,
                    "canonical_nickname": "map",
                },
            ],
            [
                {
                    "override_id": 4,
                    "match_id": None,
                    "map_partition": None,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 2001,
                    "canonical_team_name": "global team",
                },
                {
                    "override_id": 5,
                    "match_id": 2389331,
                    "map_partition": 2,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 2002,
                    "canonical_team_name": "map team",
                },
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)
    requests = {}
    for map_partition in (1, 2):
        context = MatchIdentityContext(
            match_id=2389331,
            map_partition=map_partition,
            expected_teams=(ExpectedTeam(2002, "Map Team"),),
            expected_players=(ExpectedPlayer(1003, "map-player", 2002),),
        )
        requests[(2389331, map_partition)] = (
            context,
            (ObservedPlayer("manual-steam"),),
            (ObservedTeam("ALPHA GAME"),),
        )

    overrides = repository.load_manual_overrides_many(requests)

    assert overrides[(2389331, 1)][0]["manual-steam"].hltv_player_id == 1002
    assert overrides[(2389331, 2)][0]["manual-steam"].hltv_player_id == 1003
    assert overrides[(2389331, 1)][1]["alphagame"].hltv_team_id == 2001
    assert overrides[(2389331, 2)][1]["alphagame"].hltv_team_id == 2002


def test_load_manual_overrides_many_does_not_leak_same_steam_id_between_matches():
    conn = FakeConnection(
        responses=[
            [
                {
                    "override_id": 1,
                    "match_id": None,
                    "map_partition": None,
                    "steam_id_64": "same-steam",
                    "hltv_player_id": 1000,
                    "canonical_nickname": "global",
                    "updated_at": "2026-01-01T00:00:00Z",
                },
                {
                    "override_id": 2,
                    "match_id": 2390001,
                    "map_partition": 1,
                    "steam_id_64": "same-steam",
                    "hltv_player_id": 1001,
                    "canonical_nickname": "match-one",
                    "updated_at": "2026-01-02T00:00:00Z",
                },
                {
                    "override_id": 3,
                    "match_id": 2390002,
                    "map_partition": 1,
                    "steam_id_64": "same-steam",
                    "hltv_player_id": 2001,
                    "canonical_nickname": "match-two",
                    "updated_at": "2026-01-03T00:00:00Z",
                },
                {
                    "override_id": 4,
                    "match_id": 2390003,
                    "map_partition": 1,
                    "steam_id_64": "same-steam",
                    "hltv_player_id": 3001,
                    "canonical_nickname": "wrong-match",
                    "updated_at": "2026-01-04T00:00:00Z",
                },
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)
    requests = {
        (2390001, 1): (
            MatchIdentityContext(
                match_id=2390001,
                map_partition=1,
                expected_teams=(ExpectedTeam(10, "One"),),
                expected_players=(ExpectedPlayer(1001, "match-one", 10),),
            ),
            (ObservedPlayer("same-steam"),),
            (),
        ),
        (2390002, 1): (
            MatchIdentityContext(
                match_id=2390002,
                map_partition=1,
                expected_teams=(ExpectedTeam(20, "Two"),),
                expected_players=(ExpectedPlayer(2001, "match-two", 20),),
            ),
            (ObservedPlayer("same-steam"),),
            (),
        ),
    }

    overrides = repository.load_manual_overrides_many(requests)

    assert overrides[(2390001, 1)][0]["same-steam"].hltv_player_id == 1001
    assert overrides[(2390001, 1)][0]["same-steam"].canonical_nickname == "match-one"
    assert overrides[(2390002, 1)][0]["same-steam"].hltv_player_id == 2001
    assert overrides[(2390002, 1)][0]["same-steam"].canonical_nickname == "match-two"


def test_load_manual_overrides_many_does_not_leak_team_alias_between_matches():
    conn = FakeConnection(
        responses=[
            [
                {
                    "override_id": 1,
                    "match_id": None,
                    "map_partition": None,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 1000,
                    "canonical_team_name": "Global AG",
                    "updated_at": "2026-01-01T00:00:00Z",
                },
                {
                    "override_id": 2,
                    "match_id": 2390001,
                    "map_partition": 1,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 1001,
                    "canonical_team_name": "Match One AG",
                    "updated_at": "2026-01-02T00:00:00Z",
                },
                {
                    "override_id": 3,
                    "match_id": 2390002,
                    "map_partition": 1,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 2001,
                    "canonical_team_name": "Match Two AG",
                    "updated_at": "2026-01-03T00:00:00Z",
                },
                {
                    "override_id": 4,
                    "match_id": 2390003,
                    "map_partition": 1,
                    "raw_name_normalized": "alphagame",
                    "hltv_team_id": 3001,
                    "canonical_team_name": "Wrong Match AG",
                    "updated_at": "2026-01-04T00:00:00Z",
                },
            ],
        ]
    )
    repository = PostgresIdentityRepository(conn)
    requests = {
        (2390001, 1): (
            MatchIdentityContext(
                match_id=2390001,
                map_partition=1,
                expected_teams=(ExpectedTeam(1001, "Match One AG"),),
                expected_players=(),
            ),
            (),
            (ObservedTeam("ALPHA GAME"),),
        ),
        (2390002, 1): (
            MatchIdentityContext(
                match_id=2390002,
                map_partition=1,
                expected_teams=(ExpectedTeam(2001, "Match Two AG"),),
                expected_players=(),
            ),
            (),
            (ObservedTeam("ALPHA GAME"),),
        ),
    }

    overrides = repository.load_manual_overrides_many(requests)

    assert overrides[(2390001, 1)][1]["alphagame"].hltv_team_id == 1001
    assert overrides[(2390001, 1)][1]["alphagame"].canonical_team_name == "Match One AG"
    assert overrides[(2390002, 1)][1]["alphagame"].hltv_team_id == 2001
    assert overrides[(2390002, 1)][1]["alphagame"].canonical_team_name == "Match Two AG"


def test_run_and_persist_uses_public_helpers_with_per_call_commits_and_expected_log_sequence():
    """Phase 0 (0.4): characterization for the SINGLE-map ``run_and_persist``
    path (postgres.py:1146), which is NOT covered by the ``run_and_persist_many``
    tests above.

    Unlike ``run_and_persist_many`` (which shares one cursor/connection context and
    commits ONCE for the whole batch), ``run_and_persist`` calls the PUBLIC
    ``start_run`` / ``write_run_log`` x5 / ``write_resolution_result`` / ``finish_run``
    methods directly -- each of which opens its own cursor block and calls
    ``conn.commit()`` independently. With a non-callable (already-open) connection,
    that means EIGHT separate commits for a single map, not one. This is pinned as
    current behavior (not necessarily desirable), verified against the real
    IdentityResolver + FakeConnection/FakeCursor before writing these assertions.
    """
    conn = FakeConnection(responses=[[], [{"resolution_run_id": 77}]])
    repository = PostgresIdentityRepository(conn)
    context = MatchIdentityContext(
        match_id=2389331,
        map_partition=1,
        expected_teams=(ExpectedTeam(9100009, "Alpha.Game"),),
        expected_players=(ExpectedPlayer(9000001, "707", 9100009),),
        known_steam_mappings={"76561198990000014": 9000001},
    )

    result = repository.run_and_persist(
        context,
        (ObservedPlayer("76561198990000014", aliases=("707",)),),
        (),
        source_layer="silver_backfill",
        resolver_version="v1",
    )

    assert result.player_resolutions[0].steam_id_64 == "76561198990000014"
    assert result.player_resolutions[0].method == METHOD_KNOWN_STEAM_ID

    # 8 independent commits: start_run(1) + write_run_log x5(5) + write_resolution_result(1)
    # + finish_run(1) -- NOT the single-commit-per-batch behavior of run_and_persist_many.
    assert conn.commits == 8
    assert conn.rollbacks == 0

    logs = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.identity_resolution_logs",
    )
    assert [(params[5], params[7]) for params in logs] == [
        ("context", "context_loaded"),
        ("overrides", "overrides_loaded"),
        ("resolve", "resolution_completed"),
        ("persist", "evidence_persisted"),
        ("run", "run_completed"),
    ]
    # resolution_run_id / match_id / map_partition / source_layer / resolver_version /
    # level are constant across all 5 write_run_log calls for this single-map run.
    for params in logs:
        assert params[:5] == (77, 2389331, 1, "silver_backfill", "v1")
        assert params[6] == "info"


def test_run_and_persist_many_uses_one_commit_for_multiple_maps():
    conn = FakeConnection(
        responses=_run_and_persist_many_responses(
            (11, 12),
            empty_executes_per_map=8,
            override_query_count=1,
        )
    )
    repository = PostgresIdentityRepository(conn)
    context = MatchIdentityContext(
        match_id=2389331,
        map_partition=1,
        expected_teams=(ExpectedTeam(9100009, "Alpha.Game"),),
        expected_players=(ExpectedPlayer(9000001, "707", 9100009),),
        known_steam_mappings={"76561198990000014": 9000001},
    )
    requests = {
        (2389331, 1): (
            context,
            (ObservedPlayer("76561198990000014", aliases=("707",)),),
            (),
        ),
        (2389331, 2): (
            MatchIdentityContext(
                match_id=2389331,
                map_partition=2,
                expected_teams=context.expected_teams,
                expected_players=context.expected_players,
                known_steam_mappings=context.known_steam_mappings,
            ),
            (ObservedPlayer("76561198990000014", aliases=("707",)),),
            (),
        ),
    }

    results = repository.run_and_persist_many(
        requests,
        source_layer="silver_backfill",
        resolver_version="v1",
    )

    assert set(results) == {(2389331, 1), (2389331, 2)}
    assert conn.commits == 1
    executed_sql = [sql for sql, _params in conn.cursor_obj.executed]
    # One lock for the one transaction, taken before its first write.
    first_write = next(i for i, sql in enumerate(executed_sql) if "INSERT INTO" in sql)
    assert conn.cursor_obj.write_locks == [first_write]
    assert (
        _count_sql(
            executed_sql,
            "INSERT INTO identity_resolution.identity_resolution_runs",
        )
        == 2
    )
    assert (
        _count_sql(
            executed_sql,
            "UPDATE identity_resolution.identity_resolution_runs",
        )
        == 2
    )


def test_run_and_persist_many_writes_distinct_evidence_per_map():
    conn = FakeConnection(
        responses=_run_and_persist_many_responses(
            (101, 102),
            empty_executes_per_map=10,
            override_query_count=2,
        )
    )
    repository = PostgresIdentityRepository(conn)
    expected_teams = (
        ExpectedTeam(10, "Alpha Clan"),
        ExpectedTeam(20, "Beta Clan"),
    )
    requests = {
        (2390001, 1): (
            MatchIdentityContext(
                match_id=2390001,
                map_partition=1,
                expected_teams=expected_teams,
                expected_players=(ExpectedPlayer(1001, "Alpha", 10),),
                known_steam_mappings={"steam-alpha": 1001},
            ),
            (ObservedPlayer("steam-alpha", aliases=("Alpha-",), clan_names=("Alpha Clan",)),),
            (ObservedTeam("Alpha Clan"),),
        ),
        (2390001, 2): (
            MatchIdentityContext(
                match_id=2390001,
                map_partition=2,
                expected_teams=expected_teams,
                expected_players=(ExpectedPlayer(2001, "Beta", 20),),
            ),
            (ObservedPlayer("steam-beta", aliases=("Beta",), clan_names=("Beta Clan",)),),
            (ObservedTeam("Beta Clan"),),
        ),
    }

    results = repository.run_and_persist_many(
        requests,
        source_layer="silver_backfill",
        resolver_version="v1",
    )

    assert set(results) == {(2390001, 1), (2390001, 2)}
    assert conn.commits == 1
    player_evidence = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.player_resolution_evidence",
    )
    team_evidence = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.team_resolution_evidence",
    )
    player_promotions = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.player_steam_identities",
    )
    team_promotions = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.team_aliases",
    )

    assert [(params[0], params[1], params[2], params[7], params[8]) for params in player_evidence] == [
        (101, "steam-alpha", 1001, STATUS_CONFIRMED, METHOD_KNOWN_STEAM_ID),
        (102, "steam-beta", 2001, STATUS_AUTO_CONFIDENT, METHOD_NORMALIZED_EXACT),
    ]
    assert [(params[0], params[1], params[3], params[6], params[7]) for params in team_evidence] == [
        (101, "Alpha Clan", 10, STATUS_AUTO_CONFIDENT, METHOD_NORMALIZED_EXACT),
        (102, "Beta Clan", 20, STATUS_AUTO_CONFIDENT, METHOD_NORMALIZED_EXACT),
    ]
    assert [(params[0], params[1], params[4], params[5], params[7]) for params in player_promotions] == [
        ("steam-alpha", 1001, STATUS_CONFIRMED, "silver_backfill", 101),
        ("steam-beta", 2001, STATUS_AUTO_CONFIDENT, "silver_backfill", 102),
    ]
    assert [(params[0], params[1], params[2], params[5], params[6]) for params in team_promotions] == [
        ("Alpha Clan", "alphaclan", 10, STATUS_AUTO_CONFIDENT, "silver_backfill"),
        ("Beta Clan", "betaclan", 20, STATUS_AUTO_CONFIDENT, "silver_backfill"),
    ]
    assert json.loads(player_promotions[0][6])["resolution_run_id"] == 101
    assert json.loads(player_promotions[1][6])["resolution_run_id"] == 102
    logs = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.identity_resolution_logs",
    )
    assert [(params[0], params[5], params[7]) for params in logs] == [
        (101, "context", "context_loaded"),
        (101, "overrides", "overrides_loaded"),
        (101, "resolve", "resolution_completed"),
        (101, "persist", "evidence_persisted"),
        (101, "run", "run_completed"),
        (102, "context", "context_loaded"),
        (102, "overrides", "overrides_loaded"),
        (102, "resolve", "resolution_completed"),
        (102, "persist", "evidence_persisted"),
        (102, "run", "run_completed"),
    ]
    context_payload = json.loads(logs[0][9])
    override_payload = json.loads(logs[1][9])
    resolution_payload = json.loads(logs[2][9])
    persist_payload = json.loads(logs[3][9])
    assert context_payload["roster_source"] is None
    assert context_payload["observed_players_with_clan_context"] == 1
    assert override_payload["player_overrides"] == 0
    assert resolution_payload["player_methods"] == {METHOD_KNOWN_STEAM_ID: 1}
    assert persist_payload["player_dictionary_promotions"] == 1


def test_run_and_persist_many_context_log_includes_roster_fallback_reason():
    conn = FakeConnection(
        responses=_run_and_persist_many_responses(
            (303,),
            empty_executes_per_map=8,
            override_query_count=1,
        )
    )
    repository = PostgresIdentityRepository(conn)
    context = MatchIdentityContext(
        match_id=2389331,
        map_partition=1,
        expected_teams=(ExpectedTeam(9100009, "Alpha.Game"),),
        expected_players=(ExpectedPlayer(9000001, "707", 9100009),),
        known_steam_mappings={"76561198990000014": 9000001},
        roster_source=ROSTER_SOURCE_BRIDGE,
        roster_evidence={
            "selected_source": ROSTER_SOURCE_BRIDGE,
            "fallback_reason": "missing_match_key",
            "expected_players": 1,
            "expected_teams": 1,
        },
    )

    repository.run_and_persist_many(
        {
            (2389331, 1): (
                context,
                (ObservedPlayer("76561198990000014", aliases=("707",)),),
                (),
            )
        },
        source_layer="silver_backfill",
        resolver_version="v1",
    )

    logs = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.identity_resolution_logs",
    )
    context_payload = json.loads(logs[0][9])
    assert logs[0][7] == "context_loaded"
    assert context_payload["roster_source"] == ROSTER_SOURCE_BRIDGE
    assert context_payload["roster_evidence"]["fallback_reason"] == "missing_match_key"


def test_run_and_persist_many_writes_sanitized_failure_log_best_effort():
    conn = FailingConnection(
        responses=[
            [],
            [{"resolution_run_id": 77}],
            [],
            [],
            [],
            [],
        ],
        fail_pattern="INSERT INTO identity_resolution.player_resolution_evidence",
        error_message="write failed for postgresql://user:password@example/db",
    )
    repository = PostgresIdentityRepository(conn)
    context = MatchIdentityContext(
        match_id=2389331,
        map_partition=1,
        expected_teams=(ExpectedTeam(9100009, "Alpha.Game"),),
        expected_players=(ExpectedPlayer(9000001, "707", 9100009),),
        known_steam_mappings={"76561198990000014": 9000001},
    )

    with pytest.raises(RuntimeError, match="write failed"):
        repository.run_and_persist_many(
            {
                (2389331, 1): (
                    context,
                    (ObservedPlayer("76561198990000014", aliases=("707",)),),
                    (),
                )
            },
            source_layer="silver_backfill",
            resolver_version="v1",
        )

    assert conn.rollbacks == 1
    assert conn.commits == 1
    logs = _executed_params_containing(
        conn.cursor_obj.executed,
        "INSERT INTO identity_resolution.identity_resolution_logs",
    )
    failure_log = logs[-1]
    assert failure_log[6:9] == ("error", "identity_resolution_failed", "Identity resolution failed")
    assert json.loads(failure_log[9])["message"] == "<redacted connection string>"


def _first_statement_index(statements, pattern):
    return next(index for index, sql in enumerate(statements) if pattern in sql)


def _count_sql(statements, table_name):
    return sum(1 for sql in statements if table_name in sql)


def _executed_params_containing(executed, pattern):
    return [params for sql, params in executed if pattern in sql]


def _run_and_persist_many_responses(
    run_ids,
    *,
    empty_executes_per_map,
    override_query_count,
):
    responses = [[] for _index in range(override_query_count)]
    for run_id in run_ids:
        responses.append([{"resolution_run_id": run_id}])
        responses.extend([] for _index in range(empty_executes_per_map))
    return responses


def _map_performance_rows(
    team1_id=9100009,
    team2_id=9100006,
    team1_name="ALPHA GAME",
    team2_name="Vanguard",
    player_start=21000,
    match_key=None,
    map_order=None,
    map_name=None,
):
    rows = []
    for index in range(10):
        team_id = team1_id if index < 5 else team2_id
        team_name = team1_name if index < 5 else team2_name
        row = {
            "team_hltv_id": team_id,
            "team_name": team_name,
            "player_hltv_id": player_start + index,
            "canonical_nickname": f"player{index}",
            "map_stats_id": 5000 + index,
        }
        if match_key is not None:
            row["match_key"] = match_key
        if map_order is not None:
            row["map_order"] = map_order
        if map_name is not None:
            row["map_name"] = map_name
        rows.append(row)
    return rows


class FakeConnection:
    def __init__(self, responses=None, scoreboard_rows=None):
        self.cursor_obj = FakeCursor(responses or [], scoreboard_rows)
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class FakeCursor:
    description = None

    def __init__(self, responses, scoreboard_rows=None):
        self.responses = list(responses)
        self.scoreboard_rows = list(scoreboard_rows or [])
        self.current_response = []
        self.executed = []
        # queries for the HLTV scoreboard of the whole match are answered from
        # scoreboard_rows and kept apart, so the scripted order of the other
        # queries does not depend on them
        self.scoreboard_executed = []
        # for every write lock taken, the number of statements executed before it;
        # kept apart for the same reason
        self.write_locks = []
        self.closed = False

    def execute(self, sql, params=None):
        if "pg_advisory_xact_lock" in sql:
            self.write_locks.append(len(self.executed))
            return
        if "player_match_performances" in sql:
            self.scoreboard_executed.append((sql, params))
            self.current_response = self.scoreboard_rows
            return
        self.executed.append((sql, params))
        self.current_response = self.responses.pop(0) if self.responses else []

    def fetchall(self):
        return self.current_response

    def fetchone(self):
        if isinstance(self.current_response, list):
            return self.current_response[0] if self.current_response else None
        return self.current_response

    def close(self):
        self.closed = True


class FailingConnection(FakeConnection):
    def __init__(self, responses=None, *, fail_pattern, error_message):
        self.cursor_obj = FailingCursor(responses or [], fail_pattern, error_message)
        self.commits = 0
        self.rollbacks = 0
        self.closed = False


class FailingCursor(FakeCursor):
    def __init__(self, responses, fail_pattern, error_message):
        super().__init__(responses)
        self.fail_pattern = fail_pattern
        self.error_message = error_message

    def execute(self, sql, params=None):
        if "pg_advisory_xact_lock" in sql:
            self.write_locks.append(len(self.executed))
            return
        self.executed.append((sql, params))
        if self.fail_pattern in sql:
            raise RuntimeError(self.error_message)
        self.current_response = self.responses.pop(0) if self.responses else []
