from datetime import date, datetime, timezone

import pytest

from tools.identity_mapping_ui import app, db, deferred_matches, queries

LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
    "OVH_S3_ACCESS_KEY_ID": "FAKEACCESSKEY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKESECRETKEY",
    "OVH_S3_BUCKET": "example-lake-bucket",
    "OVH_S3_REGION": "waw",
}


def test_player_audit_query_uses_safe_default_limit():
    sql, params = queries.build_player_audit_query(queries.PlayerAuditFilters())

    assert "identity_resolution.v_player_resolution_audit" in sql
    assert "ORDER BY updated_at DESC" in sql
    assert params == (queries.DEFAULT_LIMIT,)


def test_player_audit_query_adds_parameterized_filters():
    sql, params = queries.build_player_audit_query(
        queries.PlayerAuditFilters(
            match_id=2389331,
            map_partition=1,
            source_layer="silver",
            statuses=("needs_review", "unresolved"),
            methods=("manual_override",),
            steam_id_64=" 76561198990000014 ",
            hltv_player_id=9000005,
            limit=50,
        )
    )

    assert "status IN (%s, %s)" in sql
    assert "method IN (%s)" in sql
    assert "steam_id_64 = %s" in sql
    assert params == (
        2389331,
        1,
        "silver",
        "needs_review",
        "unresolved",
        "manual_override",
        "76561198990000014",
        9000005,
        50,
    )


def test_team_audit_query_filters_raw_alias_and_clamps_limit():
    sql, params = queries.build_team_audit_query(
        queries.TeamAuditFilters(raw_name="ALPHA GAME", hltv_team_id=9100009, limit=5000)
    )

    assert "identity_resolution.v_team_resolution_audit" in sql
    assert "raw_name ILIKE %s" in sql
    assert params == ("%ALPHA GAME%", 9100009, queries.MAX_LIMIT)


def test_log_query_uses_parameterized_filters_and_safe_limit():
    sql, params = queries.build_log_query(
        queries.LogFilters(
            match_id=2389331,
            map_partition=2,
            source_layer="silver_backfill",
            levels=("warning", "error"),
            event_type="failed",
            stage="run",
            limit=5000,
        )
    )

    assert "identity_resolution.v_identity_resolution_logs" in sql
    assert "level IN (%s, %s)" in sql
    assert "event_type ILIKE %s" in sql
    assert "ORDER BY created_at DESC, log_id DESC" in sql
    assert params == (
        2389331,
        2,
        "silver_backfill",
        "warning",
        "error",
        "%failed%",
        "run",
        queries.MAX_LIMIT,
    )


def test_player_identity_conflicts_query_reads_the_view_with_a_clamped_limit():
    sql, params = queries.build_player_identity_conflicts_query(
        limit=5000, include_manual_overrides=True
    )

    assert "FROM identity_resolution.v_player_identity_conflicts" in sql
    assert "observation_is_older" in sql
    assert "ORDER BY observed_at DESC" in sql
    assert "WHERE" not in sql
    assert params == (queries.MAX_LIMIT,)


def test_player_identity_conflicts_query_hides_manual_override_conflicts_by_default():
    sql, params = queries.build_player_identity_conflicts_query()

    assert "WHERE observed_method IS DISTINCT FROM %s" in sql
    assert params == ("manual_override", queries.DEFAULT_LIMIT)


class FakeConflictTabStreamlit:
    def __init__(self, checkbox_value):
        self.checkbox_value = checkbox_value
        self.checkbox_calls = []
        self.infos = []

    def caption(self, text):
        pass

    def checkbox(self, label, **kwargs):
        self.checkbox_calls.append((label, kwargs))
        return self.checkbox_value

    def info(self, text):
        self.infos.append(text)


@pytest.mark.parametrize("show_manual_overrides", [False, True])
def test_conflict_tab_checkbox_controls_manual_override_conflicts(
    monkeypatch, show_manual_overrides
):
    loader_calls = []
    monkeypatch.setattr(
        app,
        "load_player_identity_conflicts",
        lambda **kwargs: loader_calls.append(kwargs) or [],
    )
    st = FakeConflictTabStreamlit(checkbox_value=show_manual_overrides)

    app._render_player_identity_conflicts(st, pd=None)

    ((label, kwargs),) = st.checkbox_calls
    assert label == "Show manual-override conflicts"
    assert kwargs["value"] is False
    assert loader_calls == [{"include_manual_overrides": show_manual_overrides}]
    assert len(st.infos) == 1


def test_team_override_query_normalizes_alias_before_insert():
    sql, params = queries.build_insert_team_override_query(
        alias="ALPHA.GAME",
        hltv_team_id=9100009,
        reason="manual fix",
        author="analyst",
        match_id=2389331,
    )

    assert "identity_resolution.team_identity_overrides" in sql
    assert params == (
        2389331,
        None,
        "ALPHA.GAME",
        "alphagame",
        9100009,
        "manual fix",
        "analyst",
    )


def test_active_override_queries_use_max_limit():
    _, player_params = queries.build_active_player_overrides_query()
    _, team_params = queries.build_active_team_overrides_query()

    assert player_params == (queries.MAX_LIMIT,)
    assert team_params == (queries.MAX_LIMIT,)


def test_override_scope_requires_explicit_global_flag():
    with pytest.raises(ValueError, match="match_id is required"):
        queries.build_insert_player_override_query(
            steam_id_64="steam",
            hltv_player_id=9000005,
            reason="fix",
            author="analyst",
        )

    _, params = queries.build_insert_player_override_query(
        steam_id_64="steam",
        hltv_player_id=9000005,
        reason="fix",
        author="analyst",
        is_global=True,
    )

    assert params[:2] == (None, None)


def test_write_helpers_reject_missing_reason_before_db_call():
    conn = FakeConnection()

    with pytest.raises(db.IdentityUiError, match="reason is required"):
        db.insert_player_override(
            conn,
            steam_id_64="steam",
            hltv_player_id=9000005,
            reason="",
            author="analyst",
            match_id=2389331,
        )

    assert conn.cursor_obj.executed == []
    assert conn.commits == 0


def test_insert_team_override_executes_parameterized_query_with_normalized_alias():
    conn = FakeConnection(responses=[[(17,)]])

    override_id = db.insert_team_override(
        conn,
        alias="Team Vanguard",
        hltv_team_id=9100006,
        reason="team alias fix",
        author="analyst",
        match_id=2389331,
        map_partition=2,
    )

    assert override_id == 17
    executed_sql, params = conn.cursor_obj.executed[0]
    assert "ON CONFLICT ON CONSTRAINT uq_team_identity_overrides_scope" in executed_sql
    assert params[:5] == (
        2389331,
        2,
        "Team Vanguard",
        "teamvanguard",
        9100006,
    )
    assert conn.commits == 1


def test_deactivate_player_override_executes_static_table_update():
    conn = FakeConnection()

    db.deactivate_player_override(conn, 44)

    executed_sql, params = conn.cursor_obj.executed[0]
    assert "identity_resolution.player_identity_overrides" in executed_sql
    assert params == (44,)
    assert conn.commits == 1


def test_fetch_rows_converts_tuple_rows_to_dicts():
    conn = FakeConnection(
        responses=[[(2389331, "needs_review")]],
        description=[("match_id",), ("status",)],
    )

    rows = db.fetch_rows(conn, "SELECT match_id, status", ())

    assert rows == [{"match_id": 2389331, "status": "needs_review"}]


def test_get_dsn_prefers_identity_env_var(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "POSTGRES_HOST=example.neon.tech",
                "POSTGRES_DATABASE=cs_platform",
                "POSTGRES_USER=file_user",
                "POSTGRES_PASSWORD=file_password",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv(db.DSN_ENV_VAR, "postgresql://direct")

    assert db.get_dsn(env_file=env_file) == "postgresql://direct"


def test_get_dsn_builds_from_scripts_env_style_postgres_values(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "POSTGRES_HOST=example.neon.tech",
                "POSTGRES_PORT=6432",
                "POSTGRES_DATABASE=cs_platform",
                "POSTGRES_USER=cs_platform_owner",
                "POSTGRES_PASSWORD=secret value",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.delenv(db.DSN_ENV_VAR, raising=False)
    monkeypatch.delenv("POSTGRES_HOST", raising=False)
    monkeypatch.delenv("POSTGRES_PORT", raising=False)
    monkeypatch.delenv("POSTGRES_DATABASE", raising=False)
    monkeypatch.delenv("POSTGRES_USER", raising=False)
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    monkeypatch.delenv("POSTGRES_SSLMODE", raising=False)

    assert db.get_dsn(env_file=env_file) == (
        "postgresql://cs_platform_owner:secret%20value@"
        "example.neon.tech:6432/cs_platform?sslmode=require"
    )


def test_get_dsn_uses_identity_dsn_from_env_file(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        f'{db.DSN_ENV_VAR}="postgresql://from-file"\n',
        encoding="utf-8",
    )
    monkeypatch.delenv(db.DSN_ENV_VAR, raising=False)

    assert db.get_dsn(env_file=env_file) == "postgresql://from-file"


def test_get_dsn_ignores_placeholder_identity_dsn(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "POSTGRES_HOST=example.neon.tech",
                "POSTGRES_DATABASE=cs_platform",
                "POSTGRES_USER=cs_platform_owner",
                "POSTGRES_PASSWORD=secret",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv(db.DSN_ENV_VAR, "postgresql://...")
    monkeypatch.delenv("POSTGRES_HOST", raising=False)
    monkeypatch.delenv("POSTGRES_PORT", raising=False)
    monkeypatch.delenv("POSTGRES_DATABASE", raising=False)
    monkeypatch.delenv("POSTGRES_USER", raising=False)
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    monkeypatch.delenv("POSTGRES_SSLMODE", raising=False)

    assert db.get_dsn(env_file=env_file) == (
        "postgresql://cs_platform_owner:secret@"
        "example.neon.tech:5432/cs_platform?sslmode=require"
    )


def test_app_import_and_manual_override_preview_are_streamlit_free():
    assert hasattr(app, "main")
    assert (
        app.build_override_preview(
            "player",
            9000005,
            match_id=2389331,
            map_partition=1,
            is_global=False,
        )
        == "player -> 9000005 (match 2389331 map 1)"
    )
    assert (
        app.build_override_preview(
            "team",
            9100006,
            match_id=None,
            map_partition=None,
            is_global=True,
        )
        == "team -> 9100006 (global)"
    )


def test_player_inline_override_defaults_use_row_scope_and_steam():
    defaults = app.build_player_inline_override_defaults(
        {
            "match_id": 2389331,
            "map_partition": 1,
            "steam_id_64": "76561198990000014",
            "raw_aliases": '["707", "707-"]',
            "hltv_player_id": None,
            "canonical_nickname": None,
            "status": "needs_review",
            "method": "unresolved",
        }
    )

    assert defaults["match_id"] == 2389331
    assert defaults["map_partition"] == 1
    assert defaults["steam_id_64"] == "76561198990000014"
    assert defaults["raw_aliases"] == ["707", "707-"]
    assert defaults["raw_identity"] == "707, 707-"
    assert app.build_inline_override_source_label(defaults) == (
        "707, 707- -> - | needs_review / unresolved"
    )


def test_team_inline_override_defaults_normalize_raw_name():
    defaults = app.build_team_inline_override_defaults(
        {
            "match_id": "2389331",
            "map_partition": "2",
            "raw_name": "ALPHA.GAME",
            "raw_name_normalized": None,
            "hltv_team_id": None,
            "canonical_team_name": None,
            "status": "unresolved",
            "method": "unresolved",
        }
    )

    assert defaults["match_id"] == 2389331
    assert defaults["map_partition"] == 2
    assert defaults["alias"] == "ALPHA.GAME"
    assert defaults["alias_normalized"] == "alphagame"


def test_inline_player_submission_validation_builds_db_payload():
    defaults = {
        "match_id": 2389331,
        "map_partition": 1,
        "steam_id_64": "76561198990000014",
    }

    payload = app.validate_player_inline_override_submission(
        defaults,
        target_hltv_player_id="9000005",
        reason="manual correction",
        author="analyst",
        is_global=False,
    )

    assert payload == {
        "steam_id_64": "76561198990000014",
        "hltv_player_id": 9000005,
        "reason": "manual correction",
        "author": "analyst",
        "match_id": 2389331,
        "map_partition": 1,
        "is_global": False,
    }


def test_inline_player_submission_rejects_missing_steam_id():
    with pytest.raises(ValueError, match="steam_id_64 is required"):
        app.validate_player_inline_override_submission(
            {"match_id": 2389331, "map_partition": 1, "steam_id_64": ""},
            target_hltv_player_id="9000005",
            reason="manual correction",
            author="analyst",
            is_global=False,
        )


def test_inline_submission_requires_numeric_target_reason_and_author():
    defaults = {"match_id": 2389331, "map_partition": 1, "alias": "ALPHA.GAME"}

    with pytest.raises(ValueError, match="Target HLTV team must be an integer"):
        app.validate_team_inline_override_submission(
            defaults,
            target_hltv_team_id="not-a-number",
            reason="manual correction",
            author="analyst",
            is_global=False,
        )

    with pytest.raises(ValueError, match="Reason is required"):
        app.validate_team_inline_override_submission(
            defaults,
            target_hltv_team_id="9100009",
            reason=" ",
            author="analyst",
            is_global=False,
        )

    with pytest.raises(ValueError, match="Author is required"):
        app.validate_team_inline_override_submission(
            defaults,
            target_hltv_team_id="9100009",
            reason="manual correction",
            author="",
            is_global=False,
        )


def test_inline_global_override_payload_omits_scope():
    payload = app.validate_team_inline_override_submission(
        {"match_id": 2389331, "map_partition": 1, "alias": "Team Vanguard"},
        target_hltv_team_id=9100006,
        reason="global alias fix",
        author="analyst",
        is_global=True,
    )

    assert payload["match_id"] is None
    assert payload["map_partition"] is None
    assert payload["is_global"] is True


def test_table_player_override_changes_detect_edited_target_id():
    rows = [
        {
            "match_id": 2392901,
            "map_partition": 3,
            "steam_id_64": "76561198990000003",
            "raw_aliases": '["Echo"]',
            "hltv_player_id": None,
            "status": "needs_review",
            "method": "unresolved",
        },
        {
            "match_id": 2392901,
            "map_partition": 3,
            "steam_id_64": "76561198990000004",
            "raw_aliases": '["Coach|Violet"]',
            "hltv_player_id": None,
            "status": "needs_review",
            "method": "unresolved",
        },
    ]
    edited_rows = [
        {"override_hltv_player_id": "12345"},
        {"override_hltv_player_id": None},
    ]

    changes = app.build_table_override_changes(
        rows,
        edited_rows,
        entity_type="player",
    )

    assert len(changes) == 1
    assert changes[0]["row_index"] == 0
    assert changes[0]["target_id"] == 12345
    assert changes[0]["defaults"]["steam_id_64"] == "76561198990000003"


def test_table_team_override_changes_use_explicit_override_column_only():
    changes = app.build_table_override_changes(
        [{"raw_name": "ALPHA.GAME", "hltv_team_id": 9100009}],
        [{"hltv_team_id": "9100009.0"}],
        entity_type="team",
    )

    assert changes == []


def test_table_team_override_changes_accept_same_id_as_manual_confirmation():
    changes = app.build_table_override_changes(
        [{"raw_name": "ALPHA.GAME", "hltv_team_id": 9100009}],
        [{"override_hltv_team_id": "9100009.0"}],
        entity_type="team",
    )

    assert len(changes) == 1
    assert changes[0]["target_id"] == 9100009
    assert changes[0]["defaults"]["alias_normalized"] == "alphagame"


def test_table_override_changes_reject_non_numeric_target():
    with pytest.raises(ValueError, match="override_hltv_player_id must be an integer"):
        app.build_table_override_changes(
            [{"steam_id_64": "steam", "hltv_player_id": None}],
            [{"override_hltv_player_id": "not-a-number"}],
            entity_type="player",
        )


def test_has_applicable_player_override_matches_global_match_and_map_scope():
    row = {
        "match_id": 2394067,
        "map_partition": 2,
        "steam_id_64": "76561198990000013",
    }

    assert app.has_applicable_override(
        row,
        [{"override_type": "player", "steam_id_64": "76561198990000013"}],
        entity_type="player",
    )
    assert app.has_applicable_override(
        row,
        [
            {
                "override_type": "player",
                "steam_id_64": "76561198990000013",
                "match_id": 2394067,
            }
        ],
        entity_type="player",
    )
    assert app.has_applicable_override(
        row,
        [
            {
                "override_type": "player",
                "steam_id_64": "76561198990000013",
                "match_id": 2394067,
                "map_partition": 2,
            }
        ],
        entity_type="player",
    )
    assert not app.has_applicable_override(
        row,
        [
            {
                "override_type": "player",
                "steam_id_64": "76561198990000013",
                "match_id": 2394067,
                "map_partition": 1,
            }
        ],
        entity_type="player",
    )


def test_has_applicable_team_override_matches_normalized_alias():
    row = {
        "match_id": 2394067,
        "map_partition": 2,
        "raw_name": "ALPHA.GAME",
        "raw_name_normalized": None,
    }

    assert app.has_applicable_override(
        row,
        [
            {
                "override_type": "team",
                "alias_normalized": "alphagame",
                "hltv_team_id": 9100009,
            }
        ],
        entity_type="team",
    )


def test_filter_review_rows_by_override_state_splits_action_and_applied_rows():
    rows = [
        {
            "match_id": 2394067,
            "map_partition": 2,
            "steam_id_64": "applied",
        },
        {
            "match_id": 2394067,
            "map_partition": 2,
            "steam_id_64": "needs-action",
        },
    ]
    overrides = [{"override_type": "player", "steam_id_64": "applied"}]

    assert app.count_review_rows_by_override_state(
        rows,
        overrides,
        entity_type="player",
    ) == {
        app.NEEDS_ACTION_LABEL: 1,
        app.OVERRIDE_APPLIED_LABEL: 1,
        app.ALL_REVIEW_ROWS_LABEL: 2,
    }
    assert app.filter_review_rows_by_override_state(
        rows,
        overrides,
        entity_type="player",
        selected_state=app.NEEDS_ACTION_LABEL,
    ) == [rows[1]]
    assert app.filter_review_rows_by_override_state(
        rows,
        overrides,
        entity_type="player",
        selected_state=app.OVERRIDE_APPLIED_LABEL,
    ) == [rows[0]]
    assert app.filter_review_rows_by_override_state(
        rows,
        overrides,
        entity_type="player",
        selected_state=app.ALL_REVIEW_ROWS_LABEL,
    ) == rows


def deferred_map_row(match_id, map_partition, day, *players):
    return {
        "match_id": match_id,
        "map_partition": map_partition,
        "match_date": day,
        "blocking_players": [
            {"steam_id_64": steam_id, "names": names, "reason": reason}
            for steam_id, names, reason in players
        ],
    }


def history_record(match_id, day, held_since, released_at=None, players=()):
    return {
        "match_id": match_id,
        "match_date": day,
        "held_since": held_since,
        "released_at": released_at,
        "rejection_reasons": ["unresolved_player"],
        "map_partitions": [1, 2],
        "blocking_players": [
            {"steam_id_64": steam_id, "names": names, "reason": reason}
            for steam_id, names, reason in players
        ],
    }


def utc(day):
    return datetime(2026, 9, day, 12, tzinfo=timezone.utc)


def test_blocking_ids_are_grouped_by_steam_id_with_most_matches_first():
    first, second = date(2026, 9, 1), date(2026, 9, 2)
    rows = [
        # ID 30 blocks two maps of one match: one waiting match.
        deferred_map_row(100, 1, first, (30, ["solo"], "unresolved")),
        deferred_map_row(100, 2, first, (30, ["solo"], "unresolved")),
        # ID 20 blocks two matches, under another name and reason in the second.
        deferred_map_row(100, 1, first, (20, ["twice"], "unresolved")),
        deferred_map_row(200, 1, second, (20, ["twice|coach"], "conflict")),
        # Same number of matches as ID 30: ordered by Steam ID.
        deferred_map_row(200, 2, second, (10, [], "unresolved")),
    ]

    entries = deferred_matches.group_blocking_ids(rows)

    assert [entry.steam_id_64 for entry in entries] == ["20", "10", "30"]
    assert entries[0].names == ("twice", "twice|coach")
    assert entries[0].reasons == ("conflict", "unresolved")
    assert entries[0].matches_waiting == 2
    assert entries[0].match_dates == (first, second)
    assert entries[2].matches_waiting == 1
    assert entries[2].match_dates == (first,)


def test_held_matches_show_one_row_per_match_with_waiting_ones_first():
    history = [
        history_record(100, date(2026, 9, 5), utc(6), released_at=utc(7)),
        # Held, released and held again: the waiting period is shown.
        history_record(200, date(2026, 9, 1), utc(2), released_at=utc(3)),
        history_record(200, date(2026, 9, 1), utc(8), players=[(10, ["a", "b"], "conflict")]),
        history_record(300, date(2026, 9, 4), utc(5)),
    ]

    rows = deferred_matches.held_match_rows(history)

    assert [(row["match_id"], row["state"]) for row in rows] == [
        (300, "waiting"),
        (200, "waiting"),
        (100, "released"),
    ]
    held_again = rows[1]
    assert held_again["held_since"] == utc(8)
    assert held_again["released_at"] is None
    assert held_again["holding_periods"] == 2
    assert held_again["blocking_players"] == "10 (a, b): conflict"
    assert held_again["map_partitions"] == "1, 2"
    # A match held for another reason than a player has no blocking ID.
    assert rows[0]["blocking_players"] == ""
    assert rows[2]["released_at"] == utc(7)


def test_do_not_map_insert_query_passes_every_value_as_a_parameter():
    sql, params = queries.build_insert_do_not_map_query(
        steam_id_64=" 76561190000000001 ",
        entity_type="coach",
        reason="x'; DROP TABLE y; --",
        author="analyst",
    )

    assert "INSERT INTO identity_resolution.player_do_not_map" in sql
    assert "ON CONFLICT (steam_id_64)" in sql
    assert "DROP TABLE" not in sql
    assert "76561190000000001" not in sql
    assert params == (
        "76561190000000001",
        None,
        "coach",
        "x'; DROP TABLE y; --",
        "analyst",
    )


def test_do_not_map_deactivate_query_switches_off_by_steam_id():
    sql, params = queries.build_deactivate_do_not_map_query("76561190000000001")

    assert "UPDATE identity_resolution.player_do_not_map" in sql
    assert "is_active = false" in sql
    assert "76561190000000001" not in sql
    assert params == ("76561190000000001",)


@pytest.mark.parametrize("missing", ["steam_id_64", "entity_type", "reason", "author"])
def test_do_not_map_insert_rejects_a_missing_value_before_db_call(missing):
    values = {
        "steam_id_64": "76561190000000001",
        "entity_type": "coach",
        "reason": "team coach",
        "author": "analyst",
        missing: None,
    }
    conn = FakeConnection()

    with pytest.raises(db.IdentityUiError, match=f"{missing} is required"):
        db.add_do_not_map_entry(conn, **values)

    assert conn.cursor_obj.executed == []
    assert conn.commits == 0


@pytest.mark.parametrize(
    ("response", "expected"), [([("76561190000000001",)], True), ([], False)]
)
def test_deactivating_a_do_not_map_entry_says_whether_one_was_active(response, expected):
    conn = FakeConnection(responses=[response])

    assert db.deactivate_do_not_map_entry(conn, "76561190000000001") is expected
    assert conn.commits == 1


def test_blocking_id_prefills_an_override_for_the_whole_match():
    entry = deferred_matches.BlockingId(
        steam_id_64="76561190000000001",
        names=("nick",),
        reasons=("unresolved",),
        matches=((date(2026, 9, 1), 100),),
    )
    defaults = app.build_player_inline_override_defaults(
        app.build_deferred_override_row(entry, 100)
    )

    payload = app.validate_player_inline_override_submission(
        defaults,
        target_hltv_player_id="9000005",
        reason="found on the roster",
        author="analyst",
        is_global=False,
    )

    assert payload["steam_id_64"] == "76561190000000001"
    assert payload["match_id"] == 100
    assert payload["map_partition"] is None


def test_missing_lake_settings_are_named():
    from cs_platform_common.lake_access import LakeSettingsError

    with pytest.raises(LakeSettingsError) as error:
        deferred_matches.load_deferred_match_tables({})

    for name in LAKE_ENVIRONMENT:
        assert name in str(error.value)


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [({}, "silver"), ({"SILVER_PREFIX": "/scratch/run/silver/"}, "scratch/run/silver")],
)
def test_deferred_tables_are_read_under_the_silver_prefix(monkeypatch, prefix, expected):
    paths = []
    monkeypatch.setattr(
        deferred_matches,
        "read_delta_rows",
        lambda path, options: paths.append(path) or [],
    )

    deferred_matches.load_deferred_match_tables({**LAKE_ENVIRONMENT, **prefix})

    assert paths == [
        f"s3://example-lake-bucket/{expected}/deferred_match_maps",
        f"s3://example-lake-bucket/{expected}/deferred_match_history",
    ]


def test_lake_read_error_holds_no_credential(monkeypatch):
    def fail(path, options):
        raise OSError(f"denied for {options['AWS_ACCESS_KEY_ID']} / FAKESECRETKEY")

    monkeypatch.setattr(deferred_matches, "read_delta_rows", fail)

    with pytest.raises(deferred_matches.DeferredMatchReadError) as error:
        deferred_matches.load_deferred_match_tables(LAKE_ENVIRONMENT)

    assert "denied for" in str(error.value)
    assert "FAKEACCESSKEY" not in str(error.value)
    assert "FAKESECRETKEY" not in str(error.value)


def test_delta_rows_are_read_and_an_absent_table_is_empty(tmp_path):
    import pyarrow as pa
    from deltalake import write_deltalake

    rows = [deferred_map_row(100, 1, date(2026, 9, 1), (10, ["nick"], "unresolved"))]
    write_deltalake(str(tmp_path / "maps"), pa.Table.from_pylist(rows))

    assert deferred_matches.read_delta_rows(str(tmp_path / "maps")) == rows
    assert deferred_matches.read_delta_rows(str(tmp_path / "absent")) == []


class FakeDeferredStreamlit:
    def __init__(self):
        self.session_state = {}
        self.errors = []

    def button(self, label, **kwargs):
        return False

    def error(self, text):
        self.errors.append(text)

    def subheader(self, text):
        pass

    def info(self, text):
        pass


def test_tab_without_lake_settings_names_them_and_keeps_the_do_not_map_list(monkeypatch):
    for name in LAKE_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    loads = []
    monkeypatch.setattr(app, "load_do_not_map_entries", lambda: loads.append(1) or [])
    st = FakeDeferredStreamlit()

    app._render_deferred_matches(st, pd=None)

    (message,) = st.errors
    for name in LAKE_ENVIRONMENT:
        assert name in message
    assert loads == [1]


class FakeConnection:
    def __init__(self, responses=None, description=None):
        self.cursor_obj = FakeCursor(responses or [], description)
        self.commits = 0
        self.closed = False

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


class FakeCursor:
    def __init__(self, responses, description=None):
        self.responses = list(responses)
        self.description = description
        self.current_response = []
        self.executed = []
        self.closed = False

    def execute(self, sql, params=None):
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
