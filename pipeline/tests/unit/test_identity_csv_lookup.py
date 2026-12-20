import csv
import json
from datetime import date

from cs_data_pipeline.identity_resolution.normalization import normalize_alias
from tools.identity_csv_lookup import player_nickname_lookup as lookup


def test_csv_rows_are_written_without_dropping_existing_columns(tmp_path):
    output = tmp_path / "out.csv"
    rows = [
        {
            "raw_identity": "707-",
            "steam_id_64": "steam",
            "found_target_hltv_id": "9000001",
            "suggestion_status": "suggested",
        }
    ]

    lookup.write_csv_rows(output, ["raw_identity", "steam_id_64", "found_target_hltv_id"], rows)

    with output.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        assert "raw_identity" in reader.fieldnames
        assert "suggestion_status" in reader.fieldnames
        assert next(reader)["found_target_hltv_id"] == "9000001"


def test_normalize_alias_matches_identity_resolver_symbol_rules():
    assert normalize_alias("KAY$OPEEK") == "kaysopeek"


def test_exact_unique_nickname_fills_target_fields():
    row = _row("kelvar")
    candidates = (
        lookup.PlayerCandidate(9000004, "kelvar", normalize_alias("kelvar"), "https://hltv.org/player/9000004/kelvar"),
    )
    suggestions = lookup.build_suggestions(
        [row],
        candidates,
        config=lookup.SuggestionConfig(mode="broad-fuzzy"),
    )
    enriched = lookup.enrich_rows(
        [row],
        suggestions,
        selected_contexts={},
        pmp_rows=(),
        bridge_rows=(),
        config=lookup.SuggestionConfig(mode="broad-fuzzy"),
    )

    assert enriched[0]["found_target_hltv_id"] == "9000004"
    assert enriched[0]["found_canonical_nickname"] == "kelvar"
    assert enriched[0]["suggestion_method"] == "exact_unique"
    assert enriched[0]["suggestion_status"] == "suggested"


def test_exact_ambiguous_nickname_does_not_fill_target():
    row = _row("dup")
    candidates = (
        lookup.PlayerCandidate(1, "dup", "dup"),
        lookup.PlayerCandidate(2, "dup", "dup"),
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        {"dup": candidates},
        config=lookup.SuggestionConfig(mode="broad-fuzzy"),
    )

    assert suggestion.candidate is None
    assert suggestion.status == "ambiguous"
    assert suggestion.method == "ambiguous"


def test_broad_fuzzy_returns_unique_ranked_candidate():
    row = _row("Kr4nixgod")
    candidates = (
        lookup.PlayerCandidate(100, "Kr4nix", normalize_alias("Kr4nix")),
        lookup.PlayerCandidate(200, "someoneelse", normalize_alias("someoneelse")),
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        {},
        config=lookup.SuggestionConfig(mode="broad-fuzzy"),
    )

    assert suggestion.candidate is not None
    assert suggestion.candidate.hltv_player_id == 100
    assert suggestion.method == "fuzzy_unique"
    assert suggestion.score >= lookup.DEFAULT_FUZZY_MIN_SCORE


def test_existing_target_is_preserved_unless_overwrite():
    row = _row("kelvar")
    row["found_target_hltv_id"] = "999"
    candidates = (
        lookup.PlayerCandidate(9000004, "kelvar", normalize_alias("kelvar")),
    )

    preserved = lookup.suggest_for_row(
        row,
        candidates,
        {"kelvar": candidates},
        config=lookup.SuggestionConfig(overwrite=False),
    )
    overwritten = lookup.suggest_for_row(
        row,
        candidates,
        {"kelvar": candidates},
        config=lookup.SuggestionConfig(overwrite=True),
    )

    assert preserved.status == "existing_value_preserved"
    assert preserved.candidate is None
    assert overwritten.candidate is not None
    assert overwritten.candidate.hltv_player_id == 9000004


def test_sanitize_dsn_forces_sslmode_require():
    assert lookup.ensure_sslmode_require(
        "postgresql://u:p@example.com/db?sslmode=disable"
    ).endswith("sslmode=require")
    assert lookup.ensure_sslmode_require(
        "postgresql://u:p@example.com/db"
    ).endswith("?sslmode=require")


def test_load_player_candidates_uses_parameterized_read_query():
    conn = FakeConnection(
        [
            {
                "hltv_player_id": 9000004,
                "nickname": "kelvar",
                "hltv_player_url": "url",
                "is_retired": False,
            }
        ]
    )

    candidates = lookup.load_player_candidates(conn)

    assert len(candidates) == 1
    assert candidates[0].nickname_norm == "kelvar"
    assert "hltv_metadata_bronze.dim_players" in conn.cursor_obj.executed[0][0]


def test_load_bridge_team_rows_uses_hltv_player_id_column():
    conn = FakeConnection([])

    rows = lookup.load_bridge_team_rows(conn, {9000004})

    assert rows == ()
    sql, params = conn.cursor_obj.executed[0]
    assert "btp.hltv_player_id AS player_hltv_id" in sql
    assert "WHERE btp.hltv_player_id = ANY(%s)" in sql
    assert params == ([9000004],)


def test_team_evidence_prefers_map_performance_then_bridge_sources():
    contexts = (lookup.MatchContext(9200001, 1, date(2026, 1, 24)),)
    pmp = (
        {
            "match_hltv_id": 9200001,
            "map_order": 1,
            "player_hltv_id": 9000004,
            "team_hltv_id": 9100002,
            "team_name": "Fornax",
        },
    )
    bridge = (
        {
            "player_hltv_id": 9000004,
            "hltv_team_id": 9999,
            "team_name": "Other",
            "start_date": date(2026, 1, 1),
            "end_date": None,
            "is_active": True,
        },
    )

    evidence = lookup.choose_team_evidence(9000004, contexts, pmp, bridge)

    assert evidence.source == "player_map_performances"
    assert evidence.status == "unambiguous"
    assert evidence.hltv_team_id == 9100002


def test_team_evidence_falls_back_to_date_valid_bridge():
    contexts = (lookup.MatchContext(9200001, 1, date(2026, 1, 24)),)
    bridge = (
        {
            "player_hltv_id": 9000004,
            "hltv_team_id": 9100002,
            "team_name": "Fornax",
            "start_date": date(2026, 1, 1),
            "end_date": None,
            "is_active": True,
        },
    )

    evidence = lookup.choose_team_evidence(9000004, contexts, (), bridge)

    assert evidence.source == "bridge_team_players_date_valid"
    assert evidence.status == "unambiguous"
    assert evidence.hltv_team_id == 9100002


def test_candidate_json_contains_ranked_evidence():
    scores = (
        lookup.CandidateScore(
            lookup.PlayerCandidate(9000004, "kelvar", "kelvar"),
            0.96,
            "exact_unique",
        ),
    )

    payload = json.loads(lookup.candidate_scores_json(scores))

    assert payload[0]["hltv_player_id"] == 9000004
    assert payload[0]["method"] == "exact_unique"


def _row(raw_identity):
    return {
        "raw_identity": raw_identity,
        "steam_id_64": "7656119",
        "found_target_hltv_id": "",
        "found_canonical_nickname": "",
        "found_hltv_team_id": "",
        "found_team_name": "",
        "hltv_player_url": "",
        "match_confidence": "",
        "note": "",
        "example_match_id": "9200001",
        "example_map_partition": "1",
        "example_match_date": "2026-01-24",
    }


class FakeCursor:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchall(self):
        return self.rows


class FakeConnection:
    def __init__(self, rows):
        self.cursor_obj = FakeCursor(rows)

    def cursor(self):
        return self.cursor_obj
