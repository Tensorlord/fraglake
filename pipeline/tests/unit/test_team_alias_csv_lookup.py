import csv

from tools.identity_csv_lookup import team_alias_lookup as lookup


def test_existing_team_target_is_enriched_from_dim_teams():
    row = _row("NOX-M 33", target="")
    row["found_target_hltv_team_id"] = "9100011"
    candidates = (
        lookup.TeamCandidate(9100011, "NOX-M", "noxm", "https://www.hltv.org/team/9100011/nox-m"),
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        None,
        config=lookup.SuggestionConfig(),
    )
    enriched = lookup.enrich_rows(
        [row],
        {0: suggestion},
        config=lookup.SuggestionConfig(),
    )

    assert suggestion.status == "existing_value_preserved"
    assert enriched[0]["found_canonical_team_name"] == "NOX-M"
    assert enriched[0]["hltv_team_url"] == "https://www.hltv.org/team/9100011/nox-m"


def test_sponsor_suffix_alias_suggests_team():
    row = _row("100 Pirates Roobet")
    candidates = (
        lookup.TeamCandidate(9100005, "100 Pirates", "100pirates"),
        lookup.TeamCandidate(999, "Roobet", "roobet"),
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        None,
        config=lookup.SuggestionConfig(),
    )

    assert suggestion.candidate is not None
    assert suggestion.candidate.hltv_team_id == 9100005
    assert suggestion.method == "safe_affix_or_sponsor"


def test_match_context_bonus_verifies_expected_team():
    row = _row("NOX-M 33")
    candidates = (
        lookup.TeamCandidate(9100011, "NOX-M", "noxm"),
        lookup.TeamCandidate(9100008, "NoxBoom", "noxboom"),
    )
    context = lookup.MatchContext(
        match_id=9200002,
        team1_hltv_id=9100011,
        team1_name="NOX-M",
        team2_hltv_id=9100010,
        team2_name="MEGAN",
        hltv_match_url="https://www.hltv.org/matches/9200002/-",
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        context,
        config=lookup.SuggestionConfig(),
    )

    assert suggestion.candidate is not None
    assert suggestion.candidate.hltv_team_id == 9100011
    assert suggestion.method == "match_context_verified"


def test_acronym_alias_maps_to_long_team_name():
    row = _row("CTG")
    candidates = (
        lookup.TeamCandidate(1, "Change The Game", "changethegame"),
        lookup.TeamCandidate(2, "Other", "other"),
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        None,
        config=lookup.SuggestionConfig(),
    )

    assert suggestion.candidate is not None
    assert suggestion.candidate.hltv_team_id == 1


def test_ambiguous_team_alias_remains_review_only():
    row = _row("abc")
    candidates = (
        lookup.TeamCandidate(1, "abd", "abd"),
        lookup.TeamCandidate(2, "abe", "abe"),
    )

    suggestion = lookup.suggest_for_row(
        row,
        candidates,
        None,
        config=lookup.SuggestionConfig(min_score=0.1, min_margin=0.5),
    )

    assert suggestion.candidate is None
    assert suggestion.status == "ambiguous"


def test_csv_write_preserves_existing_columns_and_adds_evidence(tmp_path):
    path = tmp_path / "teams.csv"
    row = {
        "raw_names": "NOP",
        "found_target_hltv_team_id": "9100001",
        "suggestion_status": "suggested",
    }

    lookup.write_csv_rows(path, ["raw_names", "found_target_hltv_team_id"], [row])

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        assert "raw_names" in reader.fieldnames
        assert "suggestion_status" in reader.fieldnames
        assert next(reader)["found_target_hltv_team_id"] == "9100001"


def test_load_team_candidates_uses_dim_teams_query():
    conn = FakeConnection(
        [
            {
                "hltv_team_id": 9100011,
                "team_name": "NOX-M",
                "hltv_team_url": "url",
            }
        ]
    )

    candidates = lookup.load_team_candidates(conn)

    assert candidates[0].team_name_norm == "noxm"
    assert "hltv_metadata_bronze.dim_teams" in conn.cursor_obj.executed[0][0]


def test_load_match_contexts_uses_parameterized_any_query():
    conn = FakeConnection([])

    contexts = lookup.load_match_contexts(conn, [9200002])

    assert contexts == {}
    sql, params = conn.cursor_obj.executed[0]
    assert "hltv_metadata_bronze.dim_matches" in sql
    assert params == ([9200002],)


def _row(raw_names, target=""):
    return {
        "raw_names": raw_names,
        "raw_name_normalized": "",
        "found_target_hltv_team_id": target,
        "found_canonical_team_name": "",
        "hltv_team_url": "",
        "match_confidence": "",
        "note": "",
        "example_match_id": "9200002",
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
