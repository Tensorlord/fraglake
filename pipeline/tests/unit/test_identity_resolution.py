from cs_data_pipeline.identity_resolution import (
    METHOD_COMPLEMENT_INFERRED,
    METHOD_CONFLICT,
    METHOD_ROSTER_VOTE,
    METHOD_FUZZY_UNIQUE,
    METHOD_KNOWN_STEAM_ID,
    METHOD_MANUAL_OVERRIDE,
    METHOD_NORMALIZED_EXACT,
    METHOD_SAFE_AFFIX,
    METHOD_UNRESOLVED,
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    STATUS_UNRESOLVED,
    ExpectedPlayer,
    ExpectedTeam,
    IdentityResolver,
    ManualPlayerOverride,
    ManualTeamOverride,
    MatchIdentityContext,
    ObservedPlayer,
    ObservedTeam,
    ROSTER_SOURCE_MAP_PERFORMANCE,
    normalize_alias,
)


def test_normalize_alias_maps_symbol_variants_to_same_value():
    assert normalize_alias("KAY$OPEEK") == normalize_alias("KAYSOPEEK")


def test_normalize_alias_maps_space_and_punctuation_variants_to_same_value():
    assert normalize_alias("ALPHA.GAME") == normalize_alias("ALPHA GAME")


def test_team_resolver_maps_bc_game_to_canonical_bc_game():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="ALPHA GAME")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_AUTO_CONFIDENT
    assert resolution.method == METHOD_NORMALIZED_EXACT
    assert resolution.hltv_team_id == 9100009
    assert resolution.canonical_name == "Alpha.Game"


def test_team_resolver_maps_leading_team_affix_when_unique():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Vanguard")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_AUTO_CONFIDENT
    assert resolution.method == METHOD_SAFE_AFFIX
    assert resolution.hltv_team_id == 9100006
    assert resolution.canonical_name == "Vanguard"


def test_team_resolver_does_not_force_ambiguous_safe_affix():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
            ExpectedTeam(hltv_team_id=9999, canonical_name="Vanguard Esports"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Vanguard")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status in {STATUS_NEEDS_REVIEW, STATUS_UNRESOLVED}
    assert resolution.hltv_team_id is None


def test_player_resolver_prefers_known_steam_mapping_in_match_roster():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=9000001,
                canonical_nickname="707",
                hltv_team_id=9100009,
            )
        ],
        known_steam_mappings={"76561198990000014": 9000001},
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="76561198990000014",
                aliases=["707-"],
            )
        ],
        observed_teams=[],
    )

    resolution = result.player_resolutions[0]
    assert resolution.status == STATUS_CONFIRMED
    assert resolution.method == METHOD_KNOWN_STEAM_ID
    assert resolution.hltv_player_id == 9000001
    assert resolution.canonical_nickname == "707"


def test_player_manual_override_beats_known_steam_mapping():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=9000001,
                canonical_nickname="707",
                hltv_team_id=9100009,
            ),
            ExpectedPlayer(
                hltv_player_id=9000002,
                canonical_nickname="KAYSOPEEK",
                hltv_team_id=9100006,
            ),
        ],
        known_steam_mappings={"steam-override": 9000001},
        player_overrides={
            "steam-override": ManualPlayerOverride(
                steam_id_64="steam-override",
                hltv_player_id=9000002,
                reason="manual correction",
                author="analyst",
                match_id="match-1",
                map_partition="map-1",
                override_id=7,
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="steam-override",
                aliases=["707-"],
                evidence={"dominant_clan": {"selected_clan": "Vanguard"}},
            )
        ],
        observed_teams=[],
    )

    resolution = result.player_resolutions[0]
    assert resolution.status == STATUS_CONFIRMED
    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_player_id == 9000002
    assert resolution.canonical_nickname == "KAYSOPEEK"
    assert resolution.evidence["override"]["reason"] == "manual correction"
    assert resolution.evidence["observed"]["dominant_clan"]["selected_clan"] == "Vanguard"


def test_team_manual_override_beats_automatic_alias_match():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
        team_overrides={
            "alphagame": ManualTeamOverride(
                raw_name_normalized="alphagame",
                hltv_team_id=9100006,
                reason="server alias override",
                author="analyst",
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="ALPHA GAME")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_CONFIRMED
    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_team_id == 9100006
    assert resolution.canonical_name == "Vanguard"


def test_global_team_override_ignored_when_target_not_in_expected_teams():
    """A GLOBAL override pointing outside the match's expected teams
    (the Team Nova fe hijack class: 'teamnova' -> 9000002 in a main-roster Team Nova match)
    must not be applied; fall through to normal scoring, with evidence."""
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9000001, canonical_name="Team Nova"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
        team_overrides={
            "teamnova": ManualTeamOverride(
                raw_name_normalized="teamnova",
                hltv_team_id=9000002,
                canonical_team_name="Team Nova fe",
                reason="Reviewed team CSV non-null mapping",
                author="analyst",
                override_id=42,
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Nova")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_AUTO_CONFIDENT
    assert resolution.method == METHOD_NORMALIZED_EXACT
    assert resolution.hltv_team_id == 9000001
    assert resolution.canonical_name == "Team Nova"
    ignored = resolution.evidence["override_out_of_context"]
    assert ignored["override_id"] == 42
    assert ignored["alias_normalized"] == "teamnova"
    assert ignored["hltv_team_id"] == 9000002
    assert ignored["expected_team_ids"] == (9000001, 9100006)


def test_global_team_override_applies_when_target_in_expected_teams():
    """The same GLOBAL 'teamnova' -> 9000002 override still applies when the
    women's team is actually playing in this match."""
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9000002, canonical_name="Team Nova fe"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
        team_overrides={
            "teamnova": ManualTeamOverride(
                raw_name_normalized="teamnova",
                hltv_team_id=9000002,
                canonical_team_name="Team Nova fe",
                reason="Reviewed team CSV non-null mapping",
                author="analyst",
                override_id=42,
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Nova")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_CONFIRMED
    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_team_id == 9000002
    assert resolution.canonical_name == "Team Nova fe"
    assert "override_out_of_context" not in resolution.evidence


def test_match_scoped_team_override_applies_unconditionally():
    """Match-scoped overrides are deliberate per-match corrections and
    keep applying even when the target is not in the expected teams."""
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9000001, canonical_name="Team Nova"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
        team_overrides={
            "teamnova": ManualTeamOverride(
                raw_name_normalized="teamnova",
                hltv_team_id=9000002,
                canonical_team_name="Team Nova fe",
                reason="scoped correction for this match",
                author="analyst",
                match_id="match-1",
                override_id=43,
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Nova")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_CONFIRMED
    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_team_id == 9000002
    assert resolution.evidence["override"]["override_id"] == 43
    assert "override_out_of_context" not in resolution.evidence


def test_team_resolution_without_override_is_unchanged():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9000001, canonical_name="Team Nova"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Nova")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status == STATUS_AUTO_CONFIDENT
    assert resolution.method == METHOD_NORMALIZED_EXACT
    assert resolution.hltv_team_id == 9000001
    assert "override" not in resolution.evidence
    assert "override_out_of_context" not in resolution.evidence


def test_ignored_global_team_override_still_records_evidence_when_unresolved():
    """When scoring finds no confident candidate, the ignored global
    override must not sneak in; the alias stays unresolved with evidence."""
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
        ],
        team_overrides={
            "teamnova": ManualTeamOverride(
                raw_name_normalized="teamnova",
                hltv_team_id=9000002,
                canonical_team_name="Team Nova fe",
                reason="Reviewed team CSV non-null mapping",
                author="analyst",
                override_id=42,
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[ObservedTeam(raw_name="Team Nova")],
    )

    resolution = result.team_resolutions[0]
    assert resolution.status in {STATUS_NEEDS_REVIEW, STATUS_UNRESOLVED}
    assert resolution.hltv_team_id is None
    assert resolution.evidence["override_out_of_context"]["hltv_team_id"] == 9000002
    assert resolution.evidence["reason"] == "no_unique_team_candidate"


def test_team_complement_infers_second_team_after_confident_first_team():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="ALPHA GAME"),
            ObservedTeam(raw_name="NOX-M 33"),
        ],
    )

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["ALPHA GAME"].method == METHOD_NORMALIZED_EXACT
    inferred = by_raw["NOX-M 33"]
    assert inferred.status == STATUS_AUTO_CONFIDENT
    assert inferred.method == METHOD_COMPLEMENT_INFERRED
    assert inferred.hltv_team_id == 9100011
    assert inferred.canonical_name == "NOX-M"
    assert inferred.score == 0.92
    assert inferred.evidence["reason"] == "unique_two_team_complement"
    assert inferred.evidence["resolved_alias"] == "ALPHA GAME"
    assert inferred.evidence["remaining_expected_team_id"] == 9100011
    assert result.summary_counts["teams_complement_inferred"] == 1


def test_team_complement_can_use_manual_override_as_confident_first_team():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
        team_overrides={
            "alphagame": ManualTeamOverride(
                raw_name_normalized="alphagame",
                hltv_team_id=9100009,
                reason="reviewed alias",
                author="analyst",
            )
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="ALPHA GAME"),
            ObservedTeam(raw_name="NOX-M 33"),
        ],
    )

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["ALPHA GAME"].method == METHOD_MANUAL_OVERRIDE
    assert by_raw["NOX-M 33"].method == METHOD_COMPLEMENT_INFERRED
    assert by_raw["NOX-M 33"].hltv_team_id == 9100011


def test_team_complement_inferred_result_is_used_for_player_team_context():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=1,
                canonical_nickname="duplicate",
                hltv_team_id=9100009,
            ),
            ExpectedPlayer(
                hltv_player_id=2,
                canonical_nickname="duplicate",
                hltv_team_id=9100011,
            ),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="steam-noxm",
                aliases=["duplicate"],
                clan_names=["NOX-M 33"],
            )
        ],
        observed_teams=[
            ObservedTeam(raw_name="ALPHA GAME"),
            ObservedTeam(raw_name="NOX-M 33"),
        ],
    )

    assert result.player_resolutions[0].status == STATUS_AUTO_CONFIDENT
    assert result.player_resolutions[0].hltv_player_id == 2
    assert result.player_resolutions[0].hltv_team_id == 9100011


def test_team_complement_rejects_more_than_two_observed_aliases():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="ALPHA GAME"),
            ObservedTeam(raw_name="NOX-M 33"),
            ObservedTeam(raw_name="Extra Clan"),
        ],
    )

    assert _team_resolutions_by_raw(result)["NOX-M 33"].method == METHOD_UNRESOLVED


def test_team_complement_rejects_remaining_alias_that_points_to_used_team():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="NOX-M"),
            ObservedTeam(raw_name="NOX-M 33"),
        ],
    )

    assert _team_resolutions_by_raw(result)["NOX-M 33"].method == METHOD_UNRESOLVED


def test_team_complement_rejects_low_remaining_alias_score():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=1, canonical_name="ABC"),
            ExpectedTeam(hltv_team_id=2, canonical_name="zzzzzzzzzz"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="ABC"),
            ObservedTeam(raw_name="zz"),
        ],
    )

    assert _team_resolutions_by_raw(result)["zz"].method == METHOD_UNRESOLVED


def test_team_complement_rejects_small_margin_to_used_team():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=1, canonical_name="UsedTeam"),
            ExpectedTeam(hltv_team_id=2, canonical_name="UnusedTeam"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="UsedTeam"),
            ObservedTeam(raw_name="unusedteamused"),
        ],
    )

    assert (
        _team_resolutions_by_raw(result)["unusedteamused"].method
        == METHOD_UNRESOLVED
    )


def test_team_complement_rejects_when_both_aliases_unresolved():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="Unknown One"),
            ObservedTeam(raw_name="Unknown Two"),
        ],
    )

    assert all(
        resolution.method == METHOD_UNRESOLVED
        for resolution in result.team_resolutions
    )


def test_team_complement_rejects_when_both_aliases_already_resolved():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100011, canonical_name="NOX-M"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="ALPHA GAME"),
            ObservedTeam(raw_name="NOX-M"),
        ],
    )

    assert "teams_complement_inferred" not in result.summary_counts
    assert all(
        resolution.method != METHOD_COMPLEMENT_INFERRED
        for resolution in result.team_resolutions
    )


def test_team_complement_rejects_duplicate_expected_team_ids():
    context = _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100009, canonical_name="NOX-M"),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[],
        observed_teams=[
            ObservedTeam(raw_name="ALPHA GAME"),
            ObservedTeam(raw_name="NOX-M 33"),
        ],
    )

    assert _team_resolutions_by_raw(result)["NOX-M 33"].method == METHOD_UNRESOLVED


def test_player_resolver_maps_kaysopeek_symbol_alias_by_normalized_match():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=9000002,
                canonical_nickname="KAYSOPEEK",
                hltv_team_id=9100009,
            ),
            ExpectedPlayer(
                hltv_player_id=9000003,
                canonical_nickname="Kr4nix",
                hltv_team_id=9100006,
            ),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="76561198990000006",
                aliases=["KAY$OPEEK"],
            )
        ],
        observed_teams=[],
    )

    resolution = result.player_resolutions[0]
    assert resolution.status == STATUS_AUTO_CONFIDENT
    assert resolution.method == METHOD_NORMALIZED_EXACT
    assert resolution.hltv_player_id == 9000002
    assert resolution.canonical_nickname == "KAYSOPEEK"


def test_player_candidate_evidence_includes_roster_source_metadata():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=9000002,
                canonical_nickname="KAYSOPEEK",
                hltv_team_id=9100009,
                roster_source=ROSTER_SOURCE_MAP_PERFORMANCE,
                map_stats_id=777,
                source_team_name="ALPHA GAME",
            ),
        ],
        roster_source=ROSTER_SOURCE_MAP_PERFORMANCE,
        roster_evidence={
            "selected_source": ROSTER_SOURCE_MAP_PERFORMANCE,
            "expected_players": 10,
            "expected_teams": 2,
            "map_performance": {
                "rows": 10,
                "distinct_players": 10,
                "distinct_teams": 2,
            },
        },
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="76561198990000006",
                aliases=["KAY$OPEEK"],
            )
        ],
        observed_teams=[],
    )

    resolution = result.player_resolutions[0]
    assert resolution.evidence["roster_source"] == ROSTER_SOURCE_MAP_PERFORMANCE
    assert resolution.evidence["map_stats_id"] == 777
    assert resolution.candidates[0].details["source_team_name"] == "ALPHA GAME"
    assert result.summary_counts["roster_source"] == ROSTER_SOURCE_MAP_PERFORMANCE
    assert result.summary_counts["roster_expected_players"] == 10
    assert result.summary_counts["map_performance_rows"] == 10


def test_player_resolver_maps_kr4nixgod_by_unique_fuzzy_prefix():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=9000003,
                canonical_nickname="Kr4nix",
                hltv_team_id=9100006,
            ),
            ExpectedPlayer(
                hltv_player_id=9000002,
                canonical_nickname="KAYSOPEEK",
                hltv_team_id=9100009,
            ),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="76561198990000015",
                aliases=["Kr4nixgod"],
            )
        ],
        observed_teams=[],
    )

    resolution = result.player_resolutions[0]
    assert resolution.status == STATUS_AUTO_CONFIDENT
    assert resolution.method == METHOD_FUZZY_UNIQUE
    assert resolution.hltv_player_id == 9000003
    assert resolution.canonical_nickname == "Kr4nix"


def test_player_resolver_does_not_force_ambiguous_duplicate_nickname():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=111,
                canonical_nickname="duplicate",
                hltv_team_id=9100009,
            ),
            ExpectedPlayer(
                hltv_player_id=222,
                canonical_nickname="duplicate",
                hltv_team_id=9100006,
            ),
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="steam-a",
                aliases=["duplicate"],
            )
        ],
        observed_teams=[],
    )

    resolution = result.player_resolutions[0]
    assert resolution.status in {STATUS_NEEDS_REVIEW, STATUS_UNRESOLVED}
    assert resolution.hltv_player_id is None


def test_conflict_scenario_does_not_confidently_assign_both_to_one_player():
    context = _context(
        expected_players=[
            ExpectedPlayer(
                hltv_player_id=9000003,
                canonical_nickname="Kr4nix",
                hltv_team_id=9100006,
            )
        ],
    )

    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(
                steam_id_64="steam-strong",
                aliases=["Kr4nix"],
            ),
            ObservedPlayer(
                steam_id_64="steam-weak",
                aliases=["Kr4nixgod"],
            ),
        ],
        observed_teams=[],
    )

    confident = [
        resolution
        for resolution in result.player_resolutions
        if resolution.status in {STATUS_CONFIRMED, STATUS_AUTO_CONFIDENT}
    ]
    needs_review = [
        resolution
        for resolution in result.player_resolutions
        if resolution.status == STATUS_NEEDS_REVIEW
    ]
    assert len(confident) == 1
    assert confident[0].steam_id_64 == "steam-strong"
    assert len(needs_review) == 1
    assert needs_review[0].hltv_player_id is None


def _team_resolutions_by_raw(result):
    return {resolution.raw_name: resolution for resolution in result.team_resolutions}


# Player override in-context guard. Match 2396120 class: a global
# override 'zEnith' steam id -> voltra, while voltra plays for neither team.
_TEAM_A, _TEAM_B = 1001, 1002
_ZENITH_STEAM = "76561198000000001"
_VOLTRA_ID = 9001


def _five_man_rosters(extra_players=()):
    team_a = ["zEnith", "aaa1", "aaa2", "aaa3", "aaa4"]
    team_b = ["bbb0", "bbb1", "bbb2", "bbb3", "bbb4"]
    players = [
        ExpectedPlayer(
            hltv_player_id=100 + index,
            canonical_nickname=name,
            hltv_team_id=_TEAM_A,
        )
        for index, name in enumerate(team_a)
    ] + [
        ExpectedPlayer(
            hltv_player_id=200 + index,
            canonical_nickname=name,
            hltv_team_id=_TEAM_B,
        )
        for index, name in enumerate(team_b)
    ]
    return [*players, *extra_players]


def _guard_context(player_overrides, expected_players):
    return _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=_TEAM_A, canonical_name="Team A"),
            ExpectedTeam(hltv_team_id=_TEAM_B, canonical_name="Team B"),
        ],
        expected_players=expected_players,
        player_overrides=player_overrides,
    )


def _resolve_zenith(context):
    result = IdentityResolver().resolve(
        context,
        observed_players=[
            ObservedPlayer(steam_id_64=_ZENITH_STEAM, aliases=["zEnith"])
        ],
        observed_teams=[],
    )
    return result.player_resolutions[0]


def test_global_player_override_ignored_when_target_not_in_complete_roster():
    context = _guard_context(
        {
            _ZENITH_STEAM: ManualPlayerOverride(
                steam_id_64=_ZENITH_STEAM,
                hltv_player_id=_VOLTRA_ID,
                canonical_nickname="voltra",
                reason="global correction",
                override_id=77,
            )
        },
        _five_man_rosters(),
    )

    resolution = _resolve_zenith(context)

    assert resolution.method != METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_player_id == 100
    assert resolution.canonical_nickname == "zEnith"
    assert resolution.hltv_team_id == _TEAM_A
    ignored = resolution.evidence["override_out_of_context"]
    assert ignored["override_id"] == 77
    assert ignored["hltv_player_id"] == _VOLTRA_ID
    assert ignored["expected_team_ids"] == (_TEAM_A, _TEAM_B)


def test_global_player_override_applies_to_stand_in_listed_in_roster():
    stand_in = ExpectedPlayer(
        hltv_player_id=_VOLTRA_ID,
        canonical_nickname="voltra",
        hltv_team_id=_TEAM_A,
    )
    context = _guard_context(
        {
            _ZENITH_STEAM: ManualPlayerOverride(
                steam_id_64=_ZENITH_STEAM,
                hltv_player_id=_VOLTRA_ID,
                override_id=77,
            )
        },
        _five_man_rosters(extra_players=[stand_in]),
    )

    resolution = _resolve_zenith(context)

    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.status == STATUS_CONFIRMED
    assert resolution.hltv_player_id == _VOLTRA_ID
    assert resolution.hltv_team_id == _TEAM_A
    assert "override_out_of_context" not in resolution.evidence


def test_global_player_override_applies_when_override_records_a_match_team():
    context = _guard_context(
        {
            _ZENITH_STEAM: ManualPlayerOverride(
                steam_id_64=_ZENITH_STEAM,
                hltv_player_id=_VOLTRA_ID,
                hltv_team_id=_TEAM_B,
                override_id=77,
            )
        },
        _five_man_rosters(),
    )

    resolution = _resolve_zenith(context)

    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_player_id == _VOLTRA_ID


def test_global_player_override_applies_when_roster_is_incomplete():
    partial_roster = _five_man_rosters()[:7]  # team B has only 2 players
    context = _guard_context(
        {
            _ZENITH_STEAM: ManualPlayerOverride(
                steam_id_64=_ZENITH_STEAM,
                hltv_player_id=_VOLTRA_ID,
                canonical_nickname="voltra",
            )
        },
        partial_roster,
    )

    resolution = _resolve_zenith(context)

    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_player_id == _VOLTRA_ID


def test_global_player_override_applies_when_roster_is_empty():
    context = _guard_context(
        {
            _ZENITH_STEAM: ManualPlayerOverride(
                steam_id_64=_ZENITH_STEAM,
                hltv_player_id=_VOLTRA_ID,
            )
        },
        [],
    )

    resolution = _resolve_zenith(context)

    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_player_id == _VOLTRA_ID


def test_match_scoped_player_override_applies_unconditionally():
    context = _guard_context(
        {
            _ZENITH_STEAM: ManualPlayerOverride(
                steam_id_64=_ZENITH_STEAM,
                hltv_player_id=_VOLTRA_ID,
                match_id="match-1",
                override_id=78,
            )
        },
        _five_man_rosters(),
    )

    resolution = _resolve_zenith(context)

    assert resolution.method == METHOD_MANUAL_OVERRIDE
    assert resolution.hltv_player_id == _VOLTRA_ID
    assert "override_out_of_context" not in resolution.evidence


def _context(
    expected_teams=None,
    expected_players=None,
    known_steam_mappings=None,
    player_overrides=None,
    team_overrides=None,
    roster_source=None,
    roster_evidence=None,
):
    return MatchIdentityContext(
        match_id="match-1",
        map_partition="map-1",
        expected_teams=expected_teams
        if expected_teams is not None
        else [
            ExpectedTeam(hltv_team_id=9100009, canonical_name="Alpha.Game"),
            ExpectedTeam(hltv_team_id=9100006, canonical_name="Vanguard"),
        ],
        expected_players=expected_players if expected_players is not None else [],
        known_steam_mappings=known_steam_mappings or {},
        player_overrides=player_overrides or {},
        team_overrides=team_overrides or {},
        roster_source=roster_source,
        roster_evidence=roster_evidence or {},
    )


# Team one-to-one and roster over clan. Match 2390483 class: the
# global alias 'fuzos' points at ARCTIC 7XBET (9100007) although Fuzos (9100012)
# is the other team of the match; both clans then resolve to one team id.
_ARCTIC_ID, _FUZOS_ID, _THIRD_ID = 9100007, 9100012, 7777
_ARCTIC_NICKS = ("ArcA", "ArcB", "ArcC", "ArcD", "ArcE", "ArcF")
_FUZOS_NICKS = ("FuzV", "FuzW", "FuzX", "FuzY", "FuzZ")


def _fuzos_context(team_overrides=None, expected_teams=None):
    return _context(
        expected_teams=expected_teams
        or [
            ExpectedTeam(hltv_team_id=_ARCTIC_ID, canonical_name="ARCTIC 7XBET"),
            ExpectedTeam(hltv_team_id=_FUZOS_ID, canonical_name="Fuzos"),
        ],
        expected_players=[
            *(
                ExpectedPlayer(
                    hltv_player_id=300 + index,
                    canonical_nickname=nick,
                    hltv_team_id=_ARCTIC_ID,
                )
                for index, nick in enumerate(_ARCTIC_NICKS)
            ),
            *(
                ExpectedPlayer(
                    hltv_player_id=400 + index,
                    canonical_nickname=nick,
                    hltv_team_id=_FUZOS_ID,
                )
                for index, nick in enumerate(_FUZOS_NICKS)
            ),
        ],
        team_overrides=team_overrides,
    )


def _fuzos_override(match_id=None):
    return {
        "fuzos": ManualTeamOverride(
            raw_name_normalized="fuzos",
            hltv_team_id=_ARCTIC_ID,
            canonical_team_name="ARCTIC 7XBET",
            reason="old alias",
            author="analyst",
            match_id=match_id,
            override_id=41,
        )
    }


def _observed(nicks, clan, first_steam=1):
    return [
        ObservedPlayer(
            steam_id_64=f"steam-{clan}-{first_steam + index}",
            aliases=[nick],
            clan_names=[clan],
        )
        for index, nick in enumerate(nicks)
    ]


def _resolve_fuzos_map(context, arctic_nicks=_ARCTIC_NICKS, fuzos_nicks=_FUZOS_NICKS):
    return IdentityResolver().resolve(
        context,
        observed_players=[
            *_observed(arctic_nicks, "ARCTIC 7XBET"),
            *_observed(fuzos_nicks, "Fuzos"),
        ],
        observed_teams=[
            ObservedTeam(raw_name="ARCTIC 7XBET"),
            ObservedTeam(raw_name="Fuzos"),
        ],
    )


def test_roster_overrides_clan_that_shares_the_other_teams_id():
    result = _resolve_fuzos_map(_fuzos_context(team_overrides=_fuzos_override()))

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["ARCTIC 7XBET"].hltv_team_id == _ARCTIC_ID
    assert by_raw["Fuzos"].hltv_team_id == _FUZOS_ID
    assert by_raw["Fuzos"].canonical_name == "Fuzos"
    assert by_raw["Fuzos"].method == METHOD_ROSTER_VOTE
    assert by_raw["Fuzos"].evidence["reason"] == "roster_over_clan"
    assert by_raw["Fuzos"].evidence["clan_resolution"]["hltv_team_id"] == _ARCTIC_ID
    assert by_raw["Fuzos"].evidence["roster_votes"] == {str(_FUZOS_ID): 5}
    assert result.summary_counts["teams_roster_over_clan"] == 1
    assert len({r.hltv_team_id for r in result.team_resolutions}) == 2
    fuzos_players = [
        r for r in result.player_resolutions if r.canonical_nickname in _FUZOS_NICKS
    ]
    assert {r.hltv_team_id for r in fuzos_players} == {_FUZOS_ID}


def test_roster_does_not_change_a_clan_it_agrees_with():
    result = _resolve_fuzos_map(_fuzos_context())

    assert all(r.method != METHOD_ROSTER_VOTE for r in result.team_resolutions)
    assert "teams_roster_over_clan" not in result.summary_counts
    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["ARCTIC 7XBET"].hltv_team_id == _ARCTIC_ID
    assert by_raw["Fuzos"].hltv_team_id == _FUZOS_ID


def test_match_scoped_override_is_kept_by_roster_step_but_cannot_share_an_id():
    # A match-scoped override is a deliberate correction: the roster does not
    # replace it. When it points both clans at one team, the roster-confirmed
    # clan keeps the id and the override clan is flagged, never both silently.
    result = _resolve_fuzos_map(
        _fuzos_context(team_overrides=_fuzos_override(match_id="match-1"))
    )

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["ARCTIC 7XBET"].hltv_team_id == _ARCTIC_ID
    assert by_raw["Fuzos"].method == METHOD_CONFLICT
    assert by_raw["Fuzos"].status == STATUS_NEEDS_REVIEW
    assert by_raw["Fuzos"].evidence["override"]["match_id"] == "match-1"


def test_two_clans_sharing_an_id_without_roster_evidence_give_way_loudly():
    # Only two Fuzos players are recognised: not enough for a roster decision.
    result = _resolve_fuzos_map(
        _fuzos_context(team_overrides=_fuzos_override()),
        fuzos_nicks=("FuzV", "FuzW", "unknown1", "unknown2", "unknown3"),
    )

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["ARCTIC 7XBET"].hltv_team_id == _ARCTIC_ID
    loser = by_raw["Fuzos"]
    assert loser.hltv_team_id is None
    assert loser.status == STATUS_NEEDS_REVIEW
    assert loser.method == METHOD_CONFLICT
    assert loser.evidence["reason"] == "duplicate_hltv_team_assignment"
    assert loser.evidence["conflict_with_raw_name"] == "ARCTIC 7XBET"
    assert result.summary_counts["teams_duplicate_assignment"] == 1


def test_renamed_clan_of_one_team_keeps_the_id_when_roster_confirms_both():
    context = _fuzos_context()
    result = IdentityResolver().resolve(
        context,
        observed_players=[
            *_observed(_ARCTIC_NICKS[:3], "ARCTIC 7XBET"),
            *_observed(_ARCTIC_NICKS[3:], "Team ARCTIC 7XBET"),
        ],
        observed_teams=[
            ObservedTeam(raw_name="ARCTIC 7XBET"),
            ObservedTeam(raw_name="Team ARCTIC 7XBET"),
        ],
    )

    ids = [r.hltv_team_id for r in result.team_resolutions]
    # Each spelling carries three recognised players of the same team.
    assert ids == [_ARCTIC_ID, _ARCTIC_ID]
    assert all(r.status == STATUS_AUTO_CONFIDENT for r in result.team_resolutions)


def test_extra_clan_spelling_is_kept_when_the_other_team_is_on_the_map():
    result = IdentityResolver().resolve(
        _fuzos_context(),
        observed_players=[
            *_observed(_ARCTIC_NICKS, "ARCTIC 7XBET"),
            *_observed(_FUZOS_NICKS[:3], "Fuzos"),
            *_observed(_FUZOS_NICKS[3:], "Team Fuzos"),
        ],
        observed_teams=[
            ObservedTeam(raw_name="ARCTIC 7XBET"),
            ObservedTeam(raw_name="Fuzos"),
            ObservedTeam(raw_name="Team Fuzos"),
        ],
    )

    assert [r.hltv_team_id for r in result.team_resolutions] == [
        _ARCTIC_ID,
        _FUZOS_ID,
        _FUZOS_ID,
    ]


def test_roster_vote_resolution_is_not_promoted_to_the_alias_dictionary():
    from cs_data_pipeline.identity_resolution.postgres_repository.results import (
        _should_promote_team,
    )

    result = _resolve_fuzos_map(_fuzos_context(team_overrides=_fuzos_override()))
    by_raw = _team_resolutions_by_raw(result)

    assert not _should_promote_team(by_raw["Fuzos"])
    assert _should_promote_team(by_raw["ARCTIC 7XBET"])


# Roster vote for an unresolved clan. Match 2395384 class: the clan
# name does not resemble the HLTV name (XG.Dexsport vs XG, OR Esports vs Outer
# Ring), no alias exists, the map roster is complete and the players of the
# clan are the HLTV players of one expected team.
_OUTER_RING_ID, _ZETCLIC_ID = 9001, 9002
_OUTER_RING_NICKS = ("OrA", "OrB", "OrC", "OrD", "OrE")
_ZETCLIC_NICKS = ("ZetV", "ZetW", "ZetX", "ZetY", "ZetZ")


def _unresolved_clan_context():
    return _context(
        expected_teams=[
            ExpectedTeam(hltv_team_id=_OUTER_RING_ID, canonical_name="Outer Ring"),
            ExpectedTeam(hltv_team_id=_ZETCLIC_ID, canonical_name="Zetclic"),
        ],
        expected_players=[
            *(
                ExpectedPlayer(
                    hltv_player_id=500 + index,
                    canonical_nickname=nick,
                    hltv_team_id=_OUTER_RING_ID,
                )
                for index, nick in enumerate(_OUTER_RING_NICKS)
            ),
            *(
                ExpectedPlayer(
                    hltv_player_id=600 + index,
                    canonical_nickname=nick,
                    hltv_team_id=_ZETCLIC_ID,
                )
                for index, nick in enumerate(_ZETCLIC_NICKS)
            ),
        ],
    )


def _resolve_unresolved_clan_map(
    or_clan_nicks=_OUTER_RING_NICKS,
    zetclor_clan_nicks=_ZETCLIC_NICKS,
    context=None,
):
    return IdentityResolver().resolve(
        context or _unresolved_clan_context(),
        observed_players=[
            *_observed(or_clan_nicks, "OR Esports"),
            *_observed(zetclor_clan_nicks, "Zetclic"),
        ],
        observed_teams=[
            ObservedTeam(raw_name="OR Esports"),
            ObservedTeam(raw_name="Zetclic"),
        ],
    )


def test_unresolved_clan_takes_the_team_its_players_belong_to():
    result = _resolve_unresolved_clan_map()

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["Zetclic"].hltv_team_id == _ZETCLIC_ID
    ic = by_raw["OR Esports"]
    assert ic.hltv_team_id == _OUTER_RING_ID
    assert ic.canonical_name == "Outer Ring"
    assert ic.status == STATUS_AUTO_CONFIDENT
    assert ic.method == METHOD_ROSTER_VOTE
    assert ic.evidence["reason"] == "roster_for_unresolved_clan"
    assert ic.evidence["roster_votes"] == {str(_OUTER_RING_ID): 5}
    assert ic.evidence["clan_resolution"]["hltv_team_id"] is None
    assert result.summary_counts["teams_roster_over_clan"] == 1
    ic_players = [
        r for r in result.player_resolutions if r.canonical_nickname in _OUTER_RING_NICKS
    ]
    assert {r.hltv_team_id for r in ic_players} == {_OUTER_RING_ID}


def test_unresolved_clan_with_a_clear_majority_takes_the_voted_team():
    # three players of Outer Ring and two the roster does not know: 3 against 0
    result = _resolve_unresolved_clan_map(
        or_clan_nicks=("OrA", "OrB", "OrC", "unknown1", "unknown2")
    )

    ic = _team_resolutions_by_raw(result)["OR Esports"]
    assert ic.hltv_team_id == _OUTER_RING_ID
    assert ic.evidence["roster_votes"] == {str(_OUTER_RING_ID): 3}


def test_unresolved_clan_with_too_few_votes_stays_for_review():
    result = _resolve_unresolved_clan_map(
        or_clan_nicks=("OrA", "OrB", "unknown1", "unknown2", "unknown3")
    )

    ic = _team_resolutions_by_raw(result)["OR Esports"]
    assert ic.hltv_team_id is None
    assert ic.status == STATUS_NEEDS_REVIEW
    assert ic.method != METHOD_ROSTER_VOTE


def test_unresolved_clan_with_split_votes_stays_for_review():
    # three players of each team under one clan: no team wins
    result = _resolve_unresolved_clan_map(
        or_clan_nicks=("OrA", "OrB", "OrC", "ZetV", "ZetW", "ZetX"),
        zetclor_clan_nicks=("ZetY", "ZetZ"),
    )

    ic = _team_resolutions_by_raw(result)["OR Esports"]
    assert ic.hltv_team_id is None
    assert ic.status == STATUS_NEEDS_REVIEW


def test_unresolved_clan_does_not_take_a_team_another_clan_already_holds():
    # three players under OR Esports are Zetclic players, and the clan Zetclic
    # resolved to Zetclic by its name: one id per team on a map
    result = _resolve_unresolved_clan_map(
        or_clan_nicks=("ZetV", "ZetW", "ZetX", "unknown1", "unknown2"),
        zetclor_clan_nicks=("ZetY", "ZetZ", "unknown3", "unknown4", "unknown5"),
    )

    by_raw = _team_resolutions_by_raw(result)
    assert by_raw["Zetclic"].hltv_team_id == _ZETCLIC_ID
    assert by_raw["OR Esports"].hltv_team_id is None
    assert by_raw["OR Esports"].status == STATUS_NEEDS_REVIEW


def test_two_unresolved_clans_voting_for_one_team_both_stay_for_review():
    context = _unresolved_clan_context()
    result = IdentityResolver().resolve(
        context,
        observed_players=[
            *_observed(_OUTER_RING_NICKS[:3], "OR Esports"),
            *_observed(_OUTER_RING_NICKS[3:], "ICE", first_steam=10),
            *_observed(_OUTER_RING_NICKS[:3], "Ring Esports", first_steam=20),
        ],
        observed_teams=[
            ObservedTeam(raw_name="OR Esports"),
            ObservedTeam(raw_name="Ring Esports"),
        ],
    )

    assert [r.hltv_team_id for r in result.team_resolutions] == [None, None]


def test_unresolved_clan_roster_vote_is_not_promoted_to_the_alias_dictionary():
    from cs_data_pipeline.identity_resolution.postgres_repository.results import (
        _should_promote_team,
    )

    by_raw = _team_resolutions_by_raw(_resolve_unresolved_clan_map())

    assert not _should_promote_team(by_raw["OR Esports"])
    assert _should_promote_team(by_raw["Zetclic"])

