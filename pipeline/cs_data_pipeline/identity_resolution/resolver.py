"""Pure Python match-context identity resolver."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from difflib import SequenceMatcher
from typing import Iterable, Sequence

from .constants import (
    METHOD_COMPLEMENT_INFERRED,
    METHOD_CONFLICT,
    METHOD_FUZZY_UNIQUE,
    METHOD_KNOWN_STEAM_ID,
    METHOD_MANUAL_OVERRIDE,
    METHOD_NORMALIZED_EXACT,
    METHOD_ROSTER_VOTE,
    METHOD_SAFE_AFFIX,
    METHOD_TEAM_ALIAS,
    METHOD_UNRESOLVED,
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    STATUS_UNRESOLVED,
)
from .models import (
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
    TeamResolution,
)
from .normalization import normalize_alias, normalize_team_alias, team_alias_variants

_TEAM_CONFIDENT_THRESHOLD = 0.90
_PLAYER_CONFIDENT_THRESHOLD = 0.85
_MIN_MARGIN = 0.05
_TEAM_COMPLEMENT_MIN_SCORE = 0.40
_TEAM_COMPLEMENT_MIN_MARGIN_TO_USED = 0.10
_MATCH_TEAM_COUNT = 2
_COMPLETE_ROSTER_PLAYERS_PER_TEAM = 5
# A clan is re-assigned by roster only when a majority of a five-man line-up
# (and more than any other team) recognises its players.
_MIN_ROSTER_TEAM_VOTES = 3
_ROSTER_TEAM_SCORE = 0.95
_TEAM_COMPLEMENT_SEED_METHODS = {
    METHOD_NORMALIZED_EXACT,
    METHOD_SAFE_AFFIX,
}
_METHOD_RANK = {
    METHOD_MANUAL_OVERRIDE: 0,
    METHOD_KNOWN_STEAM_ID: 1,
    METHOD_NORMALIZED_EXACT: 2,
    METHOD_ROSTER_VOTE: 2,
    METHOD_TEAM_ALIAS: 3,
    METHOD_SAFE_AFFIX: 4,
    METHOD_COMPLEMENT_INFERRED: 5,
    METHOD_FUZZY_UNIQUE: 6,
    METHOD_CONFLICT: 7,
    METHOD_UNRESOLVED: 8,
}


class IdentityResolver:
    """Resolve observed parser identities against expected match rosters."""

    def resolve(
        self,
        context: MatchIdentityContext,
        observed_players: Iterable[ObservedPlayer],
        observed_teams: Iterable[ObservedTeam],
    ) -> IdentityResolutionResult:
        observed_player_rows = tuple(observed_players)
        observed_team_rows = tuple(observed_teams)
        team_resolutions = tuple(
            self._resolve_team(context, observed_team)
            for observed_team in observed_team_rows
        )
        # One id per team on a map: the roster of the players
        # under a clan overrides a disagreeing clan resolution, then no two
        # clans may still share one team id. Alias and override rows are not
        # edited; the decision is made for this map only.
        roster_votes = _roster_team_votes(context, observed_player_rows)
        team_resolutions = _apply_roster_over_clan(
            context,
            team_resolutions,
            roster_votes,
        )
        team_resolutions = _enforce_team_one_to_one(team_resolutions, roster_votes)
        team_resolutions = _apply_team_complement_inference(context, team_resolutions)
        player_resolutions = tuple(
            self._resolve_player(context, observed_player, team_resolutions)
            for observed_player in observed_player_rows
        )
        player_resolutions = self._enforce_one_to_one(player_resolutions)

        return IdentityResolutionResult(
            player_resolutions=player_resolutions,
            team_resolutions=team_resolutions,
            summary_counts=_summary_counts(
                player_resolutions,
                team_resolutions,
                context,
            ),
        )

    def _resolve_team(
        self,
        context: MatchIdentityContext,
        observed_team: ObservedTeam,
    ) -> TeamResolution:
        candidates = tuple(
            sorted(
                (
                    _score_team_candidate(observed_team.raw_name, expected_team)
                    for expected_team in context.expected_teams
                ),
                key=_candidate_sort_key,
            )
        )
        override = context.team_overrides.get(normalize_team_alias(observed_team.raw_name))
        if override is not None and _team_override_in_context(
            override,
            context.expected_teams,
        ):
            return _manual_team_resolution(
                observed_team,
                override,
                context.expected_teams,
                candidates,
            )

        ignored_override_evidence: dict[str, object] = {}
        if override is not None:
            # Out-of-context global override (match_id IS NULL, target team not
            # playing in this match): do not hijack the resolution; fall through
            # to normal match-context scoring and record why on the evidence.
            ignored_override_evidence = {
                "override_out_of_context": {
                    "override_id": override.override_id,
                    "alias_normalized": override.raw_name_normalized,
                    "hltv_team_id": override.hltv_team_id,
                    "expected_team_ids": tuple(
                        sorted(team.hltv_team_id for team in context.expected_teams)
                    ),
                }
            }

        confident = _unique_confident_candidate(candidates, _TEAM_CONFIDENT_THRESHOLD)
        if confident is None:
            status = STATUS_NEEDS_REVIEW if candidates else STATUS_UNRESOLVED
            return TeamResolution(
                raw_name=observed_team.raw_name,
                hltv_team_id=None,
                canonical_name=None,
                score=candidates[0].score if candidates else 0.0,
                status=status,
                method=METHOD_UNRESOLVED,
                candidates=candidates,
                evidence={
                    "reason": "no_unique_team_candidate",
                    **ignored_override_evidence,
                    **_observed_evidence(observed_team),
                },
            )

        return TeamResolution(
            raw_name=observed_team.raw_name,
            hltv_team_id=confident.entity_id,
            canonical_name=confident.label,
            score=confident.score,
            status=STATUS_AUTO_CONFIDENT,
            method=confident.method,
            candidates=candidates,
            evidence={
                **confident.details,
                **ignored_override_evidence,
                **_observed_evidence(observed_team),
            },
        )

    def _resolve_player(
        self,
        context: MatchIdentityContext,
        observed_player: ObservedPlayer,
        team_resolutions: tuple[TeamResolution, ...],
    ) -> PlayerResolution:
        expected_by_id = {
            player.hltv_player_id: player for player in context.expected_players
        }
        inferred_team_ids = _infer_player_team_ids(
            context.expected_teams,
            observed_player,
            team_resolutions,
        )
        candidates = tuple(
            sorted(
                (
                    _score_player_candidate(
                        observed_player,
                        expected_player,
                        inferred_team_ids,
                    )
                    for expected_player in context.expected_players
                ),
                key=_candidate_sort_key,
            )
        )
        override = context.player_overrides.get(observed_player.steam_id_64)
        ignored_override_evidence: dict[str, object] = {}
        if override is not None:
            if _player_override_in_context(override, context):
                return _manual_player_resolution(
                    observed_player,
                    override,
                    expected_by_id,
                    candidates,
                )
            # Out-of-context global override (match_id IS NULL, complete roster,
            # target not in the match's teams): do not hijack the resolution;
            # fall through to the roster path and record why on the evidence.
            ignored_override_evidence = {
                "override_out_of_context": {
                    "override_id": override.override_id,
                    "steam_id_64": override.steam_id_64,
                    "hltv_player_id": override.hltv_player_id,
                    "expected_team_ids": tuple(
                        sorted(team.hltv_team_id for team in context.expected_teams)
                    ),
                }
            }

        known_player_id = context.known_steam_mappings.get(observed_player.steam_id_64)
        if known_player_id in expected_by_id:
            expected_player = expected_by_id[known_player_id]
            return PlayerResolution(
                steam_id_64=observed_player.steam_id_64,
                hltv_player_id=expected_player.hltv_player_id,
                hltv_team_id=expected_player.hltv_team_id,
                canonical_nickname=expected_player.canonical_nickname,
                score=1.0,
                status=STATUS_CONFIRMED,
                method=METHOD_KNOWN_STEAM_ID,
                raw_aliases=tuple(observed_player.aliases),
                candidates=(
                    CandidateEvidence(
                        entity_id=expected_player.hltv_player_id,
                        label=expected_player.canonical_nickname,
                        score=1.0,
                        method=METHOD_KNOWN_STEAM_ID,
                        details={
                            "steam_id_64": observed_player.steam_id_64,
                            **_expected_player_evidence(expected_player),
                        },
                    ),
                    *candidates,
                ),
                evidence={
                    "steam_id_64": observed_player.steam_id_64,
                    **_expected_player_evidence(expected_player),
                    **ignored_override_evidence,
                    **_observed_evidence(observed_player),
                },
            )

        confident = _unique_confident_candidate(
            candidates,
            _PLAYER_CONFIDENT_THRESHOLD,
        )
        if confident is None:
            status = STATUS_NEEDS_REVIEW if candidates else STATUS_UNRESOLVED
            return PlayerResolution(
                steam_id_64=observed_player.steam_id_64,
                hltv_player_id=None,
                hltv_team_id=None,
                canonical_nickname=None,
                score=candidates[0].score if candidates else 0.0,
                status=status,
                method=METHOD_UNRESOLVED,
                raw_aliases=tuple(observed_player.aliases),
                candidates=candidates,
                evidence={
                    "reason": "no_unique_player_candidate",
                    **ignored_override_evidence,
                    **_observed_evidence(observed_player),
                },
            )

        expected_player = expected_by_id[confident.entity_id]
        return PlayerResolution(
            steam_id_64=observed_player.steam_id_64,
            hltv_player_id=expected_player.hltv_player_id,
            hltv_team_id=expected_player.hltv_team_id,
            canonical_nickname=expected_player.canonical_nickname,
            score=confident.score,
            status=STATUS_AUTO_CONFIDENT,
            method=confident.method,
            raw_aliases=tuple(observed_player.aliases),
            candidates=candidates,
            evidence={
                **confident.details,
                **ignored_override_evidence,
                **_observed_evidence(observed_player),
            },
        )

    def _enforce_one_to_one(
        self,
        player_resolutions: tuple[PlayerResolution, ...],
    ) -> tuple[PlayerResolution, ...]:
        by_player_id: dict[int, list[int]] = {}
        for index, resolution in enumerate(player_resolutions):
            if (
                resolution.hltv_player_id is not None
                and resolution.status in {STATUS_CONFIRMED, STATUS_AUTO_CONFIDENT}
            ):
                by_player_id.setdefault(resolution.hltv_player_id, []).append(index)

        replacements: dict[int, PlayerResolution] = {}
        for indexes in by_player_id.values():
            if len(indexes) < 2:
                continue
            winner = min(
                indexes,
                key=lambda index: (
                    -player_resolutions[index].score,
                    _METHOD_RANK.get(player_resolutions[index].method, 99),
                    player_resolutions[index].steam_id_64,
                ),
            )
            for index in indexes:
                if index == winner:
                    continue
                original = player_resolutions[index]
                replacements[index] = replace(
                    original,
                    hltv_player_id=None,
                    hltv_team_id=None,
                    canonical_nickname=None,
                    status=STATUS_NEEDS_REVIEW,
                    method=METHOD_CONFLICT,
                    evidence={
                        **dict(original.evidence),
                        "reason": "duplicate_hltv_player_assignment",
                        "conflict_with_steam_id_64": player_resolutions[winner].steam_id_64,
                    },
                )

        if not replacements:
            return player_resolutions
        return tuple(
            replacements.get(index, resolution)
            for index, resolution in enumerate(player_resolutions)
        )


# IdentityResolver holds no instance state (no __init__, no self.* assignments
# anywhere in the class), so a single shared instance is safe to reuse across
# calls and produces identical _resolve_team results to a fresh instance.
_SHARED_IDENTITY_RESOLVER = IdentityResolver()


def _roster_team_votes(
    context: MatchIdentityContext,
    observed_players: Sequence[ObservedPlayer],
) -> dict[str, Counter[int]]:
    """Count, per observed clan, the expected teams its players belong to.

    A player votes for the team of the expected player it is recognised as
    without any team context: a known steam id, or a unique confident name
    match. The clan a player is observed under is the player's own clan
    evidence, not a resolved team, so a wrong clan alias cannot vote.
    """
    expected_by_id = {
        player.hltv_player_id: player for player in context.expected_players
    }
    expected_team_ids = {team.hltv_team_id for team in context.expected_teams}
    votes: dict[str, Counter[int]] = {}
    for observed_player in observed_players:
        clan_keys = {
            key
            for key in (normalize_team_alias(name) for name in observed_player.clan_names)
            if key
        }
        if not clan_keys:
            continue
        expected_player = None
        known_player_id = context.known_steam_mappings.get(observed_player.steam_id_64)
        if known_player_id in expected_by_id:
            expected_player = expected_by_id[known_player_id]
        else:
            candidates = tuple(
                sorted(
                    (
                        _score_player_candidate(observed_player, candidate, set())
                        for candidate in context.expected_players
                    ),
                    key=_candidate_sort_key,
                )
            )
            confident = _unique_confident_candidate(
                candidates,
                _PLAYER_CONFIDENT_THRESHOLD,
            )
            if confident is not None:
                expected_player = expected_by_id[confident.entity_id]
        if expected_player is None or expected_player.hltv_team_id not in expected_team_ids:
            continue
        for key in clan_keys:
            votes.setdefault(key, Counter())[expected_player.hltv_team_id] += 1
    return votes


def _decisive_roster_team(votes: Counter[int] | None) -> int | None:
    """The team a clan's roster votes name, or None when they do not decide."""
    if not votes:
        return None
    ranked = votes.most_common(2)
    top_team_id, top_votes = ranked[0]
    if top_votes < _MIN_ROSTER_TEAM_VOTES:
        return None
    if len(ranked) > 1 and ranked[1][1] >= top_votes:
        return None
    return top_team_id


def _is_match_scoped_override(resolution: TeamResolution) -> bool:
    if resolution.method != METHOD_MANUAL_OVERRIDE:
        return False
    override = resolution.evidence.get("override")
    return isinstance(override, dict) and override.get("match_id") is not None


def _votes_evidence(votes: Counter[int] | None) -> dict[str, int]:
    return {str(team_id): count for team_id, count in sorted((votes or {}).items())}


def _apply_roster_over_clan(
    context: MatchIdentityContext,
    team_resolutions: tuple[TeamResolution, ...],
    roster_votes: dict[str, Counter[int]],
) -> tuple[TeamResolution, ...]:
    """Give a clan the team its players belong to, when the roster decides.

    A clan that resolved to another team id than its decisive roster vote is
    corrected. A clan that did not resolve at all (its name does
    not resemble the HLTV name, e.g. OG.Dexsport for OG) takes the voted team
    when the vote is decisive, the team is not already held by another clan of
    the map and no other unresolved clan claims it. A match-scoped manual
    override is a deliberate correction and stays. Without a decisive vote an
    unresolved clan is left to the complement inference.
    """
    expected_by_id = {team.hltv_team_id: team for team in context.expected_teams}
    updated: list[TeamResolution] = []
    for resolution in team_resolutions:
        votes = roster_votes.get(normalize_team_alias(resolution.raw_name))
        roster_team_id = _decisive_roster_team(votes)
        if (
            roster_team_id is None
            or roster_team_id not in expected_by_id
            or resolution.hltv_team_id is None
            or resolution.hltv_team_id == roster_team_id
            or _is_match_scoped_override(resolution)
        ):
            updated.append(resolution)
            continue
        updated.append(
            _resolution_from_roster_vote(
                resolution, expected_by_id[roster_team_id], votes
            )
        )

    held_team_ids = {
        resolution.hltv_team_id
        for resolution in updated
        if resolution.hltv_team_id is not None
        and resolution.status in {STATUS_CONFIRMED, STATUS_AUTO_CONFIDENT}
    }
    claims: dict[int, list[int]] = {}
    for index, resolution in enumerate(updated):
        if resolution.hltv_team_id is not None:
            continue
        roster_team_id = _decisive_roster_team(
            roster_votes.get(normalize_team_alias(resolution.raw_name))
        )
        if roster_team_id in expected_by_id and roster_team_id not in held_team_ids:
            claims.setdefault(roster_team_id, []).append(index)
    for roster_team_id, indexes in claims.items():
        if len(indexes) != 1:
            continue
        index = indexes[0]
        updated[index] = _resolution_from_roster_vote(
            updated[index],
            expected_by_id[roster_team_id],
            roster_votes.get(normalize_team_alias(updated[index].raw_name)),
            reason="roster_for_unresolved_clan",
        )
    return tuple(updated)


def _resolution_from_roster_vote(
    resolution: TeamResolution,
    roster_team: ExpectedTeam,
    votes: Counter[int] | None,
    *,
    reason: str = "roster_over_clan",
) -> TeamResolution:
    evidence = {
        "reason": reason,
        "roster_team_id": roster_team.hltv_team_id,
        "roster_votes": _votes_evidence(votes),
        "clan_resolution": {
            "hltv_team_id": resolution.hltv_team_id,
            "canonical_name": resolution.canonical_name,
            "status": resolution.status,
            "method": resolution.method,
            "score": resolution.score,
            "evidence": dict(resolution.evidence),
        },
    }
    return replace(
        resolution,
        hltv_team_id=roster_team.hltv_team_id,
        canonical_name=roster_team.canonical_name,
        score=_ROSTER_TEAM_SCORE,
        status=STATUS_AUTO_CONFIDENT,
        method=METHOD_ROSTER_VOTE,
        candidates=(
            CandidateEvidence(
                entity_id=roster_team.hltv_team_id,
                label=roster_team.canonical_name,
                score=_ROSTER_TEAM_SCORE,
                method=METHOD_ROSTER_VOTE,
                details=evidence,
            ),
            *resolution.candidates,
        ),
        evidence=evidence,
    )


def _enforce_team_one_to_one(
    team_resolutions: tuple[TeamResolution, ...],
    roster_votes: dict[str, Counter[int]],
) -> tuple[TeamResolution, ...]:
    """Two teams of a map never share one team id.

    Several clan spellings of one team are legitimate while the map also
    carries another team id, or while the roster of each such clan names the
    same team. Otherwise the clans that the roster does not confirm give way
    to the best one: they become `needs_review` with no id (loud in the
    audit), never a guess.
    """
    by_team_id: dict[int, list[int]] = {}
    for index, resolution in enumerate(team_resolutions):
        if (
            resolution.hltv_team_id is not None
            and resolution.status in {STATUS_CONFIRMED, STATUS_AUTO_CONFIDENT}
        ):
            by_team_id.setdefault(resolution.hltv_team_id, []).append(index)
    if len(by_team_id) != 1:
        return team_resolutions
    team_id, indexes = next(iter(by_team_id.items()))
    if len(indexes) < 2:
        return team_resolutions

    confirmed = {
        index
        for index in indexes
        if _decisive_roster_team(
            roster_votes.get(normalize_team_alias(team_resolutions[index].raw_name))
        )
        == team_id
    }
    if len(confirmed) == len(indexes):
        return team_resolutions
    winner = min(
        indexes,
        key=lambda index: (
            index not in confirmed,
            not _is_match_scoped_override(team_resolutions[index]),
            -team_resolutions[index].score,
            _METHOD_RANK.get(team_resolutions[index].method, 99),
            team_resolutions[index].raw_name,
        ),
    )
    keep = confirmed | {winner}
    replacements: dict[int, TeamResolution] = {}
    for index in indexes:
        if index in keep:
            continue
        original = team_resolutions[index]
        replacements[index] = replace(
            original,
            hltv_team_id=None,
            canonical_name=None,
            status=STATUS_NEEDS_REVIEW,
            method=METHOD_CONFLICT,
            evidence={
                **dict(original.evidence),
                "reason": "duplicate_hltv_team_assignment",
                "duplicate_hltv_team_id": team_id,
                "conflict_with_raw_name": team_resolutions[winner].raw_name,
            },
        )
    return tuple(
        replacements.get(index, resolution)
        for index, resolution in enumerate(team_resolutions)
    )


def _apply_team_complement_inference(
    context: MatchIdentityContext,
    team_resolutions: tuple[TeamResolution, ...],
) -> tuple[TeamResolution, ...]:
    expected_by_id: dict[int, ExpectedTeam] = {}
    if len(context.expected_teams) != 2:
        return team_resolutions
    for expected_team in context.expected_teams:
        if expected_team.hltv_team_id in expected_by_id:
            return team_resolutions
        expected_by_id[expected_team.hltv_team_id] = expected_team
    if len(expected_by_id) != 2:
        return team_resolutions

    normalized_aliases = [
        normalize_team_alias(resolution.raw_name)
        for resolution in team_resolutions
    ]
    if (
        len(team_resolutions) != 2
        or any(not alias for alias in normalized_aliases)
        or len(set(normalized_aliases)) != 2
    ):
        return team_resolutions

    direct_resolved = [
        resolution
        for resolution in team_resolutions
        if _is_team_complement_seed_resolution(resolution, set(expected_by_id))
    ]
    unresolved = [
        resolution
        for resolution in team_resolutions
        if resolution.hltv_team_id is None and resolution.method == METHOD_UNRESOLVED
    ]
    if len(direct_resolved) != 1 or len(unresolved) != 1:
        return team_resolutions

    seed_resolution = direct_resolved[0]
    remaining_resolution = unresolved[0]
    remaining_alias_norm = normalize_team_alias(remaining_resolution.raw_name)
    if remaining_alias_norm in context.team_overrides:
        return team_resolutions

    used_team_id = seed_resolution.hltv_team_id
    unused_team_ids = set(expected_by_id) - {used_team_id}
    if used_team_id is None or len(unused_team_ids) != 1:
        return team_resolutions
    unused_team_id = next(iter(unused_team_ids))

    if not remaining_resolution.candidates:
        return team_resolutions
    top_candidate = remaining_resolution.candidates[0]
    if (
        top_candidate.entity_id != unused_team_id
        or top_candidate.score < _TEAM_COMPLEMENT_MIN_SCORE
    ):
        return team_resolutions

    used_candidate = next(
        (
            candidate
            for candidate in remaining_resolution.candidates
            if candidate.entity_id == used_team_id
        ),
        None,
    )
    if used_candidate is None:
        return team_resolutions
    margin_to_used = round(top_candidate.score - used_candidate.score, 4)
    if margin_to_used < _TEAM_COMPLEMENT_MIN_MARGIN_TO_USED:
        return team_resolutions

    unused_team = expected_by_id[unused_team_id]
    complement_score = round(min(0.92, seed_resolution.score), 4)
    previous_evidence = {
        key: value
        for key, value in dict(remaining_resolution.evidence).items()
        if key != "reason"
    }
    evidence = {
        **previous_evidence,
        "reason": "unique_two_team_complement",
        "resolved_alias": seed_resolution.raw_name,
        "resolved_team_id": used_team_id,
        "remaining_expected_team_id": unused_team_id,
        "observed_team_alias_count": len(set(normalized_aliases)),
        "expected_team_count": len(expected_by_id),
        "remaining_alias_top_candidate_score": top_candidate.score,
        "remaining_alias_margin_to_used_team": margin_to_used,
    }
    complement_resolution = replace(
        remaining_resolution,
        hltv_team_id=unused_team.hltv_team_id,
        canonical_name=unused_team.canonical_name,
        score=complement_score,
        status=STATUS_AUTO_CONFIDENT,
        method=METHOD_COMPLEMENT_INFERRED,
        candidates=(
            CandidateEvidence(
                entity_id=unused_team.hltv_team_id,
                label=unused_team.canonical_name,
                score=complement_score,
                method=METHOD_COMPLEMENT_INFERRED,
                details=evidence,
            ),
            *remaining_resolution.candidates,
        ),
        evidence=evidence,
    )
    return tuple(
        complement_resolution if resolution is remaining_resolution else resolution
        for resolution in team_resolutions
    )


def _is_team_complement_seed_resolution(
    resolution: TeamResolution,
    expected_team_ids: set[int],
) -> bool:
    if resolution.hltv_team_id not in expected_team_ids:
        return False
    if (
        resolution.status == STATUS_CONFIRMED
        and resolution.method == METHOD_MANUAL_OVERRIDE
    ):
        return True
    return (
        resolution.status == STATUS_AUTO_CONFIDENT
        and resolution.method in _TEAM_COMPLEMENT_SEED_METHODS
    )


def _score_team_candidate(raw_name: str, expected_team: ExpectedTeam) -> CandidateEvidence:
    raw_norm = normalize_team_alias(raw_name)
    expected_norm = normalize_team_alias(expected_team.canonical_name)
    details: dict[str, object] = {
        "raw_normalized": raw_norm,
        "candidate_normalized": expected_norm,
    }

    if raw_norm and raw_norm == expected_norm:
        return CandidateEvidence(
            entity_id=expected_team.hltv_team_id,
            label=expected_team.canonical_name,
            score=0.99,
            method=METHOD_NORMALIZED_EXACT,
            details=details,
        )

    raw_variants = team_alias_variants(raw_norm)
    expected_variants = team_alias_variants(expected_norm)
    if expected_norm in raw_variants or raw_norm in expected_variants:
        return CandidateEvidence(
            entity_id=expected_team.hltv_team_id,
            label=expected_team.canonical_name,
            score=0.93,
            method=METHOD_SAFE_AFFIX,
            details={**details, "affix_variants": tuple(sorted(raw_variants))},
        )
    if raw_variants.intersection(expected_variants):
        return CandidateEvidence(
            entity_id=expected_team.hltv_team_id,
            label=expected_team.canonical_name,
            score=0.91,
            method=METHOD_SAFE_AFFIX,
            details={**details, "affix_variants": tuple(sorted(raw_variants))},
        )

    ratio = SequenceMatcher(None, raw_norm, expected_norm).ratio() if raw_norm else 0.0
    return CandidateEvidence(
        entity_id=expected_team.hltv_team_id,
        label=expected_team.canonical_name,
        score=round(ratio * 0.80, 4),
        method=METHOD_TEAM_ALIAS,
        details=details,
    )


def _manual_player_resolution(
    observed_player: ObservedPlayer,
    override: ManualPlayerOverride,
    expected_by_id: dict[int, ExpectedPlayer],
    candidates: tuple[CandidateEvidence, ...],
) -> PlayerResolution:
    expected_player = expected_by_id.get(override.hltv_player_id)
    canonical_nickname = (
        expected_player.canonical_nickname
        if expected_player is not None
        else override.canonical_nickname
    )
    hltv_team_id = (
        expected_player.hltv_team_id
        if expected_player is not None
        else override.hltv_team_id
    )
    return PlayerResolution(
        steam_id_64=observed_player.steam_id_64,
        hltv_player_id=override.hltv_player_id,
        hltv_team_id=hltv_team_id,
        canonical_nickname=canonical_nickname,
        score=1.0,
        status=STATUS_CONFIRMED,
        method=METHOD_MANUAL_OVERRIDE,
        raw_aliases=tuple(observed_player.aliases),
        candidates=(
            CandidateEvidence(
                entity_id=override.hltv_player_id,
                label=canonical_nickname or str(override.hltv_player_id),
                score=1.0,
                method=METHOD_MANUAL_OVERRIDE,
                details={
                    **_manual_override_evidence(override),
                    **_expected_player_evidence(expected_player),
                },
            ),
            *candidates,
        ),
        evidence={
            "override": _manual_override_evidence(override),
            **_expected_player_evidence(expected_player),
            **_observed_evidence(observed_player),
        },
    )


def _roster_is_complete(context: MatchIdentityContext) -> bool:
    """Whether the expected roster names a full line-up for every match team.

    Complete means: two expected teams, each with at least
    ``_COMPLETE_ROSTER_PLAYERS_PER_TEAM`` expected players. Anything less
    (no roster, one team's players missing, a partial map roster) is treated
    as unknown, and a global override is then trusted as before.
    """
    team_ids = {team.hltv_team_id for team in context.expected_teams}
    if len(team_ids) != _MATCH_TEAM_COUNT:
        return False
    players_per_team: dict[int, int] = {}
    for player in context.expected_players:
        players_per_team[player.hltv_team_id] = (
            players_per_team.get(player.hltv_team_id, 0) + 1
        )
    return all(
        players_per_team.get(team_id, 0) >= _COMPLETE_ROSTER_PLAYERS_PER_TEAM
        for team_id in team_ids
    )


def _player_override_in_context(
    override: ManualPlayerOverride,
    context: MatchIdentityContext,
) -> bool:
    """Whether a manual player override may be applied for this match.

    Match-scoped overrides (``match_id`` set) are deliberate per-match
    corrections and keep applying unconditionally, as do global overrides
    when the roster is not complete (nothing to check the target against).
    With a complete roster a global override (``match_id`` IS NULL) applies
    only when its target belongs to one of the match's teams: the target is on
    the roster (stand-ins listed in the map roster included) or the override
    itself records one of the match's teams. Otherwise the roster path decides
    (e.g. a global zEnith -> voltra override in a match voltra does not play).
    """
    if override.match_id is not None:
        return True
    if not _roster_is_complete(context):
        return True
    if any(
        player.hltv_player_id == override.hltv_player_id
        for player in context.expected_players
    ):
        return True
    return override.hltv_team_id in {
        team.hltv_team_id for team in context.expected_teams
    }


def _team_override_in_context(
    override: ManualTeamOverride,
    expected_teams: Sequence[ExpectedTeam],
) -> bool:
    """Whether a manual team override may be applied for this match.

    Match-scoped overrides (``match_id`` set) are deliberate per-match
    corrections and keep applying unconditionally. Global overrides
    (``match_id`` IS NULL) only apply when the override target is actually
    playing in this match; an out-of-context global override (e.g. a global
    'teamnova' -> Team Nova fe alias hijacking main-roster Team Nova matches) is
    ignored so normal match-context scoring decides.
    """
    if override.match_id is not None:
        return True
    expected_team_ids = {team.hltv_team_id for team in expected_teams}
    return override.hltv_team_id in expected_team_ids


def _manual_team_resolution(
    observed_team: ObservedTeam,
    override: ManualTeamOverride,
    expected_teams: Sequence[ExpectedTeam],
    candidates: tuple[CandidateEvidence, ...],
) -> TeamResolution:
    expected_by_id = {team.hltv_team_id: team for team in expected_teams}
    expected_team = expected_by_id.get(override.hltv_team_id)
    canonical_name = (
        expected_team.canonical_name
        if expected_team is not None
        else override.canonical_team_name
    )
    return TeamResolution(
        raw_name=observed_team.raw_name,
        hltv_team_id=override.hltv_team_id,
        canonical_name=canonical_name,
        score=1.0,
        status=STATUS_CONFIRMED,
        method=METHOD_MANUAL_OVERRIDE,
        candidates=(
            CandidateEvidence(
                entity_id=override.hltv_team_id,
                label=canonical_name or str(override.hltv_team_id),
                score=1.0,
                method=METHOD_MANUAL_OVERRIDE,
                details=_manual_override_evidence(override),
            ),
            *candidates,
        ),
        evidence={
            "override": _manual_override_evidence(override),
            **_observed_evidence(observed_team),
        },
    )


def _manual_override_evidence(
    override: ManualPlayerOverride | ManualTeamOverride,
) -> dict[str, object]:
    return {
        key: value
        for key, value in {
            "override_id": override.override_id,
            "match_id": override.match_id,
            "map_partition": override.map_partition,
            "reason": override.reason,
            "author": override.author,
        }.items()
        if value is not None
    }


def _expected_player_evidence(expected_player: ExpectedPlayer | None) -> dict[str, object]:
    if expected_player is None:
        return {}
    return {
        key: value
        for key, value in {
            "roster_source": expected_player.roster_source,
            "map_stats_id": expected_player.map_stats_id,
            "source_team_name": expected_player.source_team_name,
        }.items()
        if value is not None
    }


def _observed_evidence(
    observed: ObservedPlayer | ObservedTeam,
) -> dict[str, object]:
    evidence = dict(getattr(observed, "evidence", {}) or {})
    return {"observed": evidence} if evidence else {}


def _score_player_candidate(
    observed_player: ObservedPlayer,
    expected_player: ExpectedPlayer,
    inferred_team_ids: set[int],
) -> CandidateEvidence:
    canonical_norm = normalize_alias(expected_player.canonical_nickname)
    alias_norms = tuple(
        alias_norm
        for alias_norm in (normalize_alias(alias) for alias in observed_player.aliases)
        if alias_norm
    )

    score = 0.0
    method = METHOD_UNRESOLVED
    matched_alias = None
    if canonical_norm and canonical_norm in alias_norms:
        score = 0.96
        method = METHOD_NORMALIZED_EXACT
        matched_alias = canonical_norm
    else:
        for alias_norm in alias_norms:
            current_score, current_method = _fuzzy_player_alias_score(
                alias_norm,
                canonical_norm,
            )
            if current_score > score:
                score = current_score
                method = current_method
                matched_alias = alias_norm

    details: dict[str, object] = {
        "matched_alias_normalized": matched_alias,
        "candidate_normalized": canonical_norm,
        **_expected_player_evidence(expected_player),
    }
    if inferred_team_ids:
        details["inferred_team_ids"] = tuple(sorted(inferred_team_ids))
        if expected_player.hltv_team_id in inferred_team_ids:
            score = min(score + 0.03, 0.99)
            details["team_context"] = "matched"
        else:
            score = max(score - 0.12, 0.0)
            details["team_context"] = "mismatched"

    return CandidateEvidence(
        entity_id=expected_player.hltv_player_id,
        label=expected_player.canonical_nickname,
        score=round(score, 4),
        method=method,
        details=details,
    )


def _fuzzy_player_alias_score(alias_norm: str, canonical_norm: str) -> tuple[float, str]:
    if not alias_norm or not canonical_norm:
        return 0.0, METHOD_UNRESOLVED

    if alias_norm.startswith(canonical_norm) or canonical_norm.startswith(alias_norm):
        shorter = min(len(alias_norm), len(canonical_norm))
        longer = max(len(alias_norm), len(canonical_norm))
        length_ratio = shorter / longer
        return 0.82 + (0.08 * length_ratio), METHOD_FUZZY_UNIQUE

    if canonical_norm in alias_norm or alias_norm in canonical_norm:
        shorter = min(len(alias_norm), len(canonical_norm))
        longer = max(len(alias_norm), len(canonical_norm))
        length_ratio = shorter / longer
        return 0.78 + (0.08 * length_ratio), METHOD_FUZZY_UNIQUE

    ratio = SequenceMatcher(None, alias_norm, canonical_norm).ratio()
    if ratio >= 0.84:
        return ratio * 0.88, METHOD_FUZZY_UNIQUE
    return ratio * 0.70, METHOD_FUZZY_UNIQUE


def _infer_player_team_ids(
    expected_teams: Sequence[ExpectedTeam],
    observed_player: ObservedPlayer,
    team_resolutions: tuple[TeamResolution, ...],
) -> set[int]:
    team_ids: set[int] = set()
    expected_by_side = {
        team.side: team.hltv_team_id for team in expected_teams if team.side is not None
    }
    expected_by_slot = {
        team.team_slot: team.hltv_team_id
        for team in expected_teams
        if team.team_slot is not None
    }
    if observed_player.parser_team_id is not None:
        expected_ids = {team.hltv_team_id for team in expected_teams}
        if observed_player.parser_team_id in expected_ids:
            team_ids.add(observed_player.parser_team_id)
    if observed_player.parser_team_side in expected_by_side:
        team_ids.add(expected_by_side[observed_player.parser_team_side])
    if observed_player.parser_team_slot in expected_by_slot:
        team_ids.add(expected_by_slot[observed_player.parser_team_slot])

    resolved_by_raw_name = {
        normalize_team_alias(team.raw_name): team.hltv_team_id
        for team in team_resolutions
        if team.hltv_team_id is not None
    }
    for clan_name in observed_player.clan_names:
        clan_norm = normalize_team_alias(clan_name)
        if clan_norm in resolved_by_raw_name:
            team_ids.add(resolved_by_raw_name[clan_norm])
            continue
        clan_resolution = _SHARED_IDENTITY_RESOLVER._resolve_team(
            MatchIdentityContext(
                match_id="clan-context",
                map_partition=None,
                expected_teams=expected_teams,
                expected_players=(),
            ),
            ObservedTeam(raw_name=clan_name),
        )
        if clan_resolution.hltv_team_id is not None:
            team_ids.add(clan_resolution.hltv_team_id)

    return team_ids


def _unique_confident_candidate(
    candidates: tuple[CandidateEvidence, ...],
    threshold: float,
) -> CandidateEvidence | None:
    if not candidates or candidates[0].score < threshold:
        return None
    if len(candidates) == 1:
        return candidates[0]
    if candidates[0].score - candidates[1].score < _MIN_MARGIN:
        return None
    return candidates[0]


def _candidate_sort_key(candidate: CandidateEvidence) -> tuple[float, int, str, int]:
    return (
        -candidate.score,
        _METHOD_RANK.get(candidate.method, 99),
        candidate.label.lower(),
        candidate.entity_id,
    )


def _summary_counts(
    player_resolutions: tuple[PlayerResolution, ...],
    team_resolutions: tuple[TeamResolution, ...],
    context: MatchIdentityContext,
) -> dict[str, object]:
    counts: dict[str, object] = {
        "players_total": len(player_resolutions),
        "teams_total": len(team_resolutions),
    }
    for resolution in player_resolutions:
        key = f"players_{resolution.status}"
        counts[key] = int(counts.get(key, 0)) + 1
    for resolution in team_resolutions:
        key = f"teams_{resolution.status}"
        counts[key] = int(counts.get(key, 0)) + 1
        if resolution.method == METHOD_COMPLEMENT_INFERRED:
            counts["teams_complement_inferred"] = (
                int(counts.get("teams_complement_inferred", 0)) + 1
            )
        if resolution.method == METHOD_ROSTER_VOTE:
            counts["teams_roster_over_clan"] = (
                int(counts.get("teams_roster_over_clan", 0)) + 1
            )
        if resolution.evidence.get("reason") == "duplicate_hltv_team_assignment":
            counts["teams_duplicate_assignment"] = (
                int(counts.get("teams_duplicate_assignment", 0)) + 1
            )
    roster_evidence = dict(context.roster_evidence or {})
    if context.roster_source:
        counts["roster_source"] = context.roster_source
    if "expected_players" in roster_evidence:
        counts["roster_expected_players"] = roster_evidence["expected_players"]
    if "expected_teams" in roster_evidence:
        counts["roster_expected_teams"] = roster_evidence["expected_teams"]
    if "fallback_reason" in roster_evidence:
        counts["roster_fallback_reason"] = roster_evidence["fallback_reason"]
    map_performance = roster_evidence.get("map_performance")
    if isinstance(map_performance, dict):
        counts["map_performance_rows"] = map_performance.get("rows", 0)
        counts["map_performance_distinct_players"] = map_performance.get(
            "distinct_players",
            0,
        )
        counts["map_performance_distinct_teams"] = map_performance.get(
            "distinct_teams",
            0,
        )
    return counts
