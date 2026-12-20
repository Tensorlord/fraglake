"""Dataclasses used by the pure identity resolution core."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence


@dataclass(frozen=True)
class ExpectedTeam:
    hltv_team_id: int
    canonical_name: str
    side: str | None = None
    team_slot: str | None = None


@dataclass(frozen=True)
class ExpectedPlayer:
    hltv_player_id: int
    canonical_nickname: str
    hltv_team_id: int
    roster_source: str | None = None
    map_stats_id: int | None = None
    source_team_name: str | None = None


@dataclass(frozen=True)
class ObservedPlayer:
    steam_id_64: str
    aliases: Sequence[str] = field(default_factory=tuple)
    clan_names: Sequence[str] = field(default_factory=tuple)
    evidence: Mapping[str, Any] = field(default_factory=dict)
    parser_team_side: str | None = None
    parser_team_id: int | None = None
    parser_team_slot: str | None = None


@dataclass(frozen=True)
class ObservedTeam:
    raw_name: str
    evidence: Mapping[str, Any] = field(default_factory=dict)
    parser_team_side: str | None = None
    parser_team_id: int | None = None
    parser_team_slot: str | None = None


@dataclass(frozen=True)
class ManualPlayerOverride:
    steam_id_64: str
    hltv_player_id: int
    canonical_nickname: str | None = None
    hltv_team_id: int | None = None
    reason: str | None = None
    author: str | None = None
    match_id: str | int | None = None
    map_partition: str | int | None = None
    override_id: int | None = None


@dataclass(frozen=True)
class ManualTeamOverride:
    raw_name_normalized: str
    hltv_team_id: int
    canonical_team_name: str | None = None
    reason: str | None = None
    author: str | None = None
    match_id: str | int | None = None
    map_partition: str | int | None = None
    override_id: int | None = None


@dataclass(frozen=True)
class DoNotMapEntry:
    """A Steam id declared not to be an HLTV player, with who says so and why."""

    steam_id_64: str
    entity_type: str
    reason: str
    author: str
    hltv_person_id: int | None = None


@dataclass(frozen=True)
class MatchIdentityContext:
    match_id: str | int
    map_partition: str | int | None
    expected_teams: Sequence[ExpectedTeam]
    expected_players: Sequence[ExpectedPlayer]
    known_steam_mappings: Mapping[str, int] = field(default_factory=dict)
    player_overrides: Mapping[str, ManualPlayerOverride] = field(default_factory=dict)
    team_overrides: Mapping[str, ManualTeamOverride] = field(default_factory=dict)
    match_key: str | int | None = None
    roster_source: str | None = None
    roster_evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CandidateEvidence:
    entity_id: int
    label: str
    score: float
    method: str
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PlayerResolution:
    steam_id_64: str
    hltv_player_id: int | None
    hltv_team_id: int | None
    canonical_nickname: str | None
    score: float
    status: str
    method: str
    raw_aliases: tuple[str, ...] = field(default_factory=tuple)
    candidates: tuple[CandidateEvidence, ...] = field(default_factory=tuple)
    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class TeamResolution:
    raw_name: str
    hltv_team_id: int | None
    canonical_name: str | None
    score: float
    status: str
    method: str
    candidates: tuple[CandidateEvidence, ...] = field(default_factory=tuple)
    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IdentityResolutionResult:
    player_resolutions: tuple[PlayerResolution, ...]
    team_resolutions: tuple[TeamResolution, ...]
    summary_counts: Mapping[str, Any]
