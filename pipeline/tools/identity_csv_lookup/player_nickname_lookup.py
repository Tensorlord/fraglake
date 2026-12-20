"""Suggest HLTV player mappings for unmapped identity-resolution CSV rows.

The tool is intentionally read-only: it queries Postgres metadata, enriches a
CSV with mapping suggestions, and never writes override or dictionary tables.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from cs_data_pipeline.identity_resolution.normalization import normalize_alias
from tools.identity_mapping_ui.db import get_dsn


DEFAULT_MODE = "broad-fuzzy"
DEFAULT_FUZZY_MIN_SCORE = 0.78
DEFAULT_FUZZY_MIN_MARGIN = 0.05
DEFAULT_TOP_CANDIDATES = 10

EXTRA_FIELDS = (
    "suggestion_method",
    "suggestion_score",
    "suggestion_margin",
    "suggestion_status",
    "top_candidates_json",
    "team_evidence_json",
)


@dataclass(frozen=True)
class PlayerCandidate:
    hltv_player_id: int
    nickname: str
    nickname_norm: str
    hltv_player_url: str | None = None
    is_retired: bool | None = None


@dataclass(frozen=True)
class CandidateScore:
    candidate: PlayerCandidate
    score: float
    method: str


@dataclass(frozen=True)
class MatchContext:
    match_id: int
    map_partition: int | None
    match_date: date | None = None


@dataclass(frozen=True)
class TeamEvidence:
    hltv_team_id: int | None
    team_name: str | None
    source: str
    status: str
    details: Mapping[str, Any]


@dataclass(frozen=True)
class SuggestionConfig:
    mode: str = DEFAULT_MODE
    fuzzy_min_score: float = DEFAULT_FUZZY_MIN_SCORE
    fuzzy_min_margin: float = DEFAULT_FUZZY_MIN_MARGIN
    top_candidates: int = DEFAULT_TOP_CANDIDATES
    overwrite: bool = False


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    input_path = Path(args.input)
    output_path = Path(args.output) if args.output else default_output_path(input_path)
    config = SuggestionConfig(
        mode=args.mode,
        fuzzy_min_score=args.fuzzy_min_score,
        fuzzy_min_margin=args.fuzzy_min_margin,
        top_candidates=args.top_candidates,
        overwrite=args.overwrite,
    )

    rows, fieldnames = read_csv_rows(input_path, limit=args.limit)
    if not rows:
        write_csv_rows(output_path, fieldnames, rows)
        print(f"No input rows found. Wrote empty output: {output_path}")
        return 0

    dsn = ensure_sslmode_require(args.dsn or get_dsn())
    with connect_readonly(dsn) as conn:
        candidates = load_player_candidates(conn)
        suggestions = build_suggestions(rows, candidates, config=config)

        detail_index = (
            load_detail_contexts(Path(args.detail_csv))
            if args.detail_csv
            else {}
        )
        selected_contexts = selected_team_contexts(rows, suggestions, detail_index)
        pmp_rows = load_map_performance_team_rows(conn, selected_contexts)
        bridge_rows = load_bridge_team_rows(
            conn,
            {
                suggestion.candidate.hltv_player_id
                for suggestion in suggestions.values()
                if suggestion.candidate is not None
            },
        )

    enriched = enrich_rows(
        rows,
        suggestions,
        selected_contexts,
        pmp_rows,
        bridge_rows,
        config=config,
    )
    write_csv_rows(output_path, fieldnames, enriched)
    summary = summarize(enriched)
    print(f"Wrote suggested mappings: {output_path}")
    print(
        "Rows: {rows} | suggested: {suggested} | ambiguous: {ambiguous} | "
        "no_candidate: {no_candidate} | preserved: {preserved}".format(**summary)
    )
    return 0


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Suggest HLTV player mappings for an unmapped-player CSV.",
    )
    parser.add_argument("--input", required=True, help="Input unmapped-player CSV path.")
    parser.add_argument(
        "--output",
        help="Output CSV path. Defaults to a timestamped sibling of --input.",
    )
    parser.add_argument(
        "--detail-csv",
        help="Optional per-map detail CSV produced by the unmapped-player export.",
    )
    parser.add_argument(
        "--mode",
        choices=("exact-only", "conservative", "broad-fuzzy"),
        default=DEFAULT_MODE,
    )
    parser.add_argument("--limit", type=int, help="Optional row limit for smoke runs.")
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite already-filled found_target_hltv_id values.",
    )
    parser.add_argument(
        "--dsn",
        default=os.getenv("IDENTITY_RESOLUTION_POSTGRES_DSN"),
        help="Optional Postgres DSN. Defaults to identity UI DSN resolution.",
    )
    parser.add_argument(
        "--fuzzy-min-score",
        type=float,
        default=DEFAULT_FUZZY_MIN_SCORE,
        help="Minimum score for broad-fuzzy suggestions.",
    )
    parser.add_argument(
        "--fuzzy-min-margin",
        type=float,
        default=DEFAULT_FUZZY_MIN_MARGIN,
        help="Minimum top-vs-second margin for broad-fuzzy suggestions.",
    )
    parser.add_argument(
        "--top-candidates",
        type=int,
        default=DEFAULT_TOP_CANDIDATES,
        help="Number of ranked candidates to store in JSON evidence.",
    )
    return parser.parse_args(argv)


def default_output_path(input_path: Path) -> Path:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return input_path.with_name(f"{input_path.stem}_nickname_suggestions_{stamp}.csv")


def connect_readonly(dsn: str) -> Any:
    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor
    except Exception as exc:  # pragma: no cover - depends on local environment
        raise RuntimeError("psycopg2 is required for player nickname lookup") from exc

    conn = psycopg2.connect(dsn, cursor_factory=RealDictCursor)
    conn.set_session(readonly=True, autocommit=True)
    return conn


def ensure_sslmode_require(dsn: str) -> str:
    if not dsn:
        return dsn
    if dsn.startswith(("postgres://", "postgresql://")):
        parsed = urlsplit(dsn)
        params = dict(parse_qsl(parsed.query, keep_blank_values=True))
        params["sslmode"] = "require"
        return urlunsplit(
            (
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                urlencode(params),
                parsed.fragment,
            )
        )
    if "sslmode=" in dsn:
        return re.sub(r"sslmode=[^ ]+", "sslmode=require", dsn)
    return f"{dsn} sslmode=require"


def load_player_candidates(conn: Any) -> tuple[PlayerCandidate, ...]:
    sql = """
        SELECT
            hltv_player_id,
            nickname,
            hltv_player_url,
            is_retired
        FROM hltv_metadata_bronze.dim_players
        WHERE hltv_player_id IS NOT NULL
          AND nickname IS NOT NULL
          AND btrim(nickname) <> ''
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    candidates: list[PlayerCandidate] = []
    for row in rows:
        nickname = str(row["nickname"])
        nickname_norm = normalize_alias(nickname)
        if not nickname_norm:
            continue
        candidates.append(
            PlayerCandidate(
                hltv_player_id=int(row["hltv_player_id"]),
                nickname=nickname,
                nickname_norm=nickname_norm,
                hltv_player_url=_optional_text(row.get("hltv_player_url")),
                is_retired=row.get("is_retired"),
            )
        )
    return tuple(candidates)


def load_map_performance_team_rows(
    conn: Any,
    selected_contexts: Mapping[tuple[str, str], tuple[int, tuple[MatchContext, ...]]],
) -> tuple[dict[str, Any], ...]:
    player_ids = sorted({player_id for player_id, _contexts in selected_contexts.values()})
    match_ids = sorted(
        {
            context.match_id
            for _player_id, contexts in selected_contexts.values()
            for context in contexts
        }
    )
    if not player_ids or not match_ids:
        return ()

    sql = """
        SELECT
            pmp.match_hltv_id,
            pmp.map_order,
            pmp.player_hltv_id,
            pmp.team_hltv_id,
            COALESCE(pmp.team_name, t.team_name) AS team_name
        FROM hltv_metadata_bronze.player_map_performances pmp
        LEFT JOIN hltv_metadata_bronze.dim_teams t
            ON t.hltv_team_id = pmp.team_hltv_id
        WHERE pmp.player_hltv_id = ANY(%s)
          AND pmp.match_hltv_id = ANY(%s)
          AND pmp.team_hltv_id IS NOT NULL
    """
    with conn.cursor() as cur:
        cur.execute(sql, (player_ids, match_ids))
        return tuple(dict(row) for row in cur.fetchall())


def load_bridge_team_rows(
    conn: Any,
    player_ids: Iterable[int],
) -> tuple[dict[str, Any], ...]:
    ids = sorted(set(player_ids))
    if not ids:
        return ()
    sql = """
        SELECT
            btp.hltv_player_id AS player_hltv_id,
            btp.hltv_team_id,
            COALESCE(btp.team_name, t.team_name) AS team_name,
            btp.start_date,
            btp.end_date,
            btp.is_active
        FROM hltv_metadata_bronze.bridge_team_players btp
        LEFT JOIN hltv_metadata_bronze.dim_teams t
            ON t.hltv_team_id = btp.hltv_team_id
        WHERE btp.hltv_player_id = ANY(%s)
          AND btp.hltv_team_id IS NOT NULL
    """
    with conn.cursor() as cur:
        cur.execute(sql, (ids,))
        return tuple(dict(row) for row in cur.fetchall())


@dataclass(frozen=True)
class RowSuggestion:
    candidate: PlayerCandidate | None
    method: str
    status: str
    score: float
    margin: float
    ranked_candidates: tuple[CandidateScore, ...]


def build_suggestions(
    rows: Sequence[Mapping[str, str]],
    candidates: Sequence[PlayerCandidate],
    *,
    config: SuggestionConfig,
) -> dict[tuple[str, str], RowSuggestion]:
    by_norm: dict[str, list[PlayerCandidate]] = defaultdict(list)
    for candidate in candidates:
        by_norm[candidate.nickname_norm].append(candidate)

    suggestions: dict[tuple[str, str], RowSuggestion] = {}
    for row in rows:
        key = row_key(row)
        if key in suggestions:
            continue
        suggestions[key] = suggest_for_row(
            row,
            candidates,
            by_norm,
            config=config,
        )
    return suggestions


def suggest_for_row(
    row: Mapping[str, str],
    candidates: Sequence[PlayerCandidate],
    candidates_by_norm: Mapping[str, Sequence[PlayerCandidate]],
    *,
    config: SuggestionConfig,
) -> RowSuggestion:
    if row.get("found_target_hltv_id", "").strip() and not config.overwrite:
        return RowSuggestion(
            candidate=None,
            method="existing_value",
            status="existing_value_preserved",
            score=0.0,
            margin=0.0,
            ranked_candidates=(),
        )

    raw_identity = row.get("raw_identity", "")
    raw_norm = normalize_alias(raw_identity)
    exact_candidates = tuple(candidates_by_norm.get(raw_norm, ()))
    if len(exact_candidates) == 1:
        candidate = exact_candidates[0]
        ranked = (
            CandidateScore(candidate=candidate, score=0.96, method="exact_unique"),
        )
        return RowSuggestion(
            candidate=candidate,
            method="exact_unique",
            status="suggested",
            score=0.96,
            margin=0.96,
            ranked_candidates=ranked,
        )
    if len(exact_candidates) > 1:
        ranked = tuple(
            CandidateScore(candidate=candidate, score=0.96, method="exact_ambiguous")
            for candidate in sorted(exact_candidates, key=lambda item: item.hltv_player_id)
        )
        return RowSuggestion(
            candidate=None,
            method="ambiguous",
            status="ambiguous",
            score=0.96,
            margin=0.0,
            ranked_candidates=ranked,
        )
    if config.mode == "exact-only" or len(raw_norm) < 3:
        return RowSuggestion(
            candidate=None,
            method="no_candidate",
            status="no_candidate",
            score=0.0,
            margin=0.0,
            ranked_candidates=(),
        )

    threshold = 0.85 if config.mode == "conservative" else config.fuzzy_min_score
    margin_threshold = 0.05 if config.mode == "conservative" else config.fuzzy_min_margin
    ranked = rank_fuzzy_candidates(raw_norm, candidates, limit=config.top_candidates)
    if not ranked:
        return RowSuggestion(
            candidate=None,
            method="no_candidate",
            status="no_candidate",
            score=0.0,
            margin=0.0,
            ranked_candidates=(),
        )
    top = ranked[0]
    second_score = ranked[1].score if len(ranked) > 1 else 0.0
    margin = round(top.score - second_score, 4)
    if top.score >= threshold and margin >= margin_threshold:
        return RowSuggestion(
            candidate=top.candidate,
            method="fuzzy_unique",
            status="suggested",
            score=top.score,
            margin=margin,
            ranked_candidates=ranked,
        )
    return RowSuggestion(
        candidate=None,
        method="ambiguous" if top.score > 0 else "no_candidate",
        status="ambiguous" if top.score > 0 else "no_candidate",
        score=top.score,
        margin=margin,
        ranked_candidates=ranked,
    )


def rank_fuzzy_candidates(
    raw_norm: str,
    candidates: Sequence[PlayerCandidate],
    *,
    limit: int,
) -> tuple[CandidateScore, ...]:
    scores = [
        CandidateScore(
            candidate=candidate,
            score=score,
            method=method,
        )
        for candidate in candidates
        for score, method in (_fuzzy_player_alias_score(raw_norm, candidate.nickname_norm),)
        if score > 0
    ]
    scores.sort(
        key=lambda item: (
            -item.score,
            item.candidate.nickname.lower(),
            item.candidate.hltv_player_id,
        )
    )
    return tuple(scores[:limit])


def _fuzzy_player_alias_score(alias_norm: str, canonical_norm: str) -> tuple[float, str]:
    if not alias_norm or not canonical_norm:
        return 0.0, "unresolved"
    if alias_norm.startswith(canonical_norm) or canonical_norm.startswith(alias_norm):
        shorter = min(len(alias_norm), len(canonical_norm))
        longer = max(len(alias_norm), len(canonical_norm))
        length_ratio = shorter / longer
        return round(0.82 + (0.08 * length_ratio), 4), "fuzzy_prefix"
    if canonical_norm in alias_norm or alias_norm in canonical_norm:
        shorter = min(len(alias_norm), len(canonical_norm))
        longer = max(len(alias_norm), len(canonical_norm))
        length_ratio = shorter / longer
        return round(0.78 + (0.08 * length_ratio), 4), "fuzzy_contains"
    ratio = SequenceMatcher(None, alias_norm, canonical_norm).ratio()
    if ratio >= 0.84:
        return round(ratio * 0.88, 4), "fuzzy_similarity"
    return round(ratio * 0.70, 4), "fuzzy_similarity"


def selected_team_contexts(
    rows: Sequence[Mapping[str, str]],
    suggestions: Mapping[tuple[str, str], RowSuggestion],
    detail_index: Mapping[tuple[str, str], tuple[MatchContext, ...]],
) -> dict[tuple[str, str], tuple[int, tuple[MatchContext, ...]]]:
    contexts: dict[tuple[str, str], tuple[int, tuple[MatchContext, ...]]] = {}
    for row in rows:
        key = row_key(row)
        suggestion = suggestions.get(key)
        if suggestion is None or suggestion.candidate is None:
            continue
        row_contexts = detail_index.get(key) or tuple(
            context
            for context in (context_from_row(row),)
            if context is not None
        )
        if row_contexts:
            contexts[key] = (suggestion.candidate.hltv_player_id, row_contexts)
    return contexts


def choose_team_evidence(
    player_id: int,
    contexts: Sequence[MatchContext],
    pmp_rows: Sequence[Mapping[str, Any]],
    bridge_rows: Sequence[Mapping[str, Any]],
) -> TeamEvidence:
    wanted_keys = {
        (context.match_id, context.map_partition)
        for context in contexts
        if context.map_partition is not None
    }
    pmp_matches = [
        row
        for row in pmp_rows
        if _optional_int(row.get("player_hltv_id")) == player_id
        and (
            _optional_int(row.get("match_hltv_id")),
            _optional_int(row.get("map_order")),
        )
        in wanted_keys
    ]
    evidence = _select_unique_team(
        pmp_matches,
        source="player_map_performances",
        details={"matched_rows": len(pmp_matches), "contexts": len(contexts)},
    )
    if evidence.status != "missing":
        return evidence

    dated_bridge_matches = [
        row
        for row in bridge_rows
        if _optional_int(row.get("player_hltv_id")) == player_id
        and any(_bridge_row_valid_for_date(row, context.match_date) for context in contexts)
    ]
    evidence = _select_unique_team(
        dated_bridge_matches,
        source="bridge_team_players_date_valid",
        details={"matched_rows": len(dated_bridge_matches), "contexts": len(contexts)},
    )
    if evidence.status != "missing":
        return evidence

    active_bridge_matches = [
        row
        for row in bridge_rows
        if _optional_int(row.get("player_hltv_id")) == player_id and row.get("is_active")
    ]
    return _select_unique_team(
        active_bridge_matches,
        source="bridge_team_players_active",
        details={"matched_rows": len(active_bridge_matches), "contexts": len(contexts)},
    )


def _select_unique_team(
    rows: Sequence[Mapping[str, Any]],
    *,
    source: str,
    details: Mapping[str, Any],
) -> TeamEvidence:
    teams = {
        (_optional_int(row.get("team_hltv_id") or row.get("hltv_team_id")), _optional_text(row.get("team_name")))
        for row in rows
        if _optional_int(row.get("team_hltv_id") or row.get("hltv_team_id")) is not None
    }
    if len(teams) == 1:
        team_id, team_name = next(iter(teams))
        return TeamEvidence(
            hltv_team_id=team_id,
            team_name=team_name,
            source=source,
            status="unambiguous",
            details={**dict(details), "team_count": 1},
        )
    if len(teams) > 1:
        return TeamEvidence(
            hltv_team_id=None,
            team_name=None,
            source=source,
            status="ambiguous",
            details={
                **dict(details),
                "team_count": len(teams),
                "teams": [
                    {"hltv_team_id": team_id, "team_name": team_name}
                    for team_id, team_name in sorted(teams)
                ],
            },
        )
    return TeamEvidence(
        hltv_team_id=None,
        team_name=None,
        source=source,
        status="missing",
        details={**dict(details), "team_count": 0},
    )


def enrich_rows(
    rows: Sequence[Mapping[str, str]],
    suggestions: Mapping[tuple[str, str], RowSuggestion],
    selected_contexts: Mapping[tuple[str, str], tuple[int, tuple[MatchContext, ...]]],
    pmp_rows: Sequence[Mapping[str, Any]],
    bridge_rows: Sequence[Mapping[str, Any]],
    *,
    config: SuggestionConfig,
) -> list[dict[str, str]]:
    enriched: list[dict[str, str]] = []
    for row in rows:
        output = dict(row)
        suggestion = suggestions.get(row_key(row))
        if suggestion is None:
            enriched.append(output)
            continue

        output["suggestion_method"] = suggestion.method
        output["suggestion_score"] = _format_score(suggestion.score)
        output["suggestion_margin"] = _format_score(suggestion.margin)
        output["suggestion_status"] = suggestion.status
        output["top_candidates_json"] = candidate_scores_json(suggestion.ranked_candidates)

        if suggestion.candidate is None:
            output.setdefault("team_evidence_json", "")
            enriched.append(output)
            continue

        maybe_fill(output, "found_target_hltv_id", str(suggestion.candidate.hltv_player_id), config)
        maybe_fill(output, "found_canonical_nickname", suggestion.candidate.nickname, config)
        maybe_fill(output, "hltv_player_url", suggestion.candidate.hltv_player_url or "", config)
        maybe_fill(output, "match_confidence", suggestion.method, config)
        maybe_fill(
            output,
            "note",
            f"suggested_by_global_dim_players_{suggestion.method}",
            config,
        )

        context_entry = selected_contexts.get(row_key(row))
        if context_entry is not None:
            player_id, contexts = context_entry
            team_evidence = choose_team_evidence(player_id, contexts, pmp_rows, bridge_rows)
            output["team_evidence_json"] = team_evidence_json(team_evidence)
            if team_evidence.status == "unambiguous":
                maybe_fill(output, "found_hltv_team_id", str(team_evidence.hltv_team_id), config)
                maybe_fill(output, "found_team_name", team_evidence.team_name or "", config)
        enriched.append(output)
    return enriched


def maybe_fill(
    row: dict[str, str],
    field: str,
    value: str,
    config: SuggestionConfig,
) -> None:
    if not value:
        return
    if config.overwrite or not row.get(field, "").strip():
        row[field] = value


def read_csv_rows(
    path: Path,
    *,
    limit: int | None = None,
) -> tuple[list[dict[str, str]], list[str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows: list[dict[str, str]] = []
        for row in reader:
            rows.append({key: value or "" for key, value in row.items()})
            if limit is not None and len(rows) >= limit:
                break
    return rows, fieldnames


def write_csv_rows(
    path: Path,
    fieldnames: Sequence[str],
    rows: Sequence[Mapping[str, str]],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    output_fields = list(fieldnames)
    for field in EXTRA_FIELDS:
        if field not in output_fields:
            output_fields.append(field)
    for row in rows:
        for field in row:
            if field not in output_fields:
                output_fields.append(field)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=output_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def load_detail_contexts(
    path: Path,
) -> dict[tuple[str, str], tuple[MatchContext, ...]]:
    rows, _fields = read_csv_rows(path)
    grouped: dict[tuple[str, str], list[MatchContext]] = defaultdict(list)
    seen: set[tuple[tuple[str, str], MatchContext]] = set()
    for row in rows:
        context = context_from_row(row)
        if context is None:
            continue
        key = row_key(row)
        marker = (key, context)
        if marker in seen:
            continue
        seen.add(marker)
        grouped[key].append(context)
    return {key: tuple(value) for key, value in grouped.items()}


def context_from_row(row: Mapping[str, str]) -> MatchContext | None:
    match_id = _optional_int(row.get("match_id") or row.get("example_match_id"))
    if match_id is None:
        return None
    return MatchContext(
        match_id=match_id,
        map_partition=_optional_int(row.get("map_partition") or row.get("example_map_partition")),
        match_date=_optional_date(row.get("match_date") or row.get("example_match_date")),
    )


def row_key(row: Mapping[str, str]) -> tuple[str, str]:
    return (row.get("raw_identity", ""), str(row.get("steam_id_64", "")))


def candidate_scores_json(scores: Sequence[CandidateScore]) -> str:
    if not scores:
        return ""
    return json.dumps(
        [
            {
                "hltv_player_id": score.candidate.hltv_player_id,
                "nickname": score.candidate.nickname,
                "hltv_player_url": score.candidate.hltv_player_url,
                "is_retired": score.candidate.is_retired,
                "nickname_normalized": score.candidate.nickname_norm,
                "score": score.score,
                "method": score.method,
            }
            for score in scores
        ],
        ensure_ascii=False,
    )


def team_evidence_json(evidence: TeamEvidence) -> str:
    return json.dumps(
        {
            "hltv_team_id": evidence.hltv_team_id,
            "team_name": evidence.team_name,
            "source": evidence.source,
            "status": evidence.status,
            "details": evidence.details,
        },
        default=str,
        ensure_ascii=False,
    )


def summarize(rows: Sequence[Mapping[str, str]]) -> dict[str, int]:
    statuses = defaultdict(int)
    for row in rows:
        statuses[row.get("suggestion_status") or "unknown"] += 1
    return {
        "rows": len(rows),
        "suggested": statuses["suggested"],
        "ambiguous": statuses["ambiguous"],
        "no_candidate": statuses["no_candidate"],
        "preserved": statuses["existing_value_preserved"],
    }


def _bridge_row_valid_for_date(row: Mapping[str, Any], value: date | None) -> bool:
    if value is None:
        return False
    start_date = _optional_date(row.get("start_date"))
    end_date = _optional_date(row.get("end_date"))
    if start_date is not None and start_date > value:
        return False
    if end_date is not None and end_date < value:
        return False
    return True


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _optional_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text[:10]).date()
    except ValueError:
        return None


def _format_score(value: float) -> str:
    return f"{value:.4f}"


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
