"""Suggest HLTV team mappings for unresolved team-alias CSV rows.

This tool is read-only. It enriches CSV rows with proposed HLTV team IDs and
evidence, but never writes identity override or dictionary tables.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Mapping, Sequence

from cs_data_pipeline.identity_resolution.normalization import normalize_team_alias
from tools.identity_csv_lookup.player_nickname_lookup import ensure_sslmode_require
from tools.identity_mapping_ui.db import get_dsn


DEFAULT_MODE = "broad-fuzzy"
DEFAULT_MIN_SCORE = 0.72
DEFAULT_MIN_MARGIN = 0.08
DEFAULT_TOP_CANDIDATES = 10

GENERIC_TEAM_TOKENS = {
    "team",
    "esport",
    "esports",
    "gaming",
    "cs",
    "cs2",
    "club",
}
SPONSOR_TOKENS = {
    "1xbet",
    "33",
    "ac",
    "apogee",
    "globant",
    "hangzhou",
    "itemsatis",
    "na",
    "pusulabet",
    "roobet",
}
NOISE_TOKENS = GENERIC_TEAM_TOKENS | SPONSOR_TOKENS

EXTRA_FIELDS = (
    "suggestion_method",
    "suggestion_score",
    "suggestion_margin",
    "suggestion_status",
    "top_candidates_json",
    "match_context_json",
)


@dataclass(frozen=True)
class TeamCandidate:
    hltv_team_id: int
    team_name: str
    team_name_norm: str
    hltv_team_url: str | None = None


@dataclass(frozen=True)
class MatchContext:
    match_id: int
    team1_hltv_id: int | None
    team1_name: str | None
    team2_hltv_id: int | None
    team2_name: str | None
    hltv_match_url: str | None


@dataclass(frozen=True)
class CandidateScore:
    candidate: TeamCandidate
    score: float
    method: str
    details: Mapping[str, Any]


@dataclass(frozen=True)
class TeamSuggestion:
    candidate: TeamCandidate | None
    method: str
    status: str
    score: float
    margin: float
    ranked_candidates: tuple[CandidateScore, ...]
    match_context: MatchContext | None = None


@dataclass(frozen=True)
class SuggestionConfig:
    mode: str = DEFAULT_MODE
    min_score: float = DEFAULT_MIN_SCORE
    min_margin: float = DEFAULT_MIN_MARGIN
    top_candidates: int = DEFAULT_TOP_CANDIDATES
    overwrite: bool = False


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    input_path = Path(args.input)
    output_path = Path(args.output) if args.output else default_output_path(input_path)
    config = SuggestionConfig(
        mode=args.mode,
        min_score=args.min_score,
        min_margin=args.min_margin,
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
        candidates = load_team_candidates(conn)
        contexts = load_match_contexts(conn, _example_match_ids(rows))

    suggestions = build_suggestions(rows, candidates, contexts, config=config)
    enriched = enrich_rows(rows, suggestions, config=config)
    write_csv_rows(output_path, fieldnames, enriched)
    summary = summarize(enriched)
    print(f"Wrote team alias suggestions: {output_path}")
    print(
        "Rows: {rows} | suggested: {suggested} | existing: {existing} | "
        "ambiguous: {ambiguous} | no_candidate: {no_candidate}".format(**summary)
    )
    return 0


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Suggest HLTV team mappings for unresolved team-alias CSV rows.",
    )
    parser.add_argument("--input", required=True, help="Input team alias CSV path.")
    parser.add_argument(
        "--output",
        help="Output CSV path. Defaults to a timestamped sibling of --input.",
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
        help="Overwrite already-filled found_target_hltv_team_id values.",
    )
    parser.add_argument(
        "--dsn",
        default=os.getenv("IDENTITY_RESOLUTION_POSTGRES_DSN"),
        help="Optional Postgres DSN. Defaults to identity UI DSN resolution.",
    )
    parser.add_argument("--min-score", type=float, default=DEFAULT_MIN_SCORE)
    parser.add_argument("--min-margin", type=float, default=DEFAULT_MIN_MARGIN)
    parser.add_argument("--top-candidates", type=int, default=DEFAULT_TOP_CANDIDATES)
    return parser.parse_args(argv)


def default_output_path(input_path: Path) -> Path:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return input_path.with_name(f"{input_path.stem}_team_suggestions_{stamp}.csv")


def connect_readonly(dsn: str) -> Any:
    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor
    except Exception as exc:  # pragma: no cover - depends on local environment
        raise RuntimeError("psycopg2 is required for team alias lookup") from exc

    conn = psycopg2.connect(dsn, cursor_factory=RealDictCursor)
    conn.set_session(readonly=True, autocommit=True)
    return conn


def load_team_candidates(conn: Any) -> tuple[TeamCandidate, ...]:
    sql = """
        SELECT
            hltv_team_id,
            team_name,
            hltv_team_url
        FROM hltv_metadata_bronze.dim_teams
        WHERE hltv_team_id IS NOT NULL
          AND team_name IS NOT NULL
          AND btrim(team_name) <> ''
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    candidates: list[TeamCandidate] = []
    for row in rows:
        team_name = str(row["team_name"])
        name_norm = normalize_team_alias(team_name)
        if not name_norm:
            continue
        candidates.append(
            TeamCandidate(
                hltv_team_id=int(row["hltv_team_id"]),
                team_name=team_name,
                team_name_norm=name_norm,
                hltv_team_url=_optional_text(row.get("hltv_team_url")),
            )
        )
    return tuple(candidates)


def load_match_contexts(
    conn: Any,
    match_ids: Sequence[int],
) -> dict[int, MatchContext]:
    if not match_ids:
        return {}
    sql = """
        SELECT
            hltv_match_id,
            team1_hltv_id,
            team1_name,
            team2_hltv_id,
            team2_name,
            hltv_match_url
        FROM hltv_metadata_bronze.dim_matches
        WHERE hltv_match_id = ANY(%s)
    """
    with conn.cursor() as cur:
        cur.execute(sql, (list(match_ids),))
        rows = cur.fetchall()
    return {
        int(row["hltv_match_id"]): MatchContext(
            match_id=int(row["hltv_match_id"]),
            team1_hltv_id=_optional_int(row.get("team1_hltv_id")),
            team1_name=_optional_text(row.get("team1_name")),
            team2_hltv_id=_optional_int(row.get("team2_hltv_id")),
            team2_name=_optional_text(row.get("team2_name")),
            hltv_match_url=_optional_text(row.get("hltv_match_url")),
        )
        for row in rows
    }


def build_suggestions(
    rows: Sequence[Mapping[str, str]],
    candidates: Sequence[TeamCandidate],
    contexts: Mapping[int, MatchContext],
    *,
    config: SuggestionConfig,
) -> dict[int, TeamSuggestion]:
    suggestions: dict[int, TeamSuggestion] = {}
    for index, row in enumerate(rows):
        context = contexts.get(_optional_int(row.get("example_match_id")) or -1)
        suggestions[index] = suggest_for_row(row, candidates, context, config=config)
    return suggestions


def suggest_for_row(
    row: Mapping[str, str],
    candidates: Sequence[TeamCandidate],
    context: MatchContext | None,
    *,
    config: SuggestionConfig,
) -> TeamSuggestion:
    existing_id = _optional_int(row.get("found_target_hltv_team_id"))
    existing_candidate = (
        _candidate_by_id(candidates, existing_id) if existing_id is not None else None
    )
    if existing_candidate is not None and not config.overwrite:
        ranked = rank_team_candidates(
            raw_aliases(row),
            candidates,
            context,
            limit=config.top_candidates,
        )
        return TeamSuggestion(
            candidate=existing_candidate,
            method="existing_value",
            status="existing_value_preserved",
            score=1.0,
            margin=1.0,
            ranked_candidates=ranked,
            match_context=context,
        )

    aliases = raw_aliases(row)
    if config.mode == "exact-only":
        ranked = rank_team_candidates(aliases, candidates, context, limit=config.top_candidates)
        exact = [score for score in ranked if score.method == "normalized_exact"]
        if len(exact) == 1:
            return _suggested(exact[0], ranked, context, margin=exact[0].score)
        return _unsuggested(ranked, context, "ambiguous" if exact else "no_candidate")

    ranked = rank_team_candidates(aliases, candidates, context, limit=config.top_candidates)
    if not ranked:
        return _unsuggested((), context, "no_candidate")

    top = ranked[0]
    second_score = ranked[1].score if len(ranked) > 1 else 0.0
    margin = round(top.score - second_score, 4)
    min_score = 0.86 if config.mode == "conservative" else config.min_score
    min_margin = 0.08 if config.mode == "conservative" else config.min_margin
    if top.score >= min_score and margin >= min_margin:
        return _suggested(top, ranked, context, margin=margin)
    return _unsuggested(
        ranked,
        context,
        "ambiguous" if top.score > 0 else "no_candidate",
        score=top.score,
        margin=margin,
    )


def _suggested(
    top: CandidateScore,
    ranked: Sequence[CandidateScore],
    context: MatchContext | None,
    *,
    margin: float,
) -> TeamSuggestion:
    return TeamSuggestion(
        candidate=top.candidate,
        method=top.method,
        status="suggested",
        score=top.score,
        margin=margin,
        ranked_candidates=tuple(ranked),
        match_context=context,
    )


def _unsuggested(
    ranked: Sequence[CandidateScore],
    context: MatchContext | None,
    status: str,
    *,
    score: float = 0.0,
    margin: float = 0.0,
) -> TeamSuggestion:
    return TeamSuggestion(
        candidate=None,
        method=status,
        status=status,
        score=score,
        margin=margin,
        ranked_candidates=tuple(ranked),
        match_context=context,
    )


def rank_team_candidates(
    aliases: Sequence[str],
    candidates: Sequence[TeamCandidate],
    context: MatchContext | None,
    *,
    limit: int,
) -> tuple[CandidateScore, ...]:
    scores: list[CandidateScore] = []
    for candidate in candidates:
        best = CandidateScore(candidate, 0.0, "team_alias", {})
        for alias in aliases:
            score = score_team_candidate(alias, candidate)
            if score.score > best.score:
                best = score
        if context is not None:
            best = apply_match_context(best, context)
        if best.score > 0:
            scores.append(best)
    scores.sort(
        key=lambda item: (
            -item.score,
            _method_rank(item.method),
            item.candidate.team_name.lower(),
            item.candidate.hltv_team_id,
        )
    )
    return tuple(scores[:limit])


def score_team_candidate(raw_alias: str, candidate: TeamCandidate) -> CandidateScore:
    raw_norm = normalize_team_alias(raw_alias)
    candidate_norm = candidate.team_name_norm
    details: dict[str, Any] = {
        "raw_normalized": raw_norm,
        "candidate_normalized": candidate_norm,
    }

    if raw_norm and raw_norm == candidate_norm:
        return CandidateScore(candidate, 0.99, "normalized_exact", details)

    if candidate_norm in NOISE_TOKENS:
        ratio = SequenceMatcher(None, raw_norm, candidate_norm).ratio() if raw_norm else 0.0
        return CandidateScore(candidate, round(ratio * 0.55, 4), "team_alias", details)

    raw_variants = alias_variants(raw_alias)
    candidate_variants = team_name_variants(candidate.team_name)
    details["raw_variants"] = sorted(raw_variants)[:12]
    details["candidate_variants"] = sorted(candidate_variants)[:12]
    if candidate_norm in raw_variants or raw_norm in candidate_variants:
        return CandidateScore(candidate, 0.94, "safe_affix_or_sponsor", details)
    shared_variants = raw_variants.intersection(candidate_variants)
    if shared_variants:
        return CandidateScore(
            candidate,
            0.92,
            "safe_affix_or_sponsor",
            {**details, "shared_variants": sorted(shared_variants)},
        )
    if candidate_norm and raw_norm and (
        raw_norm.startswith(candidate_norm)
        or raw_norm.endswith(candidate_norm)
        or candidate_norm.startswith(raw_norm)
    ):
        shorter = min(len(raw_norm), len(candidate_norm))
        longer = max(len(raw_norm), len(candidate_norm))
        return CandidateScore(
            candidate,
            round(0.80 + (0.10 * (shorter / longer)), 4),
            "prefix_suffix",
            details,
        )

    ratio = SequenceMatcher(None, raw_norm, candidate_norm).ratio() if raw_norm else 0.0
    return CandidateScore(candidate, round(ratio * 0.80, 4), "team_alias", details)


def apply_match_context(
    score: CandidateScore,
    context: MatchContext,
) -> CandidateScore:
    expected_ids = {
        value
        for value in (context.team1_hltv_id, context.team2_hltv_id)
        if value is not None
    }
    if not expected_ids:
        return score
    details = dict(score.details)
    details["match_id"] = context.match_id
    details["match_url"] = context.hltv_match_url
    details["expected_team_ids"] = sorted(expected_ids)
    if score.candidate.hltv_team_id in expected_ids:
        details["match_context"] = "matched"
        method = (
            "match_context_verified"
            if score.score >= 0.40
            else "match_context_low_score"
        )
        return CandidateScore(
            score.candidate,
            round(min(score.score + 0.08, 0.99), 4),
            method,
            details,
        )
    details["match_context"] = "mismatched"
    return CandidateScore(
        score.candidate,
        round(max(score.score - 0.08, 0.0), 4),
        score.method,
        details,
    )


def alias_variants(value: str) -> set[str]:
    words = token_words(value)
    normalized = normalize_team_alias(value)
    variants = {normalized} if normalized else set()
    variants.update(_variants_from_words(words))
    return {variant for variant in variants if variant}


def team_name_variants(value: str) -> set[str]:
    words = token_words(value)
    normalized = normalize_team_alias(value)
    variants = {normalized} if normalized else set()
    variants.update(_variants_from_words(words))
    if len(words) > 1:
        variants.add("".join(word[0] for word in words if word))
        variants.add(words[0] + "".join(word[0] for word in words[1:] if word))
    return {variant for variant in variants if variant}


def token_words(value: str) -> tuple[str, ...]:
    return tuple(
        part
        for part in re.split(r"[^a-z0-9]+", str(value).strip().lower())
        if part
    )


def _variants_from_words(words: Sequence[str]) -> set[str]:
    variants: set[str] = set()
    if not words:
        return variants
    variants.add("".join(words))
    trimmed = [word for word in words if word not in GENERIC_TEAM_TOKENS]
    if trimmed:
        variants.add("".join(trimmed))
    sponsor_trimmed = [word for word in words if word not in NOISE_TOKENS]
    if sponsor_trimmed:
        variants.add("".join(sponsor_trimmed))
    for trim_count in range(1, min(3, len(words)) + 1):
        variants.add("".join(words[:-trim_count]))
        variants.add("".join(words[trim_count:]))
    return variants


def enrich_rows(
    rows: Sequence[Mapping[str, str]],
    suggestions: Mapping[int, TeamSuggestion],
    *,
    config: SuggestionConfig,
) -> list[dict[str, str]]:
    enriched: list[dict[str, str]] = []
    for index, row in enumerate(rows):
        output = dict(row)
        suggestion = suggestions.get(index)
        if suggestion is None:
            enriched.append(output)
            continue
        output["suggestion_method"] = suggestion.method
        output["suggestion_score"] = _format_score(suggestion.score)
        output["suggestion_margin"] = _format_score(suggestion.margin)
        output["suggestion_status"] = suggestion.status
        output["top_candidates_json"] = candidate_scores_json(suggestion.ranked_candidates)
        output["match_context_json"] = match_context_json(suggestion.match_context)
        if suggestion.candidate is not None:
            maybe_fill(
                output,
                "found_target_hltv_team_id",
                str(suggestion.candidate.hltv_team_id),
                config,
            )
            maybe_fill(
                output,
                "found_canonical_team_name",
                suggestion.candidate.team_name,
                config,
            )
            maybe_fill(output, "hltv_team_url", suggestion.candidate.hltv_team_url or "", config)
            maybe_fill(output, "match_confidence", suggestion.method, config)
            maybe_fill(
                output,
                "note",
                f"suggested_by_global_dim_teams_{suggestion.method}",
                config,
            )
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


def raw_aliases(row: Mapping[str, str]) -> tuple[str, ...]:
    values: list[str] = []
    for part in str(row.get("raw_names") or "").split("|"):
        text = part.strip()
        if text:
            values.append(text)
    normalized = row.get("raw_name_normalized", "").strip()
    if normalized:
        values.append(normalized)
    return tuple(dict.fromkeys(values))


def candidate_scores_json(scores: Sequence[CandidateScore]) -> str:
    if not scores:
        return ""
    return json.dumps(
        [
            {
                "hltv_team_id": score.candidate.hltv_team_id,
                "team_name": score.candidate.team_name,
                "hltv_team_url": score.candidate.hltv_team_url,
                "score": score.score,
                "method": score.method,
                "details": score.details,
            }
            for score in scores
        ],
        ensure_ascii=False,
        default=str,
    )


def match_context_json(context: MatchContext | None) -> str:
    if context is None:
        return ""
    return json.dumps(
        {
            "match_id": context.match_id,
            "team1_hltv_id": context.team1_hltv_id,
            "team1_name": context.team1_name,
            "team2_hltv_id": context.team2_hltv_id,
            "team2_name": context.team2_name,
            "hltv_match_url": context.hltv_match_url,
        },
        ensure_ascii=False,
    )


def summarize(rows: Sequence[Mapping[str, str]]) -> dict[str, int]:
    counts = defaultdict(int)
    for row in rows:
        counts[row.get("suggestion_status") or "unknown"] += 1
    return {
        "rows": len(rows),
        "suggested": counts["suggested"],
        "existing": counts["existing_value_preserved"],
        "ambiguous": counts["ambiguous"],
        "no_candidate": counts["no_candidate"],
    }


def _example_match_ids(rows: Sequence[Mapping[str, str]]) -> list[int]:
    return sorted(
        {
            match_id
            for row in rows
            for match_id in (_optional_int(row.get("example_match_id")),)
            if match_id is not None
        }
    )


def _candidate_by_id(
    candidates: Sequence[TeamCandidate],
    team_id: int | None,
) -> TeamCandidate | None:
    if team_id is None:
        return None
    for candidate in candidates:
        if candidate.hltv_team_id == team_id:
            return candidate
    return None


def _method_rank(method: str) -> int:
    ranks = {
        "existing_value": 0,
        "normalized_exact": 1,
        "match_context_verified": 2,
        "safe_affix_or_sponsor": 3,
        "prefix_suffix": 4,
        "team_alias": 5,
    }
    return ranks.get(method, 99)


def _optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _format_score(value: float) -> str:
    return f"{value:.4f}"


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
