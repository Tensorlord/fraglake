"""Evidence-view team identity must be canonical-first.

Pinned manifest of (view file, identity column) pairs whose SQL MUST resolve the
team display name as COALESCE(<mart team_canonical_name>, <raw tag>, concat('team_', <hltv id>))
-- canonical FIRST, raw fallback SECOND (unresolved rows keep the exact raw tag
they displayed before this check), synthetic concat guard LAST (never blank).

Why per-view files and not the compiled snapshot:
  agent/runtime/duckdb/bootstrap.sql is NOT tracked in git (manifest-based
  replay). dashboards/sql/evidence_views_duckdb/*.sql are the committed source of
  truth the DuckDB replay consumes, so the manifest parses those files.

KNOWN ISSUE (open in cs_platform identity data): Example Club fe (HLTV id 9000976) maps
to the wrong dim_team row ("Example Club" instead of "Example Club fe") in the cs_platform identity
canonicalization service. Canonical-first views therefore display the known-wrong
"Example Club" label for Example Club fe matches until that mapping is fixed upstream.

Deliberately NOT in the manifest:
  - v_opening_duels.sql team1_name / team2_name: gold_opening_duels has NO
    team1/team2 canonical columns (verified in gold/models/marts/gold/
    schema_event_objective.yml -- only per-actor opening_killer_team_canonical_name /
    opening_victim_team_canonical_name, which cannot map to match-level team1/team2).
    Kept as passthrough: there is no canonical column to resolve against.
  - v_player_match_summary.sql opponent_name: gold_match_player_summary has NO
    opponent / team1 / team2 canonical column (only own-team team_canonical_name
    keyed on player_team_hltv_id). Left raw for the same reason.
  - v_player_round_economy.sql team_name: already canonical-first
    (COALESCE(own.team_canonical_name, own.team_clan_name)); not an edit
    target, left untouched to keep the diff minimal.

This is a text-level contract test (no row counts, no DB access): it parses the
checked-in view SQL and asserts the COALESCE argument order of each identity
column expression.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

# (view file, identity column alias, canonical substr, raw substrs allowed in arg 2)
IDENTITY_MANIFEST: list[tuple[str, str, str, tuple[str, ...]]] = [
    (
        "v_clutch_events.sql",
        "team_name",
        "ce.team_canonical_name",
        ("ce.clan_name", "ce.player_clan_name"),
    ),
    (
        "v_player_match_summary.sql",
        "team_name",
        "s.team_canonical_name",
        ("s.player_clan_name", "s.clan_name"),
    ),
    (
        "v_player_clutching_metrics.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_entrying_metrics.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_opening_metrics.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_opening_weapon_mix.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_sniping_metrics.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_trading_metrics.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_utility_metrics.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name"),
    ),
    (
        "v_player_round_combat.sql",
        "team_name",
        "prs.team_canonical_name",
        ("prs.player_clan_name", "prs.clan_name", "tr.team_name"),
    ),
    ("v_pistol_followup.sql", "team_name", "team_canonical_name", ("team_name",)),
    ("v_player_pistol_followup.sql", "team_name", "team_canonical_name", ("team_name",)),
    ("v_role_player_filter_contract.sql", "team_name", "team_canonical_name", ("team_name",)),
    ("v_player_role_fingerprint.sql", "team_name", "c.team_canonical_name", ("c.team_name",)),
    (
        "v_player_round_economy.sql",
        "opponent_name",
        "opp.team_canonical_name",
        ("team2_name", "team1_name"),
    ),
]

VIEWS_DIR = Path(__file__).resolve().parents[2] / "dashboards" / "sql" / "evidence_views_duckdb"

_KEYWORDS = frozenset(
    {"select", "from", "where", "group", "order", "union", "with", "on", "join", "having", "limit"}
)


def _strip_comments(txt: str) -> str:
    return re.sub(r"--[^\n]*", "", txt)


def _expr_start(sql: str, pos: int) -> int:
    """Start index of the expression that ends at alias occurrence `pos`."""
    i = pos - 1
    while i >= 0 and sql[i].isspace():
        i -= 1
    m = re.search(r"\bas$", sql[: i + 1])
    if m:
        i = m.start() - 1
    depth = 0
    while i >= 0:
        ch = sql[i]
        if ch == ")":
            depth += 1
        elif ch == "(":
            if depth == 0:
                return i + 1
            depth -= 1
        elif ch in (",", ";") and depth == 0:
            return i + 1
        mm = re.match(r"([A-Za-z_][A-Za-z0-9_]*)$", sql[: i + 1])
        if mm and mm.group(1).lower() in _KEYWORDS:
            return i - len(mm.group(1)) + 1
        i -= 1
    return 0


def _identity_expressions(sql: str, alias: str) -> list[str]:
    """All balanced COALESCE/CASE expressions that define `alias` in the SQL."""
    out: list[str] = []
    for m in re.finditer(rf"\b{re.escape(alias)}\b", sql):
        expr = sql[_expr_start(sql, m.start()) : m.start()].strip()
        if expr.count("(") == expr.count(")") and (
            "COALESCE" in expr.upper() or "CASE" in expr.upper()
        ):
            out.append(expr)
    return out


def _outermost_coalesce_args(expr: str) -> list[list[str]]:
    """Top-level comma-split args of every outermost COALESCE(...) in expr."""
    spans: list[tuple[int, int]] = []
    prev_end = 0
    for m in re.finditer(r"COALESCE\s*\(", expr, flags=re.I):
        if m.start() < prev_end:
            continue  # nested inside an earlier coalesce
        i = m.end()
        depth = 1
        while i < len(expr) and depth > 0:
            if expr[i] == "(":
                depth += 1
            elif expr[i] == ")":
                depth -= 1
            i += 1
        spans.append((m.start(), i))
        prev_end = i
    args_list: list[list[str]] = []
    for start, end in spans:
        inner = expr[start + len("COALESCE(") : end - 1]
        args: list[str] = []
        depth = 0
        cur: list[str] = []
        for ch in inner:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            if ch == "," and depth == 0:
                args.append("".join(cur))
                cur = []
            else:
                cur.append(ch)
        args.append("".join(cur))
        args_list.append([a.strip() for a in args])
    return args_list


@pytest.mark.parametrize("view_file,alias,canon,raws", IDENTITY_MANIFEST)
def test_identity_column_is_canonical_first(
    view_file: str, alias: str, canon: str, raws: tuple[str, ...]
) -> None:
    sql = _strip_comments((VIEWS_DIR / view_file).read_text(encoding="utf-8"))
    exprs = _identity_expressions(sql, alias)
    assert exprs, f"{view_file}: no COALESCE/CASE expression found defining {alias!r}"

    for expr in exprs:
        args_list = _outermost_coalesce_args(expr)
        assert args_list, f"{view_file}: {alias} expression has no COALESCE: {expr!r}"
        for args in args_list:
            assert len(args) >= 2, f"{view_file}: {alias} COALESCE too short: {args!r}"
            assert canon in args[0], (
                f"{view_file}: {alias} is NOT canonical-first -- first COALESCE arg is {args[0]!r}"
            )
            assert any(r in args[1] for r in raws), (
                f"{view_file}: {alias} second COALESCE arg {args[1]!r} is not a raw "
                f"fallback ({raws})"
            )
        assert "concat('team_'" in expr, (
            f"{view_file}: {alias} expression lacks the concat('team_', ...) "
            f"null-raw guard: {expr!r}"
        )


def test_identity_manifest_has_expected_membership() -> None:
    view_files = sorted({e[0] for e in IDENTITY_MANIFEST})
    assert view_files == sorted(
        [
            "v_clutch_events.sql",
            "v_player_match_summary.sql",
            "v_player_clutching_metrics.sql",
            "v_player_entrying_metrics.sql",
            "v_player_opening_metrics.sql",
            "v_player_opening_weapon_mix.sql",
            "v_player_sniping_metrics.sql",
            "v_player_trading_metrics.sql",
            "v_player_utility_metrics.sql",
            "v_player_round_combat.sql",
            "v_pistol_followup.sql",
            "v_player_pistol_followup.sql",
            "v_role_player_filter_contract.sql",
            "v_player_role_fingerprint.sql",
            "v_player_round_economy.sql",
        ]
    ), "identity manifest coverage drifted -- see the header comments for deliberate exclusions"
    assert sum(1 for e in IDENTITY_MANIFEST if e[1] == "opponent_name") == 1
    assert sum(1 for e in IDENTITY_MANIFEST if e[1] == "team_name") == 14