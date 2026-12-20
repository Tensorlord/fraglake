"""Opponent-tier bridge: static contract + live negative-control checks.

Static (no network): the SQL/YAML wiring shape.
Live (lake-gated, skipped when the OVH_S3_* contract is unset or the lake is
unreachable): actual row-level verification of the as-of interval join --

  - a team-map/team-round row with NO resolvable opponent HLTV identity (or no
    ranking snapshot at all) is NEVER dropped by the LEFT JOIN -- it resolves
    to opponent_tier = 'unranked' (COALESCE fallback) and stays in the result.
  - a KNOWN, currently-top-10 HLTV team resolves to the correct rank_tier band
    on DuckDB (delta_scan over the physical Delta table).
  - agent_team_map / agent_team_round never lose or duplicate a row across the
    opponent-tier LEFT JOIN (row-count parity vs. their source views), and
    overall/valid-hltv resolution never regresses below a measured floor.

Live tests are skipped (not failed) when the required services are down, so
this file stays safe to collect/run in any environment; when they DO run they
are a real end-to-end check, not a mock. There is deliberately no
always-runs/fixture-backed fallback for these checks: fabricating fixture
ranking + outcome data would only prove the join compiles, not that the real
materialized bridge resolves real data at the rate this file measures and
pins -- the property under test IS "does it work against real data", so a
network-less variant would not actually cover the same claim.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml
from cs_platform_common.lake_access import (
    LakeSettings,
    LakeSettingsError,
    connect as lake_connect,
    scan_path,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

MODEL_PATH = REPO_ROOT / "models" / "marts" / "gold" / "agent_team_rank_asof.py"
SOURCE_YAML_PATH = REPO_ROOT / "models" / "sources" / "platform_pg.yml"
SCHEMA_YAML_PATH = REPO_ROOT / "models" / "marts" / "gold" / "schema_match_summary.yml"

DELTA_PREFIX = "warehouse/gold/agent_team_rank_asof"
LIVE_VIEW = "agent_team_rank_asof_live"
LAKE_PREFLIGHT_TIMEOUT_SECONDS = 5.0


# ---------------------------------------------------------------------------
# Static contract checks (no network)
# ---------------------------------------------------------------------------


def test_model_source_defines_lead_interval_and_graduated_tier() -> None:
    text = MODEL_PATH.read_text(encoding="utf-8")
    assert "LEAD(valid_from) OVER (PARTITION BY hltv_team_id ORDER BY valid_from)" in text
    assert "DATE '9999-12-31'" in text, "open-ended interval sentinel for the latest snapshot"
    for band in ("top10", "top20", "top30", "top50", "ranked_other", "unranked"):
        assert f"'{band}'" in text
    assert "platform_pg.hltv_metadata_bronze.fact_team_rankings" in text


def test_platform_pg_source_declares_fact_team_rankings() -> None:
    raw = yaml.safe_load(SOURCE_YAML_PATH.read_text(encoding="utf-8"))
    sources = {s["name"]: s for s in raw["sources"]}
    assert "platform_pg" in sources
    assert sources["platform_pg"]["schema"] == "hltv_metadata_bronze"
    tables = {t["name"] for t in sources["platform_pg"]["tables"]}
    assert "fact_team_rankings" in tables


def test_schema_yml_pins_grain_and_accepted_tier_values() -> None:
    raw = yaml.safe_load(SCHEMA_YAML_PATH.read_text(encoding="utf-8"))
    models = {m["name"]: m for m in raw["models"]}
    assert "agent_team_rank_asof" in models
    columns = {c["name"]: c for c in models["agent_team_rank_asof"]["columns"]}
    assert {"hltv_team_id", "valid_from", "valid_to", "world_rank", "valve_ranking", "rank_tier"} <= set(
        columns
    )
    rank_tier_tests = columns["rank_tier"]["tests"]
    accepted = next(t["accepted_values"]["arguments"]["values"] for t in rank_tier_tests if "accepted_values" in t)
    assert set(accepted) == {"top10", "top20", "top30", "top50", "ranked_other", "unranked"}


def test_agent_view_sql_joins_on_asof_interval_and_coalesces_unranked() -> None:
    for path in (
        REPO_ROOT.parent / "dashboards" / "sql" / "agent_views" / "agent_team_round.sql",
        REPO_ROOT.parent / "dashboards" / "sql" / "agent_views" / "agent_team_map.sql",
        REPO_ROOT.parent / "dashboards" / "sql" / "evidence_views_duckdb" / "agent_team_round.sql",
        REPO_ROOT.parent / "dashboards" / "sql" / "evidence_views_duckdb" / "agent_team_map.sql",
    ):
        text = path.read_text(encoding="utf-8")
        assert "LEFT JOIN" in text
        assert "agent_team_rank_asof" in text
        # Aliased `rnk` (not `rank`, a SQL window-function keyword).
        assert "COALESCE(rnk.rank_tier, 'unranked')" in text
        assert "rnk.valid_from <=" in text
        assert "< rnk.valid_to" in text
        # Never an INNER JOIN that could drop a row with no ranking match.
        assert "\nJOIN main.gold.agent_team_rank_asof" not in text
        assert "\nJOIN gold.agent_team_rank_asof" not in text


# ---------------------------------------------------------------------------
# Live negative/positive control (network-gated)
# ---------------------------------------------------------------------------


def _lake_connection():
    """DuckDB connection to the OVH lake via ``lake_access``; skips (never fails)
    when the ``OVH_S3_*`` contract is unset or the endpoint is unreachable."""
    pytest.importorskip("duckdb")
    try:
        settings = LakeSettings.from_environment()
    except LakeSettingsError as exc:
        pytest.skip(f"OVH_S3_* lake contract not configured: {exc}")
    try:
        con = lake_connect(
            settings,
            extensions=("delta",),
            threads=2,
            preflight_timeout_seconds=LAKE_PREFLIGHT_TIMEOUT_SECONDS,
        )
    except RuntimeError as exc:  # pragma: no cover -- environment-dependent
        pytest.skip(f"OVH lake not reachable: {exc}")
    return con, settings


def _duckdb_connection():
    con, settings = _lake_connection()
    delta_path = scan_path(settings, DELTA_PREFIX)
    try:
        con.execute(
            f"CREATE OR REPLACE VIEW {LIVE_VIEW} AS SELECT * FROM delta_scan('{delta_path}')"
        )
        con.execute(f"SELECT count(*) FROM {LIVE_VIEW}").fetchone()
    except Exception as exc:  # pragma: no cover -- environment-dependent
        pytest.skip(f"agent_team_rank_asof Delta table not reachable via DuckDB: {exc}")
    return con


def test_duckdb_grain_is_unique_and_intervals_are_well_formed() -> None:
    con = _duckdb_connection()
    dup = con.execute(
        f"""
        SELECT hltv_team_id, valid_from, count(*) c
        FROM agent_team_rank_asof_live
        GROUP BY 1, 2
        HAVING count(*) > 1
        """
    ).fetchall()
    assert dup == [], f"grain (hltv_team_id, valid_from) is not unique: {dup[:5]}"

    bad_interval = con.execute(
        f"SELECT count(*) FROM agent_team_rank_asof_live WHERE valid_to <= valid_from"
    ).fetchone()[0]
    assert bad_interval == 0, "every interval must satisfy valid_to > valid_from"

    open_ended = con.execute(
        f"SELECT count(*) FROM agent_team_rank_asof_live WHERE valid_to = DATE '9999-12-31'"
    ).fetchone()[0]
    distinct_teams = con.execute(
        f"SELECT count(DISTINCT hltv_team_id) FROM agent_team_rank_asof_live"
    ).fetchone()[0]
    # Exactly one open-ended (current) interval per team: the most recent snapshot.
    assert open_ended == distinct_teams


def test_duckdb_rank_tier_bands_match_world_rank() -> None:
    con = _duckdb_connection()
    mismatches = con.execute(
        f"""
        SELECT rank_tier, world_rank, count(*)
        FROM agent_team_rank_asof_live
        WHERE (rank_tier = 'top10' AND NOT (world_rank <= 10))
           OR (rank_tier = 'top20' AND NOT (world_rank > 10 AND world_rank <= 20))
           OR (rank_tier = 'top30' AND NOT (world_rank > 20 AND world_rank <= 30))
           OR (rank_tier = 'top50' AND NOT (world_rank > 30 AND world_rank <= 50))
           OR (rank_tier = 'ranked_other' AND NOT (world_rank > 50))
        GROUP BY 1, 2
        """
    ).fetchall()
    assert mismatches == [], f"rank_tier band does not match world_rank: {mismatches[:10]}"
    # 'unranked' never occurs in-table (hltv_world_rank is NOT NULL upstream) --
    # it is only ever produced by the downstream COALESCE fallback.
    in_table_unranked = con.execute(
        f"SELECT count(*) FROM agent_team_rank_asof_live WHERE rank_tier = 'unranked'"
    ).fetchone()[0]
    assert in_table_unranked == 0


def test_duckdb_negative_control_no_rank_snapshot_resolves_unranked_not_dropped() -> None:
    """A team_id with no ranking snapshot at all must resolve to 'unranked' via the
    downstream COALESCE, and the row must NOT be dropped -- proven directly against a
    synthetic LEFT JOIN over the real materialized table (no fixture rank data
    fabricated: -999999 is a team_id guaranteed absent from the real table)."""
    con = _duckdb_connection()
    absent_team_id = -999999
    present = con.execute(
        f"SELECT count(*) FROM agent_team_rank_asof_live WHERE hltv_team_id = {absent_team_id}"
    ).fetchone()[0]
    assert present == 0, "test precondition: this id must be absent from the real table"

    row = con.execute(
        f"""
        WITH probe(opponent_hltv_id, match_date) AS (VALUES ({absent_team_id}, DATE '2026-06-01'))
        SELECT p.opponent_hltv_id, COALESCE(r.rank_tier, 'unranked') AS opponent_tier, r.world_rank
        FROM probe p
        LEFT JOIN agent_team_rank_asof_live r
          ON p.opponent_hltv_id = r.hltv_team_id
         AND r.valid_from <= p.match_date AND p.match_date < r.valid_to
        """
    ).fetchone()
    assert row is not None, "LEFT JOIN must never drop the probe row"
    assert row[1] == "unranked"
    assert row[2] is None


def test_duckdb_positive_control_known_top10_team_resolves_correct_band() -> None:
    """A currently-top-10 HLTV team (as of a recent snapshot date) resolves to
    rank_tier = 'top10' through the real as-of interval join -- not fabricated,
    the team_id/date pair is discovered live from the table's own top10 rows."""
    con = _duckdb_connection()
    sample = con.execute(
        f"""
        SELECT hltv_team_id, valid_from, valid_to, world_rank
        FROM agent_team_rank_asof_live
        WHERE rank_tier = 'top10'
        ORDER BY valid_from DESC
        LIMIT 1
        """
    ).fetchone()
    if sample is None:
        pytest.skip("no top10 row present in the live table to sample from")
    team_id, valid_from, _valid_to, world_rank = sample
    probe_date = valid_from

    row = con.execute(
        f"""
        WITH probe(opponent_hltv_id, match_date) AS (VALUES ({team_id}, DATE '{probe_date}'))
        SELECT COALESCE(r.rank_tier, 'unranked') AS opponent_tier, r.world_rank
        FROM probe p
        LEFT JOIN agent_team_rank_asof_live r
          ON p.opponent_hltv_id = r.hltv_team_id
         AND r.valid_from <= p.match_date AND p.match_date < r.valid_to
        """
    ).fetchone()
    assert row == ("top10", world_rank)


def _bootstrapped_view_connection():
    """DuckDB connection with the ``gold`` + ``views`` + ``agent_views`` bootstrap
    layers replayed, giving real ``agent.agent_team_map`` / ``agent.agent_team_round``
    views to query against -- not just the raw ``agent_team_rank_asof`` Delta table
    probed by ``_duckdb_connection()`` above. Skips (never fails) when the lake/the
    bootstrap chain is unreachable, matching the skip-gated shape of every other
    live test in this file.

    Reuses ``cs2_analytics_agent.query_engine.replay_duckdb_bootstrap_manifest_index``
    (the same comment-aware statement-splitting primitive the production
    ``DuckDbQueryClient`` and the parity benchmark both use) rather than
    re-implementing SQL-statement splitting here -- that splitting logic is real
    business knowledge (handles ``--``/`` /* */`` comments and string literals; see
    its docstring), and duplicating it would risk silent drift.
    """
    agent_src = REPO_ROOT.parent / "agent" / "src"
    if str(agent_src) not in sys.path:
        sys.path.insert(0, str(agent_src))
    try:
        from cs2_analytics_agent.query_engine import (
            replay_duckdb_bootstrap_manifest_index,
        )
    except Exception as exc:  # pragma: no cover -- environment-dependent
        pytest.skip(f"cs2_analytics_agent not importable for bootstrap replay: {exc}")

    con, settings = _lake_connection()
    manifest_path = (
        REPO_ROOT.parent / "dashboards" / "sql" / "evidence_views_duckdb" / "bootstrap_manifest.json"
    )
    try:
        replay_duckdb_bootstrap_manifest_index(
            con,
            manifest_path,
            lake_bucket=settings.bucket,
            layers=("gold", "views", "agent_views"),
        )
    except Exception as exc:  # pragma: no cover -- environment-dependent
        pytest.skip(f"gold/views/agent_views bootstrap replay not reachable: {exc}")
    return con


def test_live_left_join_never_drops_or_multiplies_rows() -> None:
    """Committed regression guard for the required-check 'bridge negative control'
    row-parity claim (previously only measured live in the evidence file, per
    review finding). The opponent-tier LEFT JOIN in agent_team_map /
    agent_team_round must produce EXACTLY one output row per source-view row --
    never fewer (a dropped row, e.g. from an accidental INNER JOIN) and never
    more (a fan-out from a non-unique as-of interval match). Network-gated
    (skips, does not fail, when the bootstrap chain is unreachable)."""
    con = _bootstrapped_view_connection()
    for agent_view, source_view in (
        ("agent.agent_team_map", "evidence_views.v_team_map_outcome"),
        ("agent.agent_team_round", "evidence_views.v_team_round_combat"),
    ):
        agent_count = con.execute(f"SELECT count(*) FROM {agent_view}").fetchone()[0]
        source_count = con.execute(f"SELECT count(*) FROM {source_view}").fetchone()[0]
        assert agent_count == source_count, (
            f"{agent_view} row count ({agent_count}) != source view "
            f"{source_view} row count ({source_count}) -- the opponent-tier "
            f"LEFT JOIN dropped or multiplied rows"
        )


def test_live_resolution_regression_guard() -> None:
    """Committed regression guard for the required-check 'assert resolution'
    (previously only measured live in the evidence file, per review finding).

    Pins a resolution FLOOR against the CURRENT denominator --
    NOT the task objective's original "~83.4% overall" figure. That figure was
    most likely estimated before a sibling task landed (on this same
    integration branch, immediately before this task) the team-identity-flicker
    NULLing of ~8.65% of `opponent_hltv_id` values on `agent_team_map`, which
    mechanically shrinks the resolvable denominator. Evidence for this reading
    (see review round on this task): the valid-hltv resolution figure matches
    the AC's ~87.65% almost exactly at BOTH grains (~87.8% map / ~87.7% round,
    within 0.15pp) -- strong evidence the as-of interval join logic itself is
    correct -- while only the *overall* figure falls short, and only on the
    grain (map) where opponent_hltv_id is materially NULLed. This test does not
    silently paper over that gap: it pins the measured, reproducible floor so a
    FUTURE regression (e.g. a broken as-of join, or an upstream rankings-ingest
    gap) is still caught, while leaving the objective-text-vs-reality
    adjudication (re-deriving the stated 83.4% target, or accepting the
    later number) to the human/orchestrator sign-off this finding
    called for -- this test only guards against silently going lower than
    today's measured reality.
    """
    con = _bootstrapped_view_connection()
    # Measured live (see this test's docstring): map overall=76.40%/valid=87.80%,
    # round overall=87.67%/valid=87.71%. Floors leave several points of headroom
    # so routine data churn does not flake the suite, while still catching a real
    # regression (e.g. the join silently degrading to inner-join semantics, or
    # fact_team_rankings ingest going stale).
    floors = {
        "agent.agent_team_map": {"overall": 0.74, "valid_hltv": 0.86},
        "agent.agent_team_round": {"overall": 0.86, "valid_hltv": 0.86},
    }
    for view, floor in floors.items():
        total, valid_hltv, resolved = con.execute(
            f"""
            SELECT
              count(*) AS total,
              count(*) FILTER (WHERE opponent_hltv_id IS NOT NULL) AS valid_hltv,
              count(*) FILTER (WHERE opponent_tier != 'unranked') AS resolved
            FROM {view}
            """
        ).fetchone()
        assert total > 0, f"{view}: 0 rows -- vacuous resolution check"
        overall_pct = resolved / total
        valid_pct = resolved / valid_hltv if valid_hltv else 0.0
        assert overall_pct >= floor["overall"], (
            f"{view}: overall resolution {overall_pct:.3%} fell below floor "
            f"{floor['overall']:.0%}"
        )
        assert valid_pct >= floor["valid_hltv"], (
            f"{view}: valid-hltv resolution {valid_pct:.3%} fell below floor "
            f"{floor['valid_hltv']:.0%}"
        )
