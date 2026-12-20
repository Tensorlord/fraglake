"""Negative controls — every new identity DQ test must provably fire.

Task acceptance criterion 2: each of the 41 new dbt tests — 9 raw-leak singular
tests (tests/gold/dq_*_no_raw_identity_leak.sql) and 32 identity_canonical_coverage
generic instantiations (schema_round_grain.yml / schema_match_summary.yml /
schema_event_objective.yml / schema_combat_utility.yml) — needs a negative control
proving the test is not vacuously green. The dbt runs prove each test PASSES on
clean data; this module proves each one FAILS (returns offending rows) when the
exact defect it guards against is injected into an isolated fixture:

  * raw-leak gates — a poisoned canonical-name row (a raw clan/nickname tag that
    differs from the dim canonical for the same id, or a (team id, name) pair
    absent from dim_team) must produce >= 1 offending row; the clean twin must
    produce 0.
  * coverage tests — all-NULL and all-dangling populations must produce >= 1
    offending row; the clean population 0. Instantiations carrying row_scope
    (the objective-event actor ids) additionally get out-of-scope rows holding
    NULL ids in the CLEAN fixture: if row_scope were dropped, the unscoped null
    rate would exceed the bound and the clean run would fail — proving the
    scope predicate is load-bearing.

Implementation notes
--------------------
  * The singular tests are executed nearly verbatim: only the {{ config }} and
    {# ... #} jinja blocks are stripped and {{ ref('...') }} resolved to probe
    TEMP tables — dbt's own compilation resolves refs to exactly such relations.
  * The generic macro is rendered by substituting its parameters (including
    row_scope) from the schema_*.yml instantiations parsed with PyYAML, then
    executed against probe tables; thresholds are injected as literals exactly
    as dbt compiles them.
  * duckdb runs in-memory (":memory:"), isolated per subTest — no network, no
    Delta, no dbt invocation. duckdb + pyyaml are already hard requirements of
    this suite (test_density_total_window_safety.py / test_agent_team_rank_asof_bridge.py).
  * Fixture values are inserted with executemany parameter binding; the only
    string-assembled SQL is the shipped test SQL itself plus fixed probe table
    names (the same two dim probes are shared by every assertion).
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

import duckdb
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_LEAK_TESTS_DIR = REPO_ROOT / "tests" / "gold"
MACRO_PATH = REPO_ROOT / "macros" / "test_identity_canonical_coverage.sql"
YML_FILES = (
    "models/marts/gold/schema_round_grain.yml",
    "models/marts/gold/schema_match_summary.yml",
    "models/marts/gold/schema_event_objective.yml",
    "models/marts/gold/schema_combat_utility.yml",
)
MART_PROBE = "mart_probe"
DIM_PROBES = {"dim_players": "dim_players_probe", "dim_team": "dim_team_probe"}
PLAYER_IDS = (101, 102, 103)
PLAYER_NAMES = ("Alice", "Bob", "Carol")
TEAM_IDS = (201, 202, 203)
TEAM_NAMES = ("TeamA", "TeamB", "TeamC")
ATTEMPT_COLUMNS = ("plant_attempts", "successful_plants", "defuse_attempts", "successful_defuses")

_MART_REF_RE = re.compile(r"\{\{\s*ref\('(gold_[a-z0-9_]+)'\)\s*\}\}")


def _strip_jinja(sql: str) -> str:
    """Remove the {{ config(...) }} and {# ... #} blocks dbt compiles away."""
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.DOTALL)
    sql = re.sub(r"\{#.*?#\}", "", sql, flags=re.DOTALL)
    return sql.strip()


def _render_raw_leak_sql(test_path: Path) -> str:
    """Resolve a raw-leak test's refs to probe table names (dbt-style resolution)."""
    sql = test_path.read_text(encoding="utf-8")
    mart_ref = _MART_REF_RE.search(sql).group(1)
    sql = _strip_jinja(sql)
    sql = sql.replace("{{ ref('" + mart_ref + "') }}", MART_PROBE)
    for dim_ref, probe in DIM_PROBES.items():
        sql = sql.replace("{{ ref('" + dim_ref + "') }}", probe)
    return sql


def _identity_pairs(sql: str) -> list[tuple[str, str, bool]]:
    """Extract (id_col, name_col, is_team) triples from a raw-leak test's SQL.

    Each SELECT DISTINCT block aliases the mart's id column AS hltv_id directly
    below the identity literal ('X_canonical_name' AS identity_column), and the
    player_pairs/team_pairs CTEs preserve that order, so zipping the two ordered
    scans is order-stable (the length check makes a mismatch fail loudly).
    """
    id_cols = [
        m.group(1)
        for m in re.finditer(r"(?m)^\s*([A-Za-z0-9_]+)\s+AS\s+hltv_id,$", sql)
    ]
    identities = [
        m.group(1)
        for m in re.finditer(r"'([A-Za-z0-9_]+_canonical_name)' AS identity_column", sql)
    ]
    if len(id_cols) != len(identities):
        raise AssertionError(f"pair scan out of sync: ids={id_cols} identities={identities}")
    pairs = []
    for id_col, identity_col in zip(id_cols, identities):
        is_team = id_col == "team_hltv_id" or id_col.endswith("_team_hltv_id")
        pairs.append((id_col, identity_col, is_team))
    return pairs


def _mart_row(
    pairs: list[tuple[str, str, bool]], poison_player: bool, poison_team: bool
) -> dict:
    """One clean or poisoned mart row covering every identity pair of a test.

    poison_player/poison_team replace the FIRST player/team pair's canonical name
    with a raw tag: 'Al!ce' where dim_players canonical is 'Alice' (player gate),
    'TeamZ' where dim_team holds id 201 -> 'TeamA' (team gate).
    """
    row = {"match_id": "M1", "map_partition": "de_mirage"}
    player_idx = 0
    team_idx = 0
    for id_col, name_col, is_team in pairs:
        if is_team:
            team_idx += 1
            team_id = TEAM_IDS[(team_idx - 1) % len(TEAM_IDS)]
            team_name = TEAM_NAMES[(team_idx - 1) % len(TEAM_NAMES)]
            if poison_team and team_idx == 1:
                team_name = "TeamZ"
            row[id_col] = team_id
            row[name_col] = team_name
        else:
            player_idx += 1
            pid = PLAYER_IDS[(player_idx - 1) % len(PLAYER_IDS)]
            pname = PLAYER_NAMES[(player_idx - 1) % len(PLAYER_NAMES)]
            if poison_player and player_idx == 1:
                pname = "Al!ce"
            row[id_col] = pid
            row[name_col] = pname
    return row


def _create_table(
    conn: duckdb.DuckDBPyConnection, table: str, columns: list[str], rows: list[tuple]
) -> None:
    conn.execute(f"CREATE OR REPLACE TEMP TABLE {table} ({', '.join(columns)})")
    if rows:
        placeholders = ", ".join("?" for _ in columns)
        conn.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)


def _seed_dims(conn: duckdb.DuckDBPyConnection) -> None:
    """Both dim probes, shared by every assertion (fixed ids 101..103 / 201..203)."""
    _create_table(
        conn,
        DIM_PROBES["dim_players"],
        ["hltv_player_id INTEGER", "canonical_nickname VARCHAR"],
        list(zip(PLAYER_IDS, PLAYER_NAMES)),
    )
    _create_table(
        conn,
        DIM_PROBES["dim_team"],
        ["hltv_team_id INTEGER", "canonical_team_name VARCHAR"],
        list(zip(TEAM_IDS, TEAM_NAMES)),
    )


def _register_mart(
    conn: duckdb.DuckDBPyConnection, pairs: list[tuple[str, str, bool]], row: dict
) -> None:
    columns = ["match_id VARCHAR", "map_partition VARCHAR"]
    values = [row["match_id"], row["map_partition"]]
    for id_col, name_col, _is_team in pairs:
        columns.extend([f"{id_col} INTEGER", f"{name_col} VARCHAR"])
        values.extend([row[id_col], row[name_col]])
    _create_table(conn, MART_PROBE, columns, [tuple(values)])


class RawLeakNegativeControlTests(unittest.TestCase):
    """Each of the 9 raw-leak singular tests must fire on a poisoned fixture."""

    @staticmethod
    def _each_test() -> list[Path]:
        return sorted(RAW_LEAK_TESTS_DIR.glob("dq_*_no_raw_identity_leak.sql"))

    def test_clean_fixture_returns_zero_offending_rows(self) -> None:
        for test_path in self._each_test():
            with self.subTest(test=test_path.name):
                sql = _render_raw_leak_sql(test_path)
                pairs = _identity_pairs(sql)
                self.assertGreater(
                    len(pairs), 0, msg=f"{test_path.name}: no identity pairs parsed"
                )
                conn = duckdb.connect(":memory:")
                try:
                    _seed_dims(conn)
                    _register_mart(conn, pairs, _mart_row(pairs, False, False))
                    rows = conn.execute(sql).fetchall()
                    self.assertEqual(
                        [], rows, msg=f"{test_path.name}: clean fixture produced offenders"
                    )
                finally:
                    conn.close()

    def test_player_poisoned_fixture_trips_the_gate(self) -> None:
        for test_path in self._each_test():
            with self.subTest(test=test_path.name):
                sql = _render_raw_leak_sql(test_path)
                pairs = _identity_pairs(sql)
                if not any(not is_team for _id, _name, is_team in pairs):
                    continue  # gold_economy_round is team-only
                conn = duckdb.connect(":memory:")
                try:
                    _seed_dims(conn)
                    _register_mart(conn, pairs, _mart_row(pairs, True, False))
                    rows = conn.execute(sql).fetchall()
                    self.assertGreater(
                        len(rows),
                        0,
                        msg=f"{test_path.name}: player-poisoned fixture did not trip the gate",
                    )
                finally:
                    conn.close()

    def test_team_poisoned_fixture_trips_the_gate(self) -> None:
        for test_path in self._each_test():
            with self.subTest(test=test_path.name):
                sql = _render_raw_leak_sql(test_path)
                pairs = _identity_pairs(sql)
                conn = duckdb.connect(":memory:")
                try:
                    _seed_dims(conn)
                    _register_mart(conn, pairs, _mart_row(pairs, False, True))
                    rows = conn.execute(sql).fetchall()
                    self.assertGreater(
                        len(rows),
                        0,
                        msg=f"{test_path.name}: team-poisoned fixture did not trip the gate",
                    )
                finally:
                    conn.close()


def _coverage_invocations() -> list[dict]:
    """Parse the 32 identity_canonical_coverage instantiations from the 4 yml files."""
    invocations = []
    for rel in YML_FILES:
        doc = yaml.safe_load((REPO_ROOT / rel).read_text(encoding="utf-8"))
        for model in doc["models"]:
            for col in model.get("columns", []):
                for entry in col.get("tests", []):
                    if isinstance(entry, dict) and "identity_canonical_coverage" in entry:
                        args = entry["identity_canonical_coverage"]["arguments"]
                        invocations.append(
                            {
                                "yml": rel,
                                "model": model["name"],
                                "column": col["name"],
                                "nonnull_floor": args["nonnull_floor"],
                                "dangling_ceiling": args["dangling_ceiling"],
                                "dim_ref": args["dim_ref"],
                                "dim_key": args["dim_key"],
                                "row_scope": args.get("row_scope"),
                            }
                        )
    return invocations


def _render_coverage_sql(inv: dict, mart_probe: str, dim_probe: str) -> str:
    """Render the generic macro exactly as dbt compiles one yml instantiation."""
    macro = MACRO_PATH.read_text(encoding="utf-8")
    body = re.sub(
        r"\{\%\s*test\s+identity_canonical_coverage.*?\%\}", "", macro, count=1, flags=re.DOTALL
    )
    body = re.sub(r"\{\%\s*endtest\s*\%\}", "", body)
    body = re.sub(r"\{#.*?#\}", "", body, flags=re.DOTALL)
    scope_block = re.search(r"\{\%\s*if row_scope\s*\%\}.*?\{\%\s*endif\s*\%\}", body, flags=re.DOTALL)
    if scope_block:
        # row_scope comes from the shipped schema_*.yml — controlled config, not user input
        body = body.replace(scope_block.group(0), f" WHERE {inv['row_scope']}" if inv["row_scope"] else "")
    body = body.replace("{{ ref(dim_ref) }}", dim_probe)  # before any bare dim_ref token
    body = body.replace("{{ dim_ref }}", inv["dim_ref"])  # final SELECT's bare token
    body = body.replace("{{ model }}", mart_probe)
    body = body.replace("{{ column_name }}", inv["column"])
    body = body.replace("{{ dim_key }}", inv["dim_key"])
    body = body.replace("{{ nonnull_floor }}", str(inv["nonnull_floor"]))
    body = body.replace("{{ dangling_ceiling }}", str(inv["dangling_ceiling"]))
    return body


def _coverage_rows(inv: dict, poison: str) -> list[dict]:
    """Probe population for one coverage instantiation.

    poison='clean': 100 scoped rows with valid ids; when row_scope is set, also
      50 out-of-scope rows with NULL ids — only the scope predicate keeps the
      null rate clean, so a dropped row_scope fails this run (load-bearing proof).
    poison='null': 100 in-scope rows with NULL ids (null rate 100% > any bound).
    poison='dangling': 100 in-scope rows with ids absent from the dim probe
      (dangling rate 100% > any ceiling).
    """
    rows: list[dict] = []

    def scoped_row(i: int, identity_value: int | None) -> dict:
        row = {"match_id": f"M{i}", "map_partition": "de_mirage", inv["column"]: identity_value}
        if inv["row_scope"]:
            for c in ATTEMPT_COLUMNS:
                row[c] = 1  # in-scope under both objective-event scope predicates
        return row

    if poison == "clean":
        # The clean id must exist in the referenced dim probe: 101 (players) /
        # 201 (teams) — 101 alone would be a dangling id for the dim_team tests.
        valid_id = 101 if inv["dim_ref"] == "dim_players" else 201
        for i in range(100):
            rows.append(scoped_row(i, valid_id))
        if inv["row_scope"]:
            for i in range(50):
                row = {"match_id": f"OS{i}", "map_partition": "de_mirage", inv["column"]: None}
                for c in ATTEMPT_COLUMNS:
                    row[c] = 0  # excluded by both scope predicates
                rows.append(row)
    elif poison == "null":
        for i in range(100):
            rows.append(scoped_row(i, None))
    else:
        for i in range(100):
            rows.append(scoped_row(i, 999999))
    return rows


def _register_coverage(conn: duckdb.DuckDBPyConnection, inv: dict, rows: list[dict]) -> None:
    col_names = ["match_id", "map_partition", inv["column"]]
    if inv["row_scope"]:
        col_names.extend(ATTEMPT_COLUMNS)
    columns = ["match_id VARCHAR", "map_partition VARCHAR", f"{inv['column']} INTEGER"]
    if inv["row_scope"]:
        columns.extend(f"{c} INTEGER" for c in ATTEMPT_COLUMNS)
    _create_table(conn, MART_PROBE, columns, [tuple(r[c] for c in col_names) for r in rows])


class CoverageNegativeControlTests(unittest.TestCase):
    """Each identity_canonical_coverage instantiation must fire when the defect occurs."""

    @staticmethod
    def _each_invocation() -> list[dict]:
        invocations = _coverage_invocations()
        if not invocations:
            raise AssertionError("no identity_canonical_coverage instantiations parsed from yml")
        return invocations

    def test_clean_fixture_returns_zero_offending_rows(self) -> None:
        for inv in self._each_invocation():
            with self.subTest(model=inv["model"], column=inv["column"], yml=inv["yml"]):
                sql = _render_coverage_sql(inv, MART_PROBE, DIM_PROBES[inv["dim_ref"]])
                conn = duckdb.connect(":memory:")
                try:
                    _seed_dims(conn)
                    _register_coverage(conn, inv, _coverage_rows(inv, "clean"))
                    rows = conn.execute(sql).fetchall()
                    self.assertEqual(
                        [],
                        rows,
                        msg=(
                            f"{inv['model']}.{inv['column']}: clean fixture produced offenders — "
                            "check the row_scope predicate / threshold instantiation"
                        ),
                    )
                finally:
                    conn.close()

    def test_all_null_population_trips_the_gate(self) -> None:
        for inv in self._each_invocation():
            with self.subTest(model=inv["model"], column=inv["column"], yml=inv["yml"]):
                sql = _render_coverage_sql(inv, MART_PROBE, DIM_PROBES[inv["dim_ref"]])
                conn = duckdb.connect(":memory:")
                try:
                    _seed_dims(conn)
                    _register_coverage(conn, inv, _coverage_rows(inv, "null"))
                    rows = conn.execute(sql).fetchall()
                    self.assertGreater(
                        len(rows),
                        0,
                        msg=f"{inv['model']}.{inv['column']}: all-NULL population did not trip the gate",
                    )
                finally:
                    conn.close()

    def test_all_dangling_population_trips_the_gate(self) -> None:
        for inv in self._each_invocation():
            with self.subTest(model=inv["model"], column=inv["column"], yml=inv["yml"]):
                sql = _render_coverage_sql(inv, MART_PROBE, DIM_PROBES[inv["dim_ref"]])
                conn = duckdb.connect(":memory:")
                try:
                    _seed_dims(conn)
                    _register_coverage(conn, inv, _coverage_rows(inv, "dangling"))
                    rows = conn.execute(sql).fetchall()
                    self.assertGreater(
                        len(rows),
                        0,
                        msg=f"{inv['model']}.{inv['column']}: all-dangling population did not trip the gate",
                    )
                finally:
                    conn.close()


if __name__ == "__main__":
    unittest.main()
