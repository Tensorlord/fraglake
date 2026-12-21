"""Guard tests for the gold_v2 int_* intermediate set.

CI-safe static lints: no dbt, no DuckDB, no storage. They pin the structural
invariants of specs/int_intermediates.md + specs/_crosscutting.md so a later
edit cannot silently break them:

1. The 8 int models exist with their exact contract names.
2. AC1: ``gold_scope_predicate(`` appears in the FIRST CTE of
   every int (partition-pruning pushdown invariant). The check is parse-based:
   Jinja/SQL comments are stripped, the first ``WITH <name> AS (`` is located,
   and its body is extracted by paren-depth scanning (string-literal aware) —
   not a raw "is the macro present anywhere" pattern match.
3. Event-state routing is NEVER a date threshold (specs/_crosscutting.md
   "Event-state routing"): no ISO date literal may appear in any int file —
   routing flows exclusively through int_round_capture_status /
   silver.event_state_availability.
4. DD16: ints read silver ONLY via ``source('silver_window', ...)`` (the window
   prefetch of the run, see test_silver_window_prefetch.py) — never
   hand-inlined ``delta_scan(``.
5. AC3 / DD16 terminal isolation: no gold_v2 model outside the int_* set reads
   silver directly. Only smoke scaffolding (being replaced by the
   M2 tasks) may exist beside the ints today; any future terminal SQL/python
   model containing ``source('silver'`` / ``source('silver_window'`` /
   ``dbt.source(`` / ``delta_scan(``
   fails this guard.
6. The DQ schema yml declares all 8 ints with enforced native contracts and
   the card-§6 windowed tests (window-scoped uniqueness on the grain key,
   not_null on grain keys + match_date, the card-named accepted_values sets,
   and no_rejected_map_leakage_windowed on the 4 mart-anchoring ints).
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

import yaml

GOLD_ROOT = Path(__file__).resolve().parents[1]
GOLD_V2_MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
SCHEMA_YML = GOLD_V2_MODELS_DIR / "schema_int_intermediates.yml"

INT_MODEL_NAMES = [
    "int_rejected_map_keys",
    "int_round_base",
    "int_run_scope",
    "int_kills_clean",
    "int_player_round_identity",
    "int_round_capture_status",
    "int_players_in_round",
    "int_player_round_state",
    "int_team_round_state",
    "int_map_non_players",
]

# Ints that anchor marts and therefore carry the rejected-maps leakage DQ test
# (specs/int_intermediates.md §6).
LEAKAGE_TESTED_INTS = {
    "int_round_base",
    "int_run_scope",
    "int_kills_clean",
    "int_players_in_round",
}

GRAIN_KEYS = {
    "int_rejected_map_keys": ["match_id", "map_partition"],
    "int_round_base": ["match_id", "map_partition", "round_num"],
    "int_run_scope": ["match_id", "map_partition", "round_num"],
    "int_kills_clean": ["kill_event_key"],
    "int_player_round_identity": [
        "match_id",
        "map_partition",
        "round_num",
        "player_steam_id",
    ],
    "int_round_capture_status": ["match_id", "map_partition", "round_num"],
    "int_players_in_round": [
        "match_id",
        "map_partition",
        "round_num",
        "player_steam_id",
    ],
    "int_player_round_state": [
        "match_id",
        "map_partition",
        "round_num",
        "player_steam_id",
    ],
    "int_team_round_state": ["match_id", "map_partition", "round_num", "team_id"],
    "int_map_non_players": ["match_id", "map_partition", "player_steam_id"],
}

# Mart-local scoped ints (specs/_crosscutting.md "Write & build
# mechanics" + each fact card's §2) are named ``int_<mart>_<source>_scoped.sql``
# and live beside the shared ints. They are NOT part of the shared contract set
# above, but they follow every int rule (verified by
# MartLocalScopedIntLintTests below): silver only via source('silver_window', ...) with
# gold_scope_predicate in the FIRST CTE, int_run_scope round-key join, no date
# literals, no hand-inlined delta reads.
SCOPED_INT_RE = re.compile(r"^int_[a-z0-9]+(?:_[a-z0-9]+)*_scoped$")


def _scoped_int_files() -> list[Path]:
    """Mart-local scoped ints present in the gold_v2 dir (empty until the M2
    mart tasks land; each mart adds its own per its spec card)."""
    return sorted(
        p
        for p in GOLD_V2_MODELS_DIR.glob("int_*_scoped.sql")
        if SCOPED_INT_RE.match(p.stem)
    )

_ISO_DATE_LITERAL = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)
_SQL_LINE_COMMENT = re.compile(r"--[^\n]*")
_SQL_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)
_FIRST_CTE = re.compile(r"\bwith\s+([a-zA-Z_]\w*)\s+as\s*\(", re.IGNORECASE)


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _strip_comments(src: str) -> str:
    """Remove Jinja {# #} blocks, SQL -- line, and SQL /* */ block comments.

    The int files never place a ``--`` or ``/*`` sequence inside a string
    literal, so comment stripping is safe here; string literals ARE respected
    by the paren scanner below.
    """
    src = _JINJA_COMMENT.sub(" ", src)
    src = _SQL_BLOCK_COMMENT.sub(" ", src)
    return _SQL_LINE_COMMENT.sub(" ", src)


def _first_cte_body(src: str) -> str:
    """Return the text of the first CTE body (between its outermost parens).

    Parse-based: locates the first ``WITH <name> AS (`` after comment-stripping
    and scans paren depth, skipping single-quoted string literals (incl. the
    SQL '' escape). Raises AssertionError when no first CTE exists.
    """
    cleaned = _strip_comments(src)
    match = _FIRST_CTE.search(cleaned)
    assert match is not None, "no 'WITH <name> AS (' first CTE found"
    i = match.end()  # positioned just after the opening paren
    depth = 1
    in_string = False
    while i < len(cleaned) and depth > 0:
        ch = cleaned[i]
        if in_string:
            if ch == "'":
                # SQL string escape: '' is a literal quote, not a terminator.
                if i + 1 < len(cleaned) and cleaned[i + 1] == "'":
                    i += 1
                else:
                    in_string = False
        elif ch == "'":
            in_string = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        i += 1
    assert depth == 0, "unbalanced parens scanning the first CTE body"
    return cleaned[match.end() : i - 1]


class IntSetPresenceTests(unittest.TestCase):
    """The 8 contract-named int models exist."""

    def test_eight_int_models_exist(self) -> None:
        for name in INT_MODEL_NAMES:
            with self.subTest(model=name):
                self.assertTrue(
                    (GOLD_V2_MODELS_DIR / f"{name}.sql").is_file(),
                    f"missing gold_v2 int model {name}.sql",
                )

    def test_int_inventory_is_exactly_the_contract_set(self) -> None:
        """No surprise extra int_* files: every int_*.sql is either one of the 8
        shared contract ints or a mart-local scoped int matching the
        ``int_<mart>_<source>_scoped`` convention (carve-out — the
        spec cards mandate mart-local scoped reads under exactly this name;
        their int-rule compliance is pinned by MartLocalScopedIntLintTests)."""
        found = sorted(
            p.stem for p in GOLD_V2_MODELS_DIR.glob("int_*.sql") if "smoke" not in p.stem
        )
        unexpected = [
            name
            for name in found
            if name not in INT_MODEL_NAMES and not SCOPED_INT_RE.match(name)
        ]
        self.assertEqual(
            unexpected,
            [],
            "unexpected int_* models outside the contract set / scoped-int "
            f"convention: {unexpected}",
        )
        missing = [name for name in INT_MODEL_NAMES if name not in found]
        self.assertEqual(missing, [], f"missing shared ints: {missing}")


class FirstCteScopePredicateTests(unittest.TestCase):
    """AC1: gold_scope_predicate in the FIRST CTE of every int."""

    def test_scope_predicate_in_first_cte(self) -> None:
        for name in INT_MODEL_NAMES:
            src = _read(GOLD_V2_MODELS_DIR / f"{name}.sql")
            with self.subTest(model=name):
                body = _first_cte_body(src)
                self.assertIn(
                    "gold_scope_predicate(",
                    body,
                    f"{name}: first CTE must carry gold_scope_predicate "
                    "(partition-pruning pushdown invariant)",
                )

    def test_first_cte_parser_negative_control(self) -> None:
        """The parser+assertion itself is red-capable: a file whose predicate
        sits in a LATER CTE must fail the check."""
        bad_sql = (
            "WITH first_cte AS (\n"
            "    SELECT match_id FROM some_table\n"
            "),\n"
            "second_cte AS (\n"
            "    SELECT * FROM first_cte WHERE gold_scope_predicate('x')\n"
            ")\n"
            "SELECT * FROM second_cte\n"
        )
        body = _first_cte_body(bad_sql)
        self.assertNotIn("gold_scope_predicate(", body)


class EventStateRoutingTests(unittest.TestCase):
    """Routing is per match-map via event_state_availability — never a date
    threshold (the 02-26 partial partition and the 02-27..03-16 hole break any
    date gate). No ISO date literal may appear in an int file."""

    def test_no_date_literals_in_ints(self) -> None:
        for name in INT_MODEL_NAMES:
            src = _read(GOLD_V2_MODELS_DIR / f"{name}.sql")
            with self.subTest(model=name):
                hits = _ISO_DATE_LITERAL.findall(_strip_comments(src))
                self.assertEqual(
                    hits,
                    [],
                    f"{name}: date literal(s) {hits} — event-state routing must "
                    "flow through int_round_capture_status, never a date gate",
                )


class SilverAccessTests(unittest.TestCase):
    """DD16: silver is touched only inside int_* models, only via source()."""

    def test_ints_never_hand_inline_delta_scan(self) -> None:
        for name in INT_MODEL_NAMES:
            src = _read(GOLD_V2_MODELS_DIR / f"{name}.sql")
            with self.subTest(model=name):
                self.assertNotIn("delta_scan(", src, f"{name}: use source('silver_window', ...)")

    def test_no_terminal_model_references_silver_directly(self) -> None:
        """AC3: terminal (non-int) gold_v2 models never read silver directly.

        Smoke scaffolding (replaced by the M2 terminal tasks) is
        the only allowed non-int presence today; it is SQL-side and already
        covered by the int-style rules. Any future fact_*/dim_* model that
        touches source('silver')/dbt.source(/delta_scan( fails here.
        """
        allowed_non_int = {"int_smoke__window_check.sql", "smoke_window_terminal.py"}
        offenders: list[str] = []
        for path in sorted(GOLD_V2_MODELS_DIR.glob("*.*")):
            if path.suffix not in (".sql", ".py"):
                continue
            if path.name.startswith("int_"):
                continue
            if path.name in allowed_non_int:
                continue
            src = _read(path)
            for needle in (
                "source('silver'",
                'source("silver"',
                "source('silver_window'",
                'source("silver_window"',
                "dbt.source(",
                "delta_scan(",
            ):
                if needle in src:
                    offenders.append(f"{path.name}: contains {needle!r}")
        self.assertEqual(
            offenders,
            [],
            "terminal gold_v2 models must be ref-only (DD16); silver reads live "
            "exclusively in int_* intermediates",
        )


class MartLocalScopedIntLintTests(unittest.TestCase):
    """Mart-local scoped ints (``int_<mart>_<source>_scoped.sql``)
    follow every int rule — same lints as the shared ints, plus the two
    structural markers of the scoped-read pattern (a silver source() read and
    the int_run_scope round-key join)."""

    def test_scoped_ints_present(self) -> None:
        """The fact_player_round card (§2) mandates four scoped ints; once any
        scoped int exists this set must be complete (pathfinder for the 13
        follow-on mart tasks)."""
        found = {p.stem for p in _scoped_int_files()}
        if not found:
            self.skipTest("no mart-local scoped ints yet (pre-M2)")
        expected = {
            "int_player_round_damage_events_scoped",
            "int_player_round_flash_events_scoped",
            "int_player_round_economy_events_scoped",
            "int_player_round_grenade_events_scoped",
        }
        self.assertTrue(
            expected.issubset(found),
            f"fact_player_round scoped ints missing: {sorted(expected - found)}",
        )

    def test_scoped_ints_follow_int_rules(self) -> None:
        for path in _scoped_int_files():
            src = _read(path)
            with self.subTest(model=path.name):
                body = _first_cte_body(src)
                self.assertIn(
                    "gold_scope_predicate(",
                    body,
                    f"{path.name}: first CTE must carry gold_scope_predicate "
                    "(partition-pruning pushdown invariant)",
                )
                self.assertNotIn(
                    "delta_scan(",
                    src,
                    f"{path.name}: silver reads go through source('silver_window', ...)",
                )
                self.assertIn(
                    "source('silver_window'",
                    src,
                    f"{path.name}: a scoped int must read a silver source",
                )
                self.assertIn(
                    "ref('int_run_scope')",
                    src,
                    f"{path.name}: scoped ints join the int_run_scope round-key set",
                )
                hits = _ISO_DATE_LITERAL.findall(_strip_comments(src))
                self.assertEqual(
                    hits,
                    [],
                    f"{path.name}: date literal(s) {hits} — event-state routing "
                    "must flow through int_round_capture_status, never a date gate",
                )


class TeamRoundStateIdentityFilterTests(unittest.TestCase):
    """int_team_round_state's priority-0 identity candidates are
    type-filtered to freeze_time_end rows (verbatim legacy mirror of
    gold_team_round_stats_exact_team_round_base.sql:48-51 — pinned legacy-side
    by test_round_grain_sql.py). Without the filter the tick-earliest
    team_event_states row wins at priority 0, stamping NULL identity on
    map-round-1 instead of falling through to the priority-1 team_states
    first-tick pick."""

    def test_priority_zero_identity_candidates_filter_freeze_time_end(self) -> None:
        sql = _read(GOLD_V2_MODELS_DIR / "int_team_round_state.sql")
        # Scope to the priority-0 branch of team_identity_candidates: the same
        # predicate form also appears in the fe_exact boundary CASE/WHERE, so a
        # whole-file assertIn cannot isolate the identity filter.
        start = sql.index("team_identity_candidates AS (")
        end = sql.index("UNION ALL", start)
        priority_zero = sql[start:end]
        self.assertIn("LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'", priority_zero)
        self.assertIn("LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'", priority_zero)
        self.assertIn("OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'", priority_zero)


class SchemaYmlTests(unittest.TestCase):
    """The DQ schema yml declares all 8 ints per specs/int_intermediates.md §6."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.doc = yaml.safe_load(SCHEMA_YML.read_text(encoding="utf-8"))
        cls.models = {m["name"]: m for m in cls.doc["models"]}

    def test_all_eight_ints_declared_with_enforced_contracts(self) -> None:
        self.assertEqual(sorted(self.models), sorted(INT_MODEL_NAMES))
        for name, model in self.models.items():
            with self.subTest(model=name):
                self.assertEqual(
                    model.get("contract", {}).get("enforced"),
                    True,
                    f"{name}: native dbt contract must be enforced (v2 schema "
                    "contract — ints are local DuckDB tables, no Delta to "
                    "introspect with the legacy schema_contract macro)",
                )

    def test_windowed_grain_uniqueness_tests(self) -> None:
        for name, keys in GRAIN_KEYS.items():
            model_tests = self.models[name].get("tests", [])
            with self.subTest(model=name):
                uniq = [
                    t["unique_combination_windowed"]
                    for t in model_tests
                    if isinstance(t, dict) and "unique_combination_windowed" in t
                ]
                self.assertTrue(uniq, f"{name}: missing unique_combination_windowed")
                self.assertEqual(uniq[0]["arguments"]["column_names"], keys)

    def test_leakage_tests_on_mart_anchoring_ints(self) -> None:
        for name in INT_MODEL_NAMES:
            model_tests = self.models[name].get("tests", [])
            has_leakage = any(
                isinstance(t, dict) and "no_rejected_map_leakage_windowed" in t
                for t in model_tests
            )
            with self.subTest(model=name):
                self.assertEqual(
                    has_leakage,
                    name in LEAKAGE_TESTED_INTS,
                    f"{name}: no_rejected_map_leakage_windowed expected={name in LEAKAGE_TESTED_INTS}",
                )

    def test_grain_key_not_null_and_match_date(self) -> None:
        for name, model in self.models.items():
            cols = {c["name"]: c for c in model["columns"]}
            required_not_null = set(GRAIN_KEYS[name]) | {"match_date"}
            # int_kills_clean's grain is kill_event_key; its round keys are
            # still not_null per the card ("not_null on grain keys + match_date"
            # plus the round-key columns every int carries).
            if name == "int_kills_clean":
                required_not_null |= {"match_id", "map_partition", "round_num"}
            with self.subTest(model=name):
                for col in sorted(required_not_null):
                    tests = cols[col].get("tests", [])
                    self.assertIn(
                        "not_null_windowed",
                        tests,
                        f"{name}.{col}: missing not_null_windowed",
                    )

    def test_card_named_accepted_values(self) -> None:
        expectations = {
            ("int_kills_clean", "round_time_from_freeze_end_source"),
            ("int_round_capture_status", "event_state_capture_status"),
            ("int_player_round_state", "start_state_source"),
            ("int_player_round_state", "end_state_source"),
            ("int_team_round_state", "team"),
            ("int_team_round_state", "fs_exact_source"),
            ("int_team_round_state", "fe_exact_source"),
        }
        for model_name, col_name in sorted(expectations):
            cols = {c["name"]: c for c in self.models[model_name]["columns"]}
            with self.subTest(model=model_name, column=col_name):
                tests = cols[col_name].get("tests", [])
                av = [
                    t["accepted_values_windowed"]
                    for t in tests
                    if isinstance(t, dict) and "accepted_values_windowed" in t
                ]
                self.assertTrue(
                    av,
                    f"{model_name}.{col_name}: missing accepted_values_windowed",
                )


if __name__ == "__main__":
    unittest.main()
