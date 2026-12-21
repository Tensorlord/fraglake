"""The build window reaches the dbt models through the environment, not ``--vars``.

Expected outcomes come from the contract of the window (the ``match_date`` predicate of a
window ``[start, end]`` and ``true`` when no window is set), not from the macro under test.

The dbt tests compile the real project in a scratch copy with the DuckDB adapter, no
database content and no network: compiling renders the SQL and never runs it. Every
invocation shares one target directory on purpose: that is how a run reuses the project
parse a previous invocation saved (a second phase, the next window), so these tests prove
a window cannot be carried over from one invocation to the next.
"""

from __future__ import annotations

import importlib.util
import os
import re
import shutil
from pathlib import Path
from unittest import mock

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

# --------------------------------------------------------------------------- #
# Static: no model, macro or test reads the window from var()
# --------------------------------------------------------------------------- #
_WINDOW_VAR_RE = re.compile(r"""\bvar\(\s*['"]window_""")
_PROJECT_SQL_DIRS = ("models", "macros", "tests/gold", "analyses")


def test_no_project_file_reads_the_window_from_var() -> None:
    offenders: list[str] = []
    files = [REPO_ROOT / "dbt_project.yml"]
    for name in _PROJECT_SQL_DIRS:
        files += [
            p
            for p in (REPO_ROOT / name).rglob("*")
            if p.is_file() and p.suffix in {".sql", ".py", ".yml", ".yaml"}
        ]
    for path in files:
        if _WINDOW_VAR_RE.search(path.read_text(encoding="utf-8")):
            offenders.append(path.relative_to(REPO_ROOT).as_posix())
    assert offenders == [], (
        "the window comes from DBT_WINDOW_START_DATE / DBT_WINDOW_END_DATE "
        f"(macros/gold_window.sql), not var(): {offenders}"
    )


# --------------------------------------------------------------------------- #
# dbt: compile and list the real project under different windows
# --------------------------------------------------------------------------- #
DBT_AVAILABLE = importlib.util.find_spec("dbt.adapters.duckdb") is not None
requires_dbt = pytest.mark.skipif(not DBT_AVAILABLE, reason="dbt-duckdb is not installed")

START_ENV = "DBT_WINDOW_START_DATE"
END_ENV = "DBT_WINDOW_END_DATE"
WINDOW = ("2031-04-01", "2031-04-02")
OTHER_WINDOW = ("2031-05-10", "2031-05-17")

# Dummy lake settings: parsing the project needs them, compiling never connects.
_DBT_ENV = {
    "OVH_S3_BUCKET": "example-bucket",
    "OVH_S3_ACCESS_KEY_ID": "example-key",
    "OVH_S3_SECRET_ACCESS_KEY": "example-secret",
    "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
    "OVH_S3_REGION": "example-region",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
}

# Nodes that cover every way the window is used: staging models (windowed branch or
# `true`), a singular test with a vacuous branch, and generic windowed tests. Selecting a
# model compiles its tests too.
_COMPILE_SELECT = (
    "stg_silver_player_states",
    "stg_silver_kill_events",
    "gold_clutch_events_window_replacement_idempotent",
    "path:models/marts/gold_v2/schema_fact_clutch.yml,test_name:not_null_windowed",
)
_PROFILES = """\
gold_layer:
  target: duckdb
  outputs:
    duckdb:
      type: duckdb
      path: ":memory:"
      schema: gold
      threads: 1
"""
_PROJECT_ITEMS = ("dbt_project.yml", "models", "macros", "analyses", "seeds", "snapshots", "tests/gold")


@pytest.fixture(scope="module")
def project(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("gold_project")
    for item in _PROJECT_ITEMS:
        source = REPO_ROOT / item
        target = root / item
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.is_dir():
            shutil.copytree(source, target)
        else:
            shutil.copy2(source, target)
    (root / "tests" / "dbt").mkdir(parents=True, exist_ok=True)
    (root / "profiles.yml").write_text(_PROFILES, encoding="utf-8")
    return root


def _invoke(project: Path, command: str, *args: str, window: tuple[str | None, str | None] = (None, None)):
    """One dbt invocation in the shared project and target directory, with exactly the
    given window in its environment (``None`` leaves the variable unset)."""
    env = dict(_DBT_ENV)
    start, end = window
    if start is not None:
        env[START_ENV] = start
    if end is not None:
        env[END_ENV] = end
    argv = [
        "--quiet",
        command,
        "--project-dir", str(project),
        "--profiles-dir", str(project),
        "--target-path", str(project / "target"),
        "--log-path", str(project / "logs"),
        *args,
    ]
    with mock.patch.dict(os.environ, env):
        # mock.patch.dict puts everything back on exit, including what is removed here.
        for name in (START_ENV, END_ENV):
            if name not in env:
                os.environ.pop(name, None)
        from dbt.cli.main import dbtRunner

        return dbtRunner().invoke(argv)


def _compile(project: Path, window: tuple[str | None, str | None]) -> dict[str, str]:
    result = _invoke(project, "compile", "--select", *_COMPILE_SELECT, window=window)
    assert result.success, result.exception
    return {r.node.name: r.node.compiled_code for r in result.result.results}


def _list(project: Path, window: tuple[str | None, str | None]) -> list[str]:
    result = _invoke(project, "ls", "--resource-type", "all", window=window)
    assert result.success, result.exception
    return sorted(result.result)


def _flat(sql: str) -> str:
    return " ".join(sql.split())


def _predicate(alias: str, window: tuple[str, str]) -> str:
    start, end = window
    return f"{alias}match_date >= DATE '{start}' AND {alias}match_date <= DATE '{end}'"


@requires_dbt
def test_window_in_the_environment_scopes_the_compiled_models(project: Path) -> None:
    compiled = _compile(project, WINDOW)

    assert _predicate("src.", WINDOW) in _flat(compiled["stg_silver_player_states"])
    assert _predicate("", WINDOW) in _flat(compiled["stg_silver_kill_events"])
    # The singular test bounds three selects by the window and has no vacuous branch.
    singular = _flat(compiled["gold_clutch_events_window_replacement_idempotent"])
    assert singular.count(f"match_date >= DATE '{WINDOW[0]}'") == 3
    assert singular.count(f"match_date <= DATE '{WINDOW[1]}'") == 3
    assert "WHERE 1 = 0" not in singular
    # A generic windowed test.
    assert _predicate("", WINDOW) in _flat(compiled["not_null_windowed_fact_clutch_match_id"])


@requires_dbt
def test_compiled_sql_of_two_windows_differs_only_in_the_dates(project: Path) -> None:
    first = _compile(project, WINDOW)
    second = _compile(project, OTHER_WINDOW)

    assert first.keys() == second.keys()
    for name, sql in first.items():
        carried = sql.replace(WINDOW[0], OTHER_WINDOW[0]).replace(WINDOW[1], OTHER_WINDOW[1])
        assert carried == second[name], name
        assert WINDOW[0] not in second[name] and WINDOW[1] not in second[name], name


@requires_dbt
@pytest.mark.parametrize("window", [(None, None), ("", ""), ("  ", "")])
def test_no_window_reads_full_history(project: Path, window: tuple[str | None, str | None]) -> None:
    # Compile a window first: the saved parse of that invocation must not narrow this one.
    _compile(project, WINDOW)
    compiled = _compile(project, window)

    for name in ("stg_silver_player_states", "stg_silver_kill_events", "not_null_windowed_fact_clutch_match_id"):
        assert "DATE '" not in compiled[name], name
        assert "true" in _flat(compiled[name]), name
    singular = _flat(compiled["gold_clutch_events_window_replacement_idempotent"])
    assert "WHERE 1 = 0" in singular
    assert "DATE '" not in singular


@requires_dbt
@pytest.mark.parametrize("window", [(WINDOW[0], None), (None, WINDOW[1]), (WINDOW[0], " ")])
def test_one_date_without_the_other_fails_the_compile(project: Path, window: tuple[str | None, str | None]) -> None:
    result = _invoke(project, "compile", "--select", "stg_silver_player_states", window=window)

    assert not result.success
    assert START_ENV in str(result.exception) and END_ENV in str(result.exception)


@requires_dbt
def test_a_window_does_not_survive_in_the_saved_parse_or_into_the_next_invocation(project: Path) -> None:
    target = project / "target"
    shutil.rmtree(target, ignore_errors=True)

    # Invocation 1 parses under a window and saves the parse.
    parsed = _invoke(project, "parse", window=WINDOW)
    assert parsed.success, parsed.exception
    saved = [target / "manifest.json", target / "partial_parse.msgpack"]
    for path in saved:
        content = path.read_bytes()
        for date in WINDOW:
            assert date.encode() not in content, f"{path.name} carries the window"

    # Invocation 2 reuses that parse under another window, invocation 3 under none.
    other = _compile(project, OTHER_WINDOW)["stg_silver_kill_events"]
    assert OTHER_WINDOW[0] in other and WINDOW[0] not in other
    assert "DATE '" not in _compile(project, (None, None))["stg_silver_kill_events"]
    # And the window of invocation 1 comes back as itself, not as a remembered one.
    again = _compile(project, WINDOW)["stg_silver_kill_events"]
    assert WINDOW[0] in again and OTHER_WINDOW[0] not in again


@requires_dbt
def test_listing_the_project_is_the_same_for_every_window(project: Path) -> None:
    listing = _list(project, WINDOW)

    assert listing == _list(project, OTHER_WINDOW)
    assert listing == _list(project, (None, None))
    assert "gold_layer.gold_clutch_events_window_replacement_idempotent" in listing
