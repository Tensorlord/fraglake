"""Unit tests for `validate_merged_control_parquet`.

These exercise the strict content-level checks (round continuity, kills per round attempt, missing
kill/plant, missing damage) directly against a `control_parquet_merged/`-shaped directory, i.e.
the parquet that is actually loaded -- independent of the DAG task graph wiring covered by
tests/integration/test_split_strict_dag_wiring.py.
"""
import importlib
import sys
import types
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


def _install_split_dag_import_stubs() -> None:
    airflow_module = types.ModuleType("airflow")
    airflow_decorators = types.ModuleType("airflow.decorators")
    airflow_exceptions = types.ModuleType("airflow.exceptions")
    airflow_sdk = types.ModuleType("airflow.sdk")
    airflow_providers = types.ModuleType("airflow.providers")
    airflow_providers_standard = types.ModuleType("airflow.providers.standard")
    airflow_providers_standard_operators = types.ModuleType("airflow.providers.standard.operators")
    airflow_providers_standard_operators_bash = types.ModuleType("airflow.providers.standard.operators.bash")
    airflow_providers_standard_operators_trigger = types.ModuleType("airflow.providers.standard.operators.trigger_dagrun")
    airflow_operators = types.ModuleType("airflow.operators")
    airflow_operators_bash = types.ModuleType("airflow.operators.bash")
    airflow_operators_trigger = types.ModuleType("airflow.operators.trigger_dagrun")

    airflow_decorators.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)
    airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})

    def _dag(*_args, **_kwargs):
        def _decorator(_fn):
            def _factory(*__args, **__kwargs):
                return object()

            return _factory

        return _decorator

    airflow_sdk.dag = _dag

    class _BashOperator:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

        @classmethod
        def partial(cls, *args, **kwargs):
            return cls(*args, **kwargs)

        def expand(self, **_kwargs):
            return self

    airflow_providers_standard_operators_bash.BashOperator = _BashOperator
    airflow_providers_standard_operators_trigger.TriggerDagRunOperator = _BashOperator
    airflow_operators_bash.BashOperator = _BashOperator
    airflow_operators_trigger.TriggerDagRunOperator = _BashOperator

    demo_tasks_module = types.ModuleType("tasks.demo_processing_tasks_s3")
    demo_tasks_module.enrich_and_clean_parquet_with_postgres = lambda *args, **kwargs: None
    demo_tasks_module.lookup_match_key = lambda *args, **kwargs: None
    demo_tasks_module.update_processing_ops_failure_s3 = lambda *args, **kwargs: None
    demo_tasks_module.update_processing_ops_success_s3 = lambda *args, **kwargs: None

    parquet_tasks_module = types.ModuleType("tasks.parquet_conversion_tasks")
    parquet_tasks_module.cleanup_local_staging_dir = lambda *args, **kwargs: None
    parquet_tasks_module.refuse_duplicate_demos = lambda *args, **kwargs: None
    parquet_tasks_module.upload_parquet_to_minio = lambda *args, **kwargs: None

    postgres_module = types.ModuleType("tasks.shared.postgres_helper")
    postgres_module.get_postgres_hook = lambda *args, **kwargs: None

    sys.modules.setdefault("airflow", airflow_module)
    sys.modules.setdefault("airflow.decorators", airflow_decorators)
    sys.modules.setdefault("airflow.exceptions", airflow_exceptions)
    sys.modules.setdefault("airflow.sdk", airflow_sdk)
    sys.modules.setdefault("airflow.providers", airflow_providers)
    sys.modules.setdefault("airflow.providers.standard", airflow_providers_standard)
    sys.modules.setdefault("airflow.providers.standard.operators", airflow_providers_standard_operators)
    sys.modules.setdefault("airflow.providers.standard.operators.bash", airflow_providers_standard_operators_bash)
    sys.modules.setdefault("airflow.providers.standard.operators.trigger_dagrun", airflow_providers_standard_operators_trigger)
    sys.modules.setdefault("airflow.operators", airflow_operators)
    sys.modules.setdefault("airflow.operators.bash", airflow_operators_bash)
    sys.modules.setdefault("airflow.operators.trigger_dagrun", airflow_operators_trigger)
    sys.modules.setdefault("tasks.demo_processing_tasks_s3", demo_tasks_module)
    sys.modules.setdefault("tasks.parquet_conversion_tasks", parquet_tasks_module)
    sys.modules.setdefault("tasks.shared.postgres_helper", postgres_module)


def _import_split_module():
    _install_split_dag_import_stubs()
    return importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")


def _write_rows(path: Path, rows: list[dict]):
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


def _kill(
    round_num: int,
    tick: int,
    *,
    round_start_tick: int | None = None,
    killer: int = 1,
    victim: int = 2,
    weapon_type: int = 303,
) -> dict:
    """One kill row. Without `round_start_tick` the round started at tick `round_num`."""
    return {
        "round_num": round_num,
        "tick": tick,
        "round_start_tick": round_num if round_start_tick is None else round_start_tick,
        "weapon_type": weapon_type,
        "killer_steam_id": killer,
        "victim_steam_id": victim,
        "killer_name": f"player{killer}",
        "victim_name": f"player{victim}",
    }


def _write_clean_merged_dir(merged_dir: Path, *, rounds: int = 2) -> None:
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(r, r * 100) for r in range(1, rounds + 1)],
    )
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": r, "tick": r * 100, "attacker_steam_id": 1} for r in range(1, rounds + 1)],
    )
    _write_rows(
        merged_dir / "grenade_events.parquet",
        [{"round_num": 1, "tick": 50, "thrower_steam_id": 1}],
    )
    _write_rows(
        merged_dir / "bomb_events.parquet",
        [{"round_num": 1, "tick": 60, "event_type": "plant", "player_steam_id": 1}],
    )


def test_validate_merged_control_parquet_passes_on_clean_dense_rounds(tmp_path: Path):
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    _write_clean_merged_dir(merged_dir, rounds=3)

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is True
    assert result["errors"] == []
    assert result["round_counts"]["rounds_seen"] == [1, 2, 3]
    assert result["control_parquet_path"] == str(merged_dir)
    assert result["match_id"] == 2389642
    # Report is written for observability even on a passing run.
    assert result["report_path"] is not None
    assert Path(result["report_path"]).exists()


def test_validate_merged_control_parquet_flags_round_continuity_gap(tmp_path: Path):
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    # Rounds 1 and 3 present, round 2 missing entirely (gap).
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(1, 100), _kill(3, 300)],
    )
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": 1, "tick": 100, "attacker_steam_id": 1}, {"round_num": 3, "tick": 300, "attacker_steam_id": 1}],
    )
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any("continuity gaps" in err for err in result["errors"])
    assert any("[2]" in err for err in result["errors"])


def test_validate_merged_control_parquet_flags_kill_cap_but_demotes_missing_damage_to_warning(
    tmp_path: Path,
):
    """Review fix A: kills>MAX_KILLS_PER_ROUND in one attempt is a true dirtiness signal and stays a
    BLOCKING error, but "missing damage event" is a data-completeness heuristic and must now be
    a non-blocking WARNING, not an error. This still fails closed overall (because of the kill
    cap), so it does not by itself prove the demotion -- see
    test_validate_merged_control_parquet_completeness_issues_alone_do_not_block below for that."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    # Round 1: 11 kills (over MAX_KILLS_PER_ROUND=10), no damage events at all.
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(1, 100 + i) for i in range(11)],
    )
    _write_rows(merged_dir / "damage_events.parquet", [])
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any("kill count 11 > 10" in err for err in result["errors"])
    # "missing damage event" moved OUT of errors and INTO warnings.
    assert not any("missing damage event" in err for err in result["errors"])
    assert any("missing damage event" in w for w in result["warnings"])


def test_validate_merged_control_parquet_flags_round_missing_kill_and_plant_as_warning_only(
    tmp_path: Path,
):
    """Review fix A: "missing kill OR plant" alone must NOT block -- see the dedicated
    completeness-only acceptance test below for the case that actually proves non-blocking."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    # Round 1 has damage but neither a kill nor a bomb plant.
    _write_rows(merged_dir / "kill_events.parquet", [])
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": 1, "tick": 100, "attacker_steam_id": 1}],
    )
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [{"round_num": 1, "tick": 60, "event_type": "defuse", "player_steam_id": 1}])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    # Missing kill/plant is the ONLY issue in this round, and it is now a warning, not an error
    # -- so a clean-otherwise map with this one edge round must PASS the gate.
    assert result["passed"] is True
    assert not any("missing kill OR plant" in err for err in result["errors"])
    assert any("missing kill OR plant" in w for w in result["warnings"])


def test_validate_merged_control_parquet_completeness_issues_alone_do_not_block_load(
    tmp_path: Path,
):
    """Review fix A acceptance (a) -- THE load-bearing test for the demotion.

    A merged map with one legit round lacking a damage row (round 1: kill but no damage row --
    e.g. a headshot with an instant-kill damage event that got sampled out, or a bomb-timeout
    round) AND a second round with no kill AND no plant (round 2: a save round -- damage exists
    but the round timed out with neither team killing/planting) must NOT block the gate: both are
    data-completeness heuristics, not dirtiness signals. If either rule were still classified as
    a blocking error (i.e. this fix were reverted), `passed` would be False here -- that is
    exactly what this test guards against. Both issues must still be visible in `warnings` so
    they remain observable."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    # Round 1: has a kill, but zero damage rows (missing-damage completeness heuristic).
    # Round 2: has a damage row, but zero kills and zero plants (missing-kill-or-plant heuristic).
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(1, 100)],
    )
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": 2, "tick": 200, "attacker_steam_id": 1}],
    )
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is True, f"expected gate to NOT block on completeness-only issues, got errors={result['errors']}"
    assert result["errors"] == []
    assert any("missing damage event" in w for w in result["warnings"])
    assert any("missing kill OR plant" in w for w in result["warnings"])
    # Still fully observable in round_counts.
    assert result["round_counts"]["rounds_seen"] == [1, 2]


def test_validate_merged_control_parquet_round_continuity_gap_still_blocks(tmp_path: Path):
    """Review fix A acceptance (b): a TRUE dirtiness signal (round-number continuity gap)
    must still block the gate even after completeness rules are demoted to warnings. This is
    effectively the same scenario as
    test_validate_merged_control_parquet_flags_round_continuity_gap above, kept as a second,
    explicitly-named acceptance-criterion test per the fix's required test list."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(1, 100), _kill(3, 300)],
    )
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": 1, "tick": 100, "attacker_steam_id": 1}, {"round_num": 3, "tick": 300, "attacker_steam_id": 1}],
    )
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any("continuity gaps" in err for err in result["errors"])


def test_validate_merged_control_parquet_kills_over_cap_still_blocks(tmp_path: Path):
    """Review fix A acceptance (c): kills>MAX_KILLS_PER_ROUND (a true dirtiness signal --
    round misnumbering/duplication inflates kill counts past what's physically possible in one
    real round) must still block the gate."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(1, 100 + i) for i in range(11)],
    )
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": 1, "tick": 100, "attacker_steam_id": 1}],
    )
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any("kill count 11 > 10" in err for err in result["errors"])


def test_validate_merged_control_parquet_fails_closed_when_merge_did_not_succeed(tmp_path: Path):
    split_module = _import_split_module()
    control_result = {
        "success": False,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "error_message": "Failed to prepare split strict control parquet payload: boom",
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any("control_parquet_missing" in err for err in result["errors"])


def test_validate_merged_control_parquet_fails_closed_when_merge_succeeded_but_merged_dir_empty(
    tmp_path: Path,
):
    """FIX 1: success=True must NOT be trusted on its own.

    If the upstream merge step reports `success=True` but `control_parquet_merged/` is missing
    or empty, every `_read_parquet_rows` call returns `[]`, so `rounds_seen` stays empty. Before
    the fix, the `if rounds_seen:` block was simply skipped, `errors` stayed `[]`, and this
    function returned `passed=True` -- fail-OPEN, admitting an empty/dirty load. This asserts the
    gate now fails closed in that case.
    """
    split_module = _import_split_module()
    # Directory does not even exist -- the most extreme "empty" case (also covers the case of an
    # existing-but-empty directory, since `_read_parquet_rows` returns `[]` for missing files
    # either way).
    merged_dir = tmp_path / "run" / "control_parquet_merged"

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert result["errors"], "expected a fail-closed error for the empty/missing merged parquet"
    assert any(
        "no positive-round rows" in err or "refusing to load" in err for err in result["errors"]
    )


def test_validate_merged_control_parquet_fails_closed_when_merged_dir_exists_but_all_tables_empty(
    tmp_path: Path,
):
    """Same fail-closed case as above, but with an existing directory containing zero-row parquet
    files (rather than a directory that never got created) -- the other shape "empty" can take.
    """
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(merged_dir / "kill_events.parquet", [])
    _write_rows(merged_dir / "damage_events.parquet", [])
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any(
        "no positive-round rows" in err or "refusing to load" in err for err in result["errors"]
    )


def test_split_strict_block_on_validation_errors_defaults_true(monkeypatch):
    monkeypatch.delenv("SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS", raising=False)
    split_module = _import_split_module()
    importlib.reload(split_module)
    assert split_module.SPLIT_STRICT_BLOCK_ON_VALIDATION_ERRORS is True


def test_split_strict_fail_on_sequence_drop_stays_default_false(monkeypatch):
    monkeypatch.delenv("SPLIT_STRICT_FAIL_ON_SEQUENCE_DROP", raising=False)
    split_module = _import_split_module()
    importlib.reload(split_module)
    assert split_module.SPLIT_STRICT_FAIL_ON_SEQUENCE_DROP is False


def test_validate_merged_control_parquet_round_counts_not_polluted_by_zero_reads(tmp_path: Path):
    """Review fix C2 -- load-bearing for the defaultdict-pollution fix.

    Round 1 has a kill but ZERO damage rows and ZERO grenade rows and ZERO plants. Before the
    fix, the per-round loop read `damages[rn]`/`grenades[rn]`/`plants[rn]` via defaultdict
    subscript, which INSERTS a zero-valued key as a side effect of merely checking it -- so
    `damage_rounds`/`grenade_rounds`/`plant_rounds` in `round_counts` would wrongly include round
    1 even though round 1 has NO damage/grenade/plant rows at all. Reading with `.get(rn, 0)`
    (the fix) must NOT insert those keys, so `round_counts` accurately reflects only rounds that
    actually have rows in each table. If the defaultdict-subscript bug were still present, this
    test's `damage_rounds`/`grenade_rounds`/`plant_rounds` assertions would fail (they would
    include round 1)."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(1, 100)],
    )
    _write_rows(merged_dir / "damage_events.parquet", [])
    _write_rows(merged_dir / "grenade_events.parquet", [])
    _write_rows(merged_dir / "bomb_events.parquet", [])

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["round_counts"]["rounds_seen"] == [1]
    assert result["round_counts"]["kill_rounds"] == [1]
    # None of these tables actually have a round-1 row -- must stay empty, not [1].
    assert result["round_counts"]["damage_rounds"] == []
    assert result["round_counts"]["grenade_rounds"] == []
    assert result["round_counts"]["plant_rounds"] == []


def test_validate_merged_control_parquet_treats_absent_success_key_as_not_succeeded(tmp_path: Path):
    """Review fix C3 -- load-bearing for the fail-closed default.

    `control_result` here omits the `success` key entirely (distinct from explicitly setting
    `success=False`, which is already covered by
    test_validate_merged_control_parquet_fails_closed_when_merge_did_not_succeed). Before the
    fix, `.get("success", True)` defaulted a MISSING key to trusted/succeeded, which is the wrong
    fail-closed direction for a gate whose entire job is to refuse to load anything it cannot
    positively confirm succeeded. After the fix (`.get("success", False)`), an absent key must be
    treated exactly like `success=False`: not-passed, with the `control_parquet_missing` error."""
    split_module = _import_split_module()
    control_result = {
        # "success" intentionally omitted.
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is False
    assert any("control_parquet_missing" in err for err in result["errors"])


def test_validate_merged_control_parquet_normal_success_path_still_passes(tmp_path: Path):
    """Companion to the C3 fail-closed-default test: confirms the fix did not break the NORMAL
    success path, which always sets `success=True` explicitly (see
    `build_split_control_parquet_payload`) -- this must still validate content and pass on clean
    data exactly as before."""
    split_module = _import_split_module()
    merged_dir = tmp_path / "run" / "control_parquet_merged"
    _write_clean_merged_dir(merged_dir, rounds=2)

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(tmp_path / "run"),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }

    result = split_module.validate_merged_control_parquet(control_result)

    assert result["passed"] is True
    assert result["errors"] == []


def test_relative_demo_key_is_resolved_under_the_configured_base(monkeypatch):
    split_module = _import_split_module()
    monkeypatch.setenv("SPLIT_STRICT_DEMO_INPUT_BASE_DIR", "/srv/demos")

    assert split_module._resolve_split_demo_input_path("s3://any-bucket/7/a.dem") == "/srv/demos/7/a.dem"
    assert split_module._resolve_split_demo_input_path("7/a.dem") == "/srv/demos/7/a.dem"


def test_relative_demo_key_without_a_base_fails_naming_the_variable(monkeypatch):
    split_module = _import_split_module()
    monkeypatch.delenv("SPLIT_STRICT_DEMO_INPUT_BASE_DIR", raising=False)

    with pytest.raises(ValueError, match="SPLIT_STRICT_DEMO_INPUT_BASE_DIR"):
        split_module._resolve_split_demo_input_path("7/a.dem")


@pytest.mark.parametrize(
    ("reported_missing", "expected_errors"),
    [
        ([3, 5], []),
        ([3], ["Round continuity gaps in merged parquet: [5]"]),
        ([], ["Round continuity gaps in merged parquet: [3, 5]"]),
    ],
    ids=["every_gap_reported", "one_gap_unreported", "no_gap_reported"],
)
def test_validate_merged_control_parquet_passes_only_reported_round_gaps(
    tmp_path: Path, reported_missing: list[int], expected_errors: list[str]
):
    split_module = _import_split_module()
    merged_dir = tmp_path / "control_parquet_merged"
    _write_clean_merged_dir(merged_dir, rounds=6)
    for table in ("kill_events", "damage_events"):
        path = merged_dir / f"{table}.parquet"
        _write_rows(path, [row for row in pq.read_table(path).to_pylist() if row["round_num"] not in (3, 5)])

    result = split_module.validate_merged_control_parquet(
        {
            "success": True,
            "control_parquet_path": str(merged_dir),
            "split_normalization_stats": {"missing_rounds": reported_missing},
        }
    )

    assert result["errors"] == expected_errors
    assert result["passed"] is (not expected_errors)


def _attempt(first_tick: int, kills: int, *, round_num: int = 1, round_start_tick: int = 500) -> list[dict]:
    """`kills` ordinary kills of one attempt, one per tick from `first_tick`."""
    return [
        _kill(round_num, first_tick + i, round_start_tick=round_start_tick, killer=1 + i % 5, victim=6 + i % 5)
        for i in range(kills)
    ]


def _self_kills(tick: int, players: int, *, round_num: int = 1, round_start_tick: int = 500) -> list[dict]:
    """World self-kills (weapon type 407) of `players` players at one tick."""
    return [
        _kill(round_num, tick, round_start_tick=round_start_tick, killer=p, victim=p, weapon_type=407)
        for p in range(1, players + 1)
    ]


def _round_row(round_num: int, start_tick: int, end_tick: int) -> dict:
    return {"round_num": round_num, "start_tick": start_tick, "end_tick": end_tick}


def _validate_kills(merged_dir: Path, kills: list[dict], round_rows: list[dict] | None = None) -> dict:
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(merged_dir / "kill_events.parquet", kills)
    _write_rows(merged_dir / "round_events.parquet", round_rows or [_round_row(1, 500, 3000)])
    return _import_split_module().validate_merged_control_parquet(
        {"success": True, "control_parquet_path": str(merged_dir)}
    )


@pytest.mark.parametrize(
    ("kills", "expected_errors"),
    [
        (_attempt(600, 10), []),
        (_attempt(600, 11), ["Round 1: kill count 11 > 10"]),
        # A restore: the voided attempt, the burst of ten self-kills and the replay.
        (_attempt(600, 8) + _self_kills(700, 10) + _attempt(800, 9), []),
        # The fewest self-kills that are a burst.
        (_attempt(600, 8) + _self_kills(700, 5) + _attempt(800, 9), []),
        # Four self-kills are not a burst: they are kills of the one attempt.
        (_attempt(600, 7) + _self_kills(700, 4), ["Round 1: kill count 11 > 10"]),
        # The attempt after a restore is held to the same limit.
        (_attempt(600, 3) + _self_kills(700, 10) + _attempt(800, 11), ["Round 1: kill count 11 > 10"]),
    ],
    ids=["ten", "eleven", "restore_burst", "five_self_kills", "four_self_kills", "eleven_after_restore"],
)
def test_validate_merged_control_parquet_counts_kills_per_attempt(
    tmp_path: Path, kills: list[dict], expected_errors: list[str]
):
    result = _validate_kills(tmp_path / "control_parquet_merged", kills)

    assert result["errors"] == expected_errors
    assert result["passed"] is (not expected_errors)


def test_validate_merged_control_parquet_leaves_out_pre_live_round_one_attempts(tmp_path: Path):
    # Round 1 went live at tick 500; the twelve kills of the start at tick 35 are before it.
    kills = _attempt(100, 12, round_start_tick=35) + _attempt(600, 7)

    result = _validate_kills(tmp_path / "control_parquet_merged", kills)

    assert result["errors"] == []


def test_validate_merged_control_parquet_counts_restarts_of_a_later_round_apart(tmp_path: Path):
    kills = (
        _attempt(600, 7)
        + _attempt(3200, 8, round_num=2, round_start_tick=3100)
        + _attempt(4200, 8, round_num=2, round_start_tick=4100)
    )
    round_rows = [_round_row(1, 500, 3000), _round_row(2, 4100, 6000)]

    result = _validate_kills(tmp_path / "control_parquet_merged", kills, round_rows)

    assert result["errors"] == []


@pytest.mark.parametrize(
    "damage",
    [
        lambda row: {k: v for k, v in row.items() if k != "round_start_tick"},
        lambda row: {**row, "round_start_tick": None},
        lambda row: {**row, "tick": None},
        lambda row: {k: v for k, v in row.items() if k != "weapon_type"},
    ],
    ids=["no_round_start_tick", "empty_round_start_tick", "empty_tick", "no_weapon_type"],
)
def test_validate_merged_control_parquet_refuses_kills_it_cannot_count(tmp_path: Path, damage):
    kills = [damage(row) for row in _attempt(600, 2)]

    result = _validate_kills(tmp_path / "control_parquet_merged", kills)

    assert result["passed"] is False
    assert [err.split(":")[0] for err in result["errors"]] == ["Kill count input missing"]


def test_validate_merged_control_parquet_refuses_a_missing_kill_table(tmp_path: Path):
    merged_dir = tmp_path / "control_parquet_merged"
    _write_clean_merged_dir(merged_dir)
    (merged_dir / "kill_events.parquet").unlink()

    result = _import_split_module().validate_merged_control_parquet(
        {"success": True, "control_parquet_path": str(merged_dir)}
    )

    assert result["passed"] is False
    assert [err.split(":")[0] for err in result["errors"]] == ["Kill count input missing"]
