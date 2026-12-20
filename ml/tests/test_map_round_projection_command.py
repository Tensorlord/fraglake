"""Command line and lake wiring of the map round projection, with injected environment and fake connections.

Exit codes: 2 for an invalid configuration (before credentials are read), 1 for missing lake credentials or a failed
build (before any read), 0 for a built dataset.  The lake is never reached.
"""
from __future__ import annotations

import ast
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from cs_platform_common.lake_access import REQUIRED_VARS, LakeSettings

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from map_round_projection import __main__ as cli  # noqa: E402
from map_round_projection import halftime_dataset as hd  # noqa: E402
from map_round_projection.config import ProjectionConfig, load_config_from_mapping  # noqa: E402
from test_map_round_projection_config import valid_payload  # noqa: E402
from test_map_round_projection_evaluation import FEATURES, make_config, planted_side_gold  # noqa: E402
from test_map_round_projection_halftime_dataset import Gold, _regulation_gold  # noqa: E402

PACKAGE = ML_ROOT / "map_round_projection"

LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "test-access-key-id",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret-value-never-shown",
    "OVH_S3_BUCKET": "test-lake-bucket",
    "OVH_S3_REGION": "waw",
}


def _write_config(tmp_path: Path, *, version: int = 2) -> Path:
    path = tmp_path / "projection.yaml"
    payload = valid_payload((tmp_path / "out").as_posix())
    payload["version"] = version
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return path


def _config(tmp_path: Path) -> ProjectionConfig:
    return load_config_from_mapping(valid_payload(str(tmp_path)))


# ------------------------------------------------------------------ exit codes


@pytest.mark.parametrize("arguments", [["build-dataset"], ["evaluate"],
                                       ["compare", "--baseline", "a" * 64, "--candidate", "b" * 64]],
                         ids=lambda arguments: arguments[0])
def test_every_command_requires_a_configuration(arguments: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main(arguments)

    assert exit_info.value.code == cli.EXIT_INVALID_CONFIGURATION
    assert "required: --config" in capsys.readouterr().err


def test_an_invalid_configuration_exits_2_before_any_source_is_made(tmp_path: Path,
                                                                    capsys: pytest.CaptureFixture[str]) -> None:
    def forbidden(config: ProjectionConfig) -> hd.GoldSources:
        raise AssertionError("sources were made")

    status = cli.main(["build-dataset", "--config", str(_write_config(tmp_path, version=9))], forbidden)

    assert status == cli.EXIT_INVALID_CONFIGURATION == 2
    assert "Invalid configuration" in capsys.readouterr().err


def test_missing_lake_credentials_exit_1_before_any_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(cli, "process_environment", lambda: {})

    status = cli.main(["build-dataset", "--config", str(_write_config(tmp_path))])

    assert status == cli.EXIT_RUN_FAILED == 1
    assert "OVH_S3_" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_a_build_prints_the_counts_and_writes_the_dataset(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    gold = _regulation_gold()
    gold.slot_row(900, "tm-a", half=(7, 12), final=14, played=23)  # illegal final score
    gold.slot_row(900, "tm-b", half=(5, 12), final=9, played=23)
    path = _write_config(tmp_path)

    status = cli.main(["build-dataset", "--config", str(path)], lambda config: gold.sources())

    output = capsys.readouterr().out
    assert status == 0
    assert "maps_read=2\nmaps_kept=1\n" in output
    assert "excluded_illegal_final_score=1" in output and "excluded_not_two_team_slots=0" in output
    assert "data_snapshot=fact_map_outcome=11;" in output
    assert (tmp_path / "out" / "datasets").is_dir()


def test_a_failed_read_exits_1(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def failing_snapshot() -> dict[str, str]:
        raise hd.DatasetError("Gold table fact_team_round has no Delta log under s3://b/p.")

    status = cli.main(["build-dataset", "--config", str(_write_config(tmp_path))],
                      lambda config: hd.GoldSources(Gold().connection, failing_snapshot))

    assert status == 1
    assert "no Delta log" in capsys.readouterr().err


# ------------------------------------------------------------------ evaluate and compare


def _fixture_config_file(tmp_path: Path, **overrides: Any) -> tuple[Path, ProjectionConfig]:
    config = make_config(tmp_path / "out", **overrides)
    path = tmp_path / "evaluate.yaml"
    path.write_text(yaml.safe_dump(config.to_dict(), sort_keys=False), encoding="utf-8")
    return path, config


def test_evaluate_writes_the_evaluation_and_prints_its_hash_and_directory(tmp_path: Path,
                                                                           capsys: pytest.CaptureFixture[str]) -> None:
    path, config = _fixture_config_file(tmp_path)

    status = cli.main(["evaluate", "--config", str(path)], lambda _config: planted_side_gold(7).sources())

    output = capsys.readouterr().out
    assert status == 0
    assert f"config_hash={config.config_hash}" in output
    assert (tmp_path / "out" / "evaluations" / config.config_hash / "report.json").is_file()


def test_evaluate_exits_2_on_an_invalid_configuration_before_any_source_is_made(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def forbidden(config: ProjectionConfig) -> hd.GoldSources:
        raise AssertionError("sources were made")

    status = cli.main(["evaluate", "--config", str(_write_config(tmp_path, version=9))], forbidden)

    assert status == cli.EXIT_INVALID_CONFIGURATION
    assert "Invalid configuration" in capsys.readouterr().err


def test_evaluate_exits_1_on_missing_lake_credentials_before_any_read(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(cli, "process_environment", lambda: {})

    status = cli.main(["evaluate", "--config", str(_write_config(tmp_path))])

    assert status == cli.EXIT_RUN_FAILED
    assert "OVH_S3_" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_evaluate_refuses_a_configuration_that_is_already_scored(tmp_path: Path,
                                                                  capsys: pytest.CaptureFixture[str]) -> None:
    path, _ = _fixture_config_file(tmp_path)
    assert cli.main(["evaluate", "--config", str(path)], lambda _config: planted_side_gold(7).sources()) == 0
    capsys.readouterr()

    status = cli.main(["evaluate", "--config", str(path)], lambda _config: planted_side_gold(7).sources())

    assert status == cli.EXIT_RUN_FAILED
    assert "already scored" in capsys.readouterr().err


def test_evaluate_with_a_missing_strength_run_exits_1_before_the_lake_is_read(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path, _ = _fixture_config_file(
        tmp_path, features=[*FEATURES, "duel_strength_difference"],
        strength={"experiment_location": str(tmp_path / "no-duel-runs"), "config_hash": "a" * 64})

    def never_read() -> Any:
        raise AssertionError("Gold was read")

    status = cli.main(["evaluate", "--config", str(path)],
                      lambda _config: hd.GoldSources(never_read, lambda: {"fact_map_outcome": "1"}))

    assert status == cli.EXIT_RUN_FAILED
    assert "strength history" in capsys.readouterr().err


def test_compare_prints_the_directory_and_refusals_exit_1(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path, config = _fixture_config_file(tmp_path)
    assert cli.main(["evaluate", "--config", str(path)], lambda _config: planted_side_gold(7).sources()) == 0
    capsys.readouterr()

    status = cli.main(["compare", "--config", str(path), "--baseline", config.config_hash,
                       "--candidate", config.config_hash])

    assert status == 0
    assert "directory=" in capsys.readouterr().out
    status = cli.main(["compare", "--config", str(path), "--baseline", config.config_hash, "--candidate", "f" * 64])
    assert status == cli.EXIT_RUN_FAILED
    assert "Comparison refused" in capsys.readouterr().err


def test_compare_needs_no_lake_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path, config = _fixture_config_file(tmp_path)
    assert cli.main(["evaluate", "--config", str(path)], lambda _config: planted_side_gold(7).sources()) == 0
    monkeypatch.setattr(cli, "process_environment", lambda: (_ for _ in ()).throw(AssertionError("environment read")))

    assert cli.main(["compare", "--config", str(path), "--baseline", config.config_hash,
                     "--candidate", config.config_hash]) == 0


# ------------------------------------------------------------------ lake wiring with a fake connection builder


class FakeLakeConnection:
    """Records the SQL it is given; answers the Delta log listing with fixed commit files."""

    def __init__(self, delta_logs: bool = True) -> None:
        self.statements: list[str] = []
        self.closed = False
        self._delta_logs = delta_logs
        self._rows: list[tuple[str]] = []

    def cursor(self) -> FakeLakeConnection:
        return self

    def execute(self, statement: str) -> FakeLakeConnection:
        self.statements.append(statement)
        listing = statement.startswith("SELECT file") and self._delta_logs
        self._rows = [(f"x/_delta_log/{n:020d}.json",) for n in (0, 1, 7)] if listing else []
        return self

    def fetchall(self) -> list[tuple[str]]:
        return self._rows

    def close(self) -> None:
        self.closed = True


class FakeConnect:
    def __init__(self, delta_logs: bool = True) -> None:
        self.delta_logs = delta_logs
        self.calls: list[tuple[LakeSettings, dict[str, Any]]] = []
        self.connections: list[FakeLakeConnection] = []

    def __call__(self, settings: LakeSettings, **kwargs: Any) -> FakeLakeConnection:
        self.calls.append((settings, kwargs))
        self.connections.append(FakeLakeConnection(self.delta_logs))
        return self.connections[-1]


def _lake_sources(config: ProjectionConfig, fake: FakeConnect) -> hd.GoldSources:
    return hd.lake_sources(config, LakeSettings.from_environment(LAKE_ENVIRONMENT), connect_lake=fake)


def test_the_gold_snapshot_lists_the_highest_delta_commit_of_each_table(tmp_path: Path) -> None:
    fake = FakeConnect()

    snapshot = _lake_sources(_config(tmp_path), fake).gold_snapshot()

    assert snapshot == {hd.SNAPSHOT_BUCKET_KEY: "test-lake-bucket", "fact_map_outcome": "7",
                        "fact_team_round": "7", "fact_player_round": "7"}
    options = fake.calls[0][1]
    assert options == {"extensions": hd.SNAPSHOT_EXTENSIONS, "threads": hd.LAKE_READ_THREADS,
                       "preflight_timeout_seconds": hd.LAKE_PREFLIGHT_SECONDS}
    listings = [s for s in fake.connections[0].statements if s.startswith("SELECT file")]
    assert sorted(listings) == sorted(
        f"SELECT file FROM glob('s3://test-lake-bucket/warehouse/gold_v2/{t}/_delta_log/*.json')"
        for t in hd.GOLD_TABLES)
    assert fake.connections[0].closed


def test_a_gold_table_without_a_delta_log_is_a_dataset_error(tmp_path: Path) -> None:
    fake = FakeConnect(delta_logs=False)

    with pytest.raises(hd.DatasetError, match=f"Gold table {hd.GOLD_TABLES[0]} has no Delta log under s3://"):
        _lake_sources(_config(tmp_path), fake).gold_snapshot()

    assert fake.connections[0].closed


def test_open_gold_exposes_each_table_over_the_contract_bucket_and_configured_prefix(tmp_path: Path) -> None:
    fake = FakeConnect()

    opened: Any = _lake_sources(_config(tmp_path), fake).open_gold()

    assert fake.calls[0][1]["extensions"] == hd.READ_EXTENSIONS
    assert opened.statements == [
        f"CREATE VIEW {t} AS SELECT * FROM delta_scan('s3://test-lake-bucket/warehouse/gold_v2/{t}')"
        for t in hd.GOLD_TABLES]


def test_an_unusable_gold_prefix_is_a_dataset_error(tmp_path: Path) -> None:
    payload = valid_payload(str(tmp_path))
    payload["data"]["gold_prefix"] = "gold v2"
    config = load_config_from_mapping(payload)

    with pytest.raises(hd.DatasetError, match="data.gold_prefix"):
        _lake_sources(config, FakeConnect())


@pytest.mark.parametrize("variable", REQUIRED_VARS)
def test_a_missing_lake_variable_fails_naming_it_and_no_value(tmp_path: Path, variable: str) -> None:
    environment = {k: v for k, v in LAKE_ENVIRONMENT.items() if k != variable}

    with pytest.raises(hd.DatasetError) as raised:
        hd.sources_from_environment(_config(tmp_path), environment)

    assert variable in str(raised.value)
    assert not any(secret in str(raised.value) for secret in LAKE_ENVIRONMENT.values())


def test_an_http_endpoint_is_refused(tmp_path: Path) -> None:
    with pytest.raises(hd.DatasetError) as raised:
        hd.sources_from_environment(_config(tmp_path), {**LAKE_ENVIRONMENT, "OVH_S3_ENDPOINT_URL": "http://h:9000"})

    assert "test-secret-value-never-shown" not in str(raised.value)


def test_the_sources_are_built_without_opening_a_connection(tmp_path: Path) -> None:
    sources = hd.sources_from_environment(_config(tmp_path), LAKE_ENVIRONMENT)

    assert isinstance(sources, hd.GoldSources)


# ------------------------------------------------------------------ the environment is read in one place


def _environment_references(path: Path) -> list[tuple[int, str]]:
    """Every line of ``path`` that touches the process environment, as ``(line, enclosing function)``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: list[tuple[int, str]] = []

    def visit(node: ast.AST, function: str) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "os" \
                and node.attr in {"environ", "getenv", "putenv", "environb", "unsetenv"}:
            found.append((node.lineno, function))
        if isinstance(node, ast.ImportFrom) and node.module == "os":
            found.append((node.lineno, function))
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.startswith("OVH_S3_"):
            found.append((node.lineno, function))
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(tree, "<module>")
    return found


def test_no_environment_read_remains_outside_the_one_command_line_boundary() -> None:
    references = {path.name: _environment_references(path) for path in sorted(PACKAGE.glob("*.py"))}

    assert {name: found for name, found in references.items() if found and name != "__main__.py"} == {}
    assert [function for _, function in references["__main__.py"]] == ["process_environment"]


def test_importing_the_command_line_reads_no_environment() -> None:
    clean = {k: v for k, v in os.environ.items() if not k.startswith(("OVH_", "PLATFORM_PG_"))}
    clean["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)

    done = subprocess.run([sys.executable, "-c", "import map_round_projection.__main__"], cwd=ML_ROOT, env=clean,
                          capture_output=True, text=True, timeout=120)

    assert done.returncode == 0, done.stderr
