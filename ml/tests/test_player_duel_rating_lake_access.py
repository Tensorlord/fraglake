"""Where the duel rating gets its prices and its lake: ``weapon_prices`` and ``lake_access``.

Expectations come from the verified price table and from the OVH_S3_* contract, written
down here independently of the code under test.  The lake is never reached: connections are fakes.
"""
from __future__ import annotations

import ast
import os
import subprocess
import sys
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest
from cs_platform_common import weapon_prices
from cs_platform_common.lake_access import REQUIRED_VARS, LakeSettings

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import __main__ as cli  # noqa: E402
from player_duel_rating.config import DuelRatingConfig  # noqa: E402
from test_player_duel_rating_extraction import (  # noqa: E402
    DEFAULT_RANKINGS, Silver, _config, _extract, _with_output)

PACKAGE = ML_ROOT / "player_duel_rating"

# The gun prices the duel module used before it took them from weapon_prices (lower-case silver names).
PRICES_BEFORE = {
    "glock-18": 200, "usp-s": 200, "p2000": 200, "dual berettas": 300, "p250": 300, "tec-9": 500,
    "five-seven": 500, "cz75 auto": 500, "r8 revolver": 600, "desert eagle": 700,
    "mac-10": 1050, "mp9": 1250, "mp7": 1500, "mp5-sd": 1500, "ump-45": 1200, "pp-bizon": 1400, "p90": 2350,
    "nova": 1050, "sawed-off": 1100, "mag-7": 1300, "xm1014": 2000, "negev": 1700, "m249": 5200,
    "ssg 08": 1700, "galil ar": 1800, "famas": 2050, "ak-47": 2700, "m4a1": 2900, "m4a4": 3100,
    "sg 553": 3000, "aug": 3300, "awp": 4750, "g3sg1": 5000, "scar-20": 5000, "zeus x27": 200,
}
# Verified prices that differ from the old copy (research, section 5): name -> price now.
PRICE_CORRECTIONS = {"m4a4": 2900, "famas": 1950, "mp7": 1400, "mp5-sd": 1400, "pp-bizon": 1300}

LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "test-access-key-id",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret-value-never-shown",
    "OVH_S3_BUCKET": "test-lake-bucket",
    "OVH_S3_REGION": "waw",
    "PLATFORM_PG_USER": "reader",
    "PLATFORM_PG_PASSWORD": "rankings-password-never-shown",
}


@pytest.fixture
def config(tmp_path: Path) -> DuelRatingConfig:
    return _with_output(_config(), tmp_path)


# ------------------------------------------------------------------ prices


def test_gun_prices_are_the_verified_table_with_exactly_the_five_corrections() -> None:
    prices = de.gun_prices()

    assert prices == {**PRICES_BEFORE, **PRICE_CORRECTIONS}
    assert {name for name in prices if prices[name] != PRICES_BEFORE[name]} == set(PRICE_CORRECTIONS)


def test_the_duel_module_holds_no_price_table_of_its_own() -> None:
    assert not hasattr(de, "WEAPON_PRICES")
    for name, price in de.gun_prices().items():
        assert price == weapon_prices.price_of(name)  # lookup is case-insensitive


def test_equipment_difference_uses_the_verified_prices_and_still_ignores_non_guns(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.kill(2, 10100, 101, 201, "M4A4", inventory={"Glock-18": 1, "Kevlar + Helmet": 1})
    silver.kill(2, 10200, 102, 202, "AK-47", inventory={"FAMAS": 1, "HE Grenade": 1})
    silver.kill(2, 10300, 103, 203, "Glock-18", inventory={"MP7": 1, "Knife": 1})
    silver.kill(2, 10400, 104, 204, "MP5-SD", inventory={"PP-Bizon": 1, "Defuse Kit": 1})

    result = _extract(silver, config)

    # (killer weapon - victim's best gun) / 1000; armour, grenades, defuse kit and knife count 0
    assert result.duels.column("equipment_difference").to_pylist() == pytest.approx(
        [(2900 - 200) / 1000, (2700 - 1950) / 1000, (200 - 1400) / 1000, (1400 - 1300) / 1000])


# ------------------------------------------------------------------ configuration hash and cache key


def test_extraction_settings_name_neither_endpoint_nor_bucket_and_pin_the_prices(config: DuelRatingConfig) -> None:
    settings = de.extraction_settings(config)

    assert settings["rules_version"] == 6
    assert settings["weapon_prices"] == de.gun_prices()
    assert set(settings["data"]) == {"silver_prefix", "excluded_weapons", "window_start", "window_end",
                                     "post_round_kills", "team_rankings"}
    assert set(settings["data"]["team_rankings"]) == {"database", "schema", "table"}


def test_a_price_correction_changes_the_extraction_hash(config: DuelRatingConfig,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    before = de.extraction_hash(config)
    real_price_of = de.price_of
    monkeypatch.setattr(de, "price_of", lambda name: 2800 if name == "M4A4" else real_price_of(name))

    assert de.extraction_hash(config) != before


def test_the_run_hash_is_a_function_of_the_remaining_configuration_only(config: DuelRatingConfig) -> None:
    payload = deepcopy(config.to_dict())
    assert "endpoint" not in payload["data"] and "bucket" not in payload["data"]

    from player_duel_rating.config import load_config_from_mapping
    assert load_config_from_mapping(payload).config_hash == config.config_hash
    payload["data"]["silver_prefix"] = "other-silver"
    assert load_config_from_mapping(payload).config_hash != config.config_hash


def _with_bucket(bucket: str, silver: Silver, forbidden: bool) -> de.DuelSources:
    def open_silver() -> Any:
        raise AssertionError("silver was read")

    return de.DuelSources(open_silver if forbidden else silver.connection,
                          lambda: {de.SNAPSHOT_BUCKET_KEY: bucket, **{t: "1" for t in de.SILVER_TABLES}},
                          lambda: DEFAULT_RANKINGS)


def test_the_bucket_is_part_of_the_cache_key_through_the_snapshot(config: DuelRatingConfig) -> None:
    silver = Silver()
    silver.valid_round()
    first = de.extract_duels(config, _with_bucket("bucket-a", silver, forbidden=False))

    again = de.extract_duels(config, _with_bucket("bucket-a", silver, forbidden=True))
    assert again.from_cache and again.snapshot_id == first.snapshot_id

    with pytest.raises(AssertionError, match="silver was read"):
        de.extract_duels(config, _with_bucket("bucket-b", silver, forbidden=True))


# ------------------------------------------------------------------ lake_sources with a fake connection builder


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


def _lake_sources(config: DuelRatingConfig, fake: FakeConnect) -> de.DuelSources:
    lake = LakeSettings.from_environment(LAKE_ENVIRONMENT)
    return de.lake_sources(config, lake, de.DatabaseCredentials("reader", "pw"), connect_lake=fake)


def test_the_silver_snapshot_lists_the_delta_logs_of_the_contract_bucket(config: DuelRatingConfig) -> None:
    fake = FakeConnect()

    snapshot = _lake_sources(config, fake).silver_snapshot()

    assert snapshot == {de.SNAPSHOT_BUCKET_KEY: "test-lake-bucket", **{t: "7" for t in de.SILVER_TABLES}}
    settings, options = fake.calls[0]
    assert settings.bucket == "test-lake-bucket" and settings.endpoint_url == "https://s3.waw.io.cloud.ovh.net"
    assert options == {"extensions": de.SNAPSHOT_EXTENSIONS, "threads": de.LAKE_READ_THREADS,
                       "preflight_timeout_seconds": de.LAKE_PREFLIGHT_SECONDS}
    listings = [s for s in fake.connections[0].statements if s.startswith("SELECT file")]
    assert sorted(listings) == sorted(
        f"SELECT file FROM glob('s3://test-lake-bucket/silver/{t}/_delta_log/*.json')" for t in de.SILVER_TABLES)
    assert fake.connections[0].closed


def test_a_silver_table_without_a_delta_log_is_an_extraction_error(config: DuelRatingConfig) -> None:
    fake = FakeConnect(delta_logs=False)

    with pytest.raises(de.ExtractionError, match=f"silver table {de.SILVER_TABLES[0]} has no Delta log under s3://"):
        _lake_sources(config, fake).silver_snapshot()

    assert fake.connections[0].closed


def test_open_silver_exposes_each_table_over_the_contract_bucket(config: DuelRatingConfig) -> None:
    fake = FakeConnect()

    opened: Any = _lake_sources(config, fake).open_silver()

    assert opened is fake.connections[0]
    assert fake.calls[0][1]["extensions"] == de.READ_EXTENSIONS
    assert opened.statements == [
        f"CREATE VIEW {t} AS SELECT * FROM delta_scan('s3://test-lake-bucket/silver/{t}')" for t in de.SILVER_TABLES]


def test_an_unusable_silver_prefix_is_an_extraction_error(config: DuelRatingConfig) -> None:
    payload = deepcopy(config.to_dict())
    payload["data"]["silver_prefix"] = "silver data"
    from player_duel_rating.config import load_config_from_mapping

    with pytest.raises(de.ExtractionError, match="data.silver_prefix"):
        _lake_sources(load_config_from_mapping(payload), FakeConnect())


# ------------------------------------------------------------------ environment: injected, never implicit


def test_production_sources_take_the_lake_from_the_injected_environment(config: DuelRatingConfig) -> None:
    sources = cli.production_sources(config, LAKE_ENVIRONMENT)

    assert isinstance(sources, de.DuelSources)  # built without opening any connection


@pytest.mark.parametrize("variable", REQUIRED_VARS)
def test_a_missing_lake_variable_fails_naming_it_and_no_value(config: DuelRatingConfig, variable: str) -> None:
    environment = {k: v for k, v in LAKE_ENVIRONMENT.items() if k != variable}

    with pytest.raises(de.ExtractionError) as raised:
        cli.production_sources(config, environment)

    message = str(raised.value)
    assert variable in message
    assert not any(secret in message for secret in LAKE_ENVIRONMENT.values())


def test_an_http_endpoint_is_refused(config: DuelRatingConfig) -> None:
    with pytest.raises(de.ExtractionError) as raised:
        cli.production_sources(config, {**LAKE_ENVIRONMENT, "OVH_S3_ENDPOINT_URL": "http://127.0.0.1:9000"})

    assert "test-secret-value-never-shown" not in str(raised.value)


def test_missing_rankings_credentials_fail_without_a_fallback(config: DuelRatingConfig) -> None:
    with pytest.raises(de.ExtractionError, match="PLATFORM_PG_PASSWORD"):
        cli.production_sources(config, {k: v for k, v in LAKE_ENVIRONMENT.items() if k != "PLATFORM_PG_PASSWORD"})
    assert "rankings-password-never-shown" not in repr(de.database_credentials_from_environment(LAKE_ENVIRONMENT))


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


def test_no_environment_read_remains_outside_lake_access_and_the_one_command_line_boundary() -> None:
    references = {path.name: _environment_references(path) for path in sorted(PACKAGE.glob("*.py"))}

    # The lake variables are read by cs_platform_common.lake_access only: no module here names them or `os.environ`,
    # except the command line, whose single `process_environment()` hands the mapping to `from_environment` and to the
    # rankings credential reader (PLATFORM_PG_*; that contract is not the lake's).
    assert {name: found for name, found in references.items() if found and name != "__main__.py"} == {}
    assert [function for _, function in references["__main__.py"]] == ["process_environment"]


def test_importing_the_command_line_reads_no_environment_and_builds_no_settings() -> None:
    clean = {k: v for k, v in os.environ.items() if not k.startswith(("OVH_", "PLATFORM_PG_"))}
    clean["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)

    done = subprocess.run([sys.executable, "-c", "import player_duel_rating.__main__"], cwd=ML_ROOT, env=clean,
                          capture_output=True, text=True, timeout=120)

    assert done.returncode == 0, done.stderr


def test_the_lake_credential_code_of_the_module_is_gone() -> None:
    for name in ("LakeCredentials", "lake_credentials_from_environment", "_lake_connection", "WEAPON_PRICES",
                 "LAKE_ACCESS_KEY_VARIABLE", "LAKE_SECRET_KEY_VARIABLE", "LAKE_REGION_VARIABLE"):
        assert not hasattr(de, name), name
