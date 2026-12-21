"""Gold reads silver through one configurable silver path.

The location of every silver source is defined once (the ``silver_path`` meta
of ``models/sources/silver.yml``: the contract bucket ``OVH_S3_BUCKET``, which
has no default, and the optional ``SILVER_PREFIX``) and mirrored by
``gold_pipeline.duckdb_paths``. These tests render paths only: ``dbt parse``
runs offline and opens no connection, and the expected locations are written
out here (``s3://<bucket>/silver/<table>``), not computed by the code under
test.
"""

from __future__ import annotations

import re
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gold_pipeline import duckdb_paths  # noqa: E402

# The silver tables gold declares as dbt sources (spec: models/sources/silver.yml;
# previously one hard-coded delta_scan per table).
SILVER_TABLES = [
    "match_metadata",
    "round_events",
    "freeze_events",
    "kill_events",
    "damage_events",
    "flash_events",
    "economy_events",
    "team_states",
    "player_states",
    "event_index",
    "player_event_states",
    "team_event_states",
    "event_state_availability",
    "grenade_events",
    "weapon_fire_events",
    "bomb_pickup_drop_events",
    "bomb_plant_events",
    "bomb_defuses",
    "dq_rejected_maps",
]

# The shared object-storage contract (docs/development.md#configuration-and-secrets); fake values.
CONTRACT_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "contract-bucket",
    "OVH_S3_REGION": "waw",
}
SILVER_ENV_NAMES = (*CONTRACT_ENV, "SILVER_PREFIX")
DEFAULT_ENV: dict[str, str] = {}
SCRATCH_ENV = {"OVH_S3_BUCKET": "scratch-bucket", "SILVER_PREFIX": "scratch/silver_copy"}
SLASHED_ENV = {"SILVER_PREFIX": "/silver_x/"}


def _set_env(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> None:
    """The contract with ``env`` applied on top; nothing else of the silver location is set."""
    for var in SILVER_ENV_NAMES:
        monkeypatch.delenv(var, raising=False)
    for key, value in {**CONTRACT_ENV, **env}.items():
        monkeypatch.setenv(key, value)


def _parse_silver_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env: dict[str, str]
):
    """Run an offline ``dbt parse``; return (manifest, rendered silver scans).

    A rendered scan is what dbt-duckdb puts into compiled SQL for a silver
    source (``DuckDBRelation.render``).
    """
    from dbt.adapters.duckdb.relation import DuckDBRelation
    from dbt.cli.main import dbtRunner

    profiles_dir = tmp_path / "profiles"
    profiles_dir.mkdir()
    shutil.copy(REPO_ROOT / "profiles.yml.example", profiles_dir / "profiles.yml")
    _set_env(monkeypatch, env)
    monkeypatch.setenv("DBT_TARGET", "duckdb")
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(tmp_path / "unused.duckdb"))

    result = dbtRunner().invoke(
        [
            "parse",
            "--quiet",
            "--project-dir", str(REPO_ROOT),
            "--profiles-dir", str(profiles_dir),
            "--target", "duckdb",
            "--target-path", str(tmp_path / "target"),
        ]
    )
    assert result.success, result.exception
    manifest = result.result
    rendered = {
        node.name: DuckDBRelation.create_from(SimpleNamespace(quoting={}), node).render()
        for node in manifest.sources.values()
        if node.source_name == "silver"
    }
    return manifest, rendered


@pytest.fixture(scope="module")
def default_parse(tmp_path_factory: pytest.TempPathFactory):
    with pytest.MonkeyPatch.context() as mp:
        return _parse_silver_sources(tmp_path_factory.mktemp("default"), mp, DEFAULT_ENV)


@pytest.fixture(scope="module")
def scratch_parse(tmp_path_factory: pytest.TempPathFactory):
    with pytest.MonkeyPatch.context() as mp:
        return _parse_silver_sources(tmp_path_factory.mktemp("scratch"), mp, SCRATCH_ENV)


@pytest.fixture(scope="module")
def slashed_parse(tmp_path_factory: pytest.TempPathFactory):
    with pytest.MonkeyPatch.context() as mp:
        return _parse_silver_sources(tmp_path_factory.mktemp("slashed"), mp, SLASHED_ENV)


def test_default_silver_scans_are_the_contract_bucket_and_the_silver_prefix(default_parse) -> None:
    _, rendered = default_parse
    assert rendered == {
        table: f"delta_scan('s3://contract-bucket/silver/{table}')" for table in SILVER_TABLES
    }


def test_scratch_silver_path_reaches_every_silver_source(scratch_parse) -> None:
    _, rendered = scratch_parse
    assert rendered == {
        table: f"delta_scan('s3://scratch-bucket/scratch/silver_copy/{table}')"
        for table in SILVER_TABLES
    }


def test_slashes_around_the_prefix_are_trimmed(slashed_parse) -> None:
    _, rendered = slashed_parse
    assert rendered["kill_events"] == "delta_scan('s3://contract-bucket/silver_x/kill_events')"


def test_rejected_maps_exclusion_reads_the_silver_source(scratch_parse) -> None:
    # gold_rejected_maps_cte() reads the gold_rejected_maps_keys relation, which
    # reads the dq_rejected_maps source (and round_events for map_incomplete), so
    # the prefix override asserted above reaches the macro too.
    manifest, rendered = scratch_parse
    keys = manifest.nodes["model.gold_layer.gold_rejected_maps_keys"]
    assert set(keys.depends_on.nodes) == {
        "source.gold_layer.silver.dq_rejected_maps",
        "source.gold_layer.silver.round_events",
    }
    assert rendered["dq_rejected_maps"] == (
        "delta_scan('s3://scratch-bucket/scratch/silver_copy/dq_rejected_maps')"
    )


def test_gold_v2_rejected_map_keys_read_the_silver_window_and_feed_the_round_spine(scratch_parse) -> None:
    # The gold_v2 chain excludes rejected maps through int_rejected_map_keys (window-scoped). It reads
    # the same two silver tables as the legacy key model, as the window slice the run prefetched
    # (silver_window), so it scans no lake table; int_round_base anti-joins it and no gold_v2 model
    # depends on the legacy one.
    manifest, _ = scratch_parse
    keys = manifest.nodes["model.gold_layer.int_rejected_map_keys"]
    assert set(keys.depends_on.nodes) == {
        "source.gold_layer.silver_window.dq_rejected_maps",
        "source.gold_layer.silver_window.round_events",
    }
    round_base = manifest.nodes["model.gold_layer.int_round_base"]
    assert "model.gold_layer.int_rejected_map_keys" in round_base.depends_on.nodes
    legacy = "model.gold_layer.gold_rejected_maps_keys"
    gold_v2_depending_on_legacy = sorted(
        node.name
        for node in manifest.nodes.values()
        if node.resource_type.value in ("model", "test")
        and "gold_v2" in node.tags
        and legacy in node.depends_on.nodes
    )
    assert gold_v2_depending_on_legacy == []


def test_no_gold_v2_model_or_test_depends_on_a_silver_lake_source(scratch_parse) -> None:
    # Every silver read of the gold_v2 chain goes through the prefetched silver_window source: a
    # node that depends on a ``silver`` source scans the lake (all of the table, or a table's
    # history) in every window. The legacy layer (tag gold, not gold_v2) keeps its reads.
    manifest, _ = scratch_parse
    silver_sources = {
        unique_id for unique_id, source in manifest.sources.items() if source.source_name == "silver"
    }
    assert silver_sources, "the silver source is no longer in the manifest"
    reading_the_lake = sorted(
        node.name
        for node in manifest.nodes.values()
        if node.resource_type.value in ("model", "test")
        and "gold_v2" in node.tags
        and silver_sources & set(node.depends_on.nodes)
    )
    assert reading_the_lake == []


def test_python_helper_resolves_the_same_location_as_the_dbt_sources(
    default_parse, scratch_parse, slashed_parse, monkeypatch: pytest.MonkeyPatch
) -> None:
    for env, (_, rendered) in (
        (DEFAULT_ENV, default_parse),
        (SCRATCH_ENV, scratch_parse),
        (SLASHED_ENV, slashed_parse),
    ):
        _set_env(monkeypatch, env)
        for table in SILVER_TABLES:
            assert rendered[table] == f"delta_scan('{duckdb_paths.silver_delta_path(table)}')"


def test_python_helper_defaults_and_override(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch, DEFAULT_ENV)
    assert duckdb_paths.silver_prefix() == "silver"
    assert (
        duckdb_paths.silver_delta_path("kill_events")
        == "s3://contract-bucket/silver/kill_events"
    )
    monkeypatch.setenv("OVH_S3_BUCKET", "scratch-bucket")
    monkeypatch.setenv("SILVER_PREFIX", "/scratch/silver_copy/")
    assert duckdb_paths.silver_prefix() == "scratch/silver_copy"
    assert (
        duckdb_paths.silver_delta_path("kill_events")
        == "s3://scratch-bucket/scratch/silver_copy/kill_events"
    )
    assert (
        duckdb_paths.silver_delta_path("kill_events", bucket="b", prefix="p")
        == "s3://b/p/kill_events"
    )


def test_silver_bucket_has_no_default_and_ignores_the_gold_v2_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # gold_v2 may write to another bucket (GOLD_V2_BUCKET); silver is always read
    # from the contract bucket.
    _set_env(monkeypatch, DEFAULT_ENV)
    monkeypatch.setenv("GOLD_V2_BUCKET", "gold-only-bucket")
    assert duckdb_paths.silver_bucket() == "contract-bucket"
    monkeypatch.delenv("OVH_S3_BUCKET")
    with pytest.raises(Exception, match="OVH_S3_BUCKET"):
        duckdb_paths.silver_bucket()


def test_no_gold_code_hard_codes_a_silver_path_segment() -> None:
    # Review focus: a silver location written as a literal would ignore the
    # override. Scans the dbt project and the gold pipeline code; tests and
    # docs describe the layout and may spell it out. Comment lines are skipped.
    literal = re.compile(r"s3a?://[^\s'\"`)]*/silver/")
    comment_starts = ("#", "--", "{#")
    files = [
        path
        for root in ("models", "macros", "analyses", "scripts", "gold_pipeline", "seeds")
        for path in (REPO_ROOT / root).rglob("*")
        if path.suffix in {".sql", ".py", ".yml", ".yaml", ".sh"}
    ]
    files += [
        REPO_ROOT / name
        for name in ("dbt_project.yml", "profiles.yml.example", "run_gold.sh")
        if (REPO_ROOT / name).exists()
    ]
    offenders = [
        f"{path.relative_to(REPO_ROOT)}:{number}: {line.strip()}"
        for path in files
        for number, line in enumerate(
            path.read_text(encoding="utf-8", errors="replace").splitlines(), 1
        )
        if literal.search(line) and not line.lstrip().startswith(comment_starts)
    ]
    assert offenders == []
