"""Hardening tests for the RunOptions shim.

MINOR-A (single-source defaults / drift guard): the individual-kwarg signature defaults of
``DuckDBBaseEntityPipeline.__init__`` are passed explicitly into the ``RunOptions`` constructor, so
they shadow the dataclass field defaults. This file asserts, via ``inspect.signature``, that every
individual-kwarg default equals the corresponding dataclass field default.

MINOR-B (reject object+kwarg mix): passing BOTH ``run_options=`` AND an individual kwarg whose value
differs from that kwarg's own default raises ``ValueError``. Passing the object alone, individual
kwargs alone, or the object together with kwargs left at their defaults keeps working.

The WriteContext half of this shim went away with the Spark entry points.
"""

from __future__ import annotations

import inspect
from dataclasses import fields as dataclass_fields
from pathlib import Path

import duckdb
import pytest
from fake_lake_settings import fake_lake_settings

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_base_pipeline import DuckDBBaseEntityPipeline
from silver.pipeline.run_options import RunOptions

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def _local_config():
    return load_config(str(PIPELINE_DIR / "config_local.yaml"))


# ---------------------------------------------------------------------------
# MINOR-A: individual-kwarg signature defaults must mirror the dataclass
# field defaults at all three normalization sites.
# ---------------------------------------------------------------------------

def test_duckdb_base_pipeline_init_defaults_mirror_run_options():
    sig = inspect.signature(DuckDBBaseEntityPipeline.__init__)
    for f in dataclass_fields(RunOptions):
        assert f.name in sig.parameters, (
            f"DuckDBBaseEntityPipeline.__init__ is missing param {f.name!r} "
            "present on RunOptions"
        )
        actual_default = sig.parameters[f.name].default
        assert actual_default == f.default, (
            f"DuckDBBaseEntityPipeline.__init__ signature default for "
            f"{f.name!r} ({actual_default!r}) has drifted from the "
            f"RunOptions field default ({f.default!r})"
        )


# ---------------------------------------------------------------------------
# MINOR-B: DuckDBBaseEntityPipeline.__init__ -- reject run_options= plus a
# non-default individual kwarg; allow every other combination.
# ---------------------------------------------------------------------------

def test_init_rejects_run_options_plus_non_default_kwarg():
    config = _local_config()
    con = duckdb.connect(":memory:")
    with pytest.raises(ValueError, match="run_options"):
        DuckDBBaseEntityPipeline(
            con,
            config,
            "kill_events",
            run_options=RunOptions(),
            lake_settings=fake_lake_settings(),
        )


def test_init_allows_run_options_plus_default_valued_kwarg():
    config = _local_config()
    con = duckdb.connect(":memory:")
    # lake_settings explicitly passed but equal to its own default (None) -- harmless.
    pipeline = DuckDBBaseEntityPipeline(
        con,
        config,
        "kill_events",
        run_options=RunOptions(match_date_start="2026-04-11"),
        lake_settings=None,
    )
    assert pipeline.run_options.match_date_start == "2026-04-11"


def test_init_allows_run_options_alone():
    config = _local_config()
    con = duckdb.connect(":memory:")
    options = RunOptions(match_date_start="2026-04-11", match_date_end="2026-04-12")
    pipeline = DuckDBBaseEntityPipeline(con, config, "kill_events", run_options=options)
    assert pipeline.run_options is options
    assert pipeline._match_date_start == "2026-04-11"
    assert pipeline._match_date_end == "2026-04-12"


def test_init_allows_individual_kwargs_alone():
    config = _local_config()
    con = duckdb.connect(":memory:")
    pipeline = DuckDBBaseEntityPipeline(
        con,
        config,
        "kill_events",
        match_date_start="2026-04-11",
        match_date_end="2026-04-12",
    )
    assert pipeline._match_date_start == "2026-04-11"
    assert pipeline._match_date_end == "2026-04-12"


def test_init_object_alone_and_kwargs_alone_produce_identical_result():
    """Regression check: the object-only path and the kwargs-only path must
    resolve to the same effective RunOptions/attributes."""
    config = _local_config()
    con_a = duckdb.connect(":memory:")
    con_b = duckdb.connect(":memory:")
    settings = fake_lake_settings(OVH_S3_BUCKET="custom-bucket")
    kwargs = dict(
        lake_settings=settings,
        match_date_start="2026-04-11",
        match_date_end="2026-04-12",
        steam_id_authority_source="economy_events",
        steam_id_authority_layer="silver",
    )
    pipeline_kwargs = DuckDBBaseEntityPipeline(con_a, config, "kill_events", **kwargs)
    pipeline_object = DuckDBBaseEntityPipeline(
        con_b, config, "kill_events", run_options=RunOptions(**kwargs)
    )
    assert pipeline_kwargs.run_options == pipeline_object.run_options
    assert (
        pipeline_kwargs._lake_settings
        is pipeline_object._lake_settings
        is settings
    )
    assert (
        pipeline_kwargs._steam_id_authority_source
        == pipeline_object._steam_id_authority_source
        == "economy_events"
    )
    assert (
        pipeline_kwargs._steam_id_authority_layer
        == pipeline_object._steam_id_authority_layer
        == "silver"
    )
