"""The commands of a run inside its container, with the environment each one receives.

Every write location is set here, from the validated spec, on top of whatever the secret files and
the image put into the environment. The commands themselves are the existing ones:
``run_silver_window.sh``, ``rebuild_gold_v2_dbt_weekly.py`` and ``silver.groundtruth_replay``.

A ``silver-gold`` run builds silver and then gold window by window. Its silver step keeps the window
it wrote on local disk too, and its gold step reads silver from there instead of the lake.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from lake_runs import targets
from lake_runs.layout import ContainerLayout
from lake_runs.spec import GOLD_KINDS, RunSpec

BUCKET_VARIABLE = "OVH_S3_BUCKET"
# Set per step; an inherited value never reaches a silver command.
_SILVER_STEP_VARIABLES = (
    "SILVER_SELECT_MODE",
    "SILVER_OUTPUT_PREFIX",
    "SILVER_CONFIG_FILE",
    "SILVER_WINDOW_COPY_DIRECTORY",
    "MATCH_DATE_FROM",
    "MATCH_DATE_TO",
)
# Variables that move a gold_v2 write elsewhere or change a table schema.
_REFUSED_GOLD_VARIABLES = ("GOLD_V2_BUCKET", "GOLD_SCHEMA_EVOLUTION")
_REFUSED_GOLD_SUFFIX = "_DELTA_PATH"
_REPLAY_EXIT_MEANINGS = {
    1: (
        "a replay gate failed if report/groundtruth_replay.txt exists, "
        "otherwise the replay crashed (see the step log)"
    ),
    2: "replay configuration or source error",
}


class StepError(RuntimeError):
    """The run cannot be executed safely in this environment."""


@dataclass(frozen=True)
class Step:
    name: str
    argv: list[str]
    env: dict[str, str]
    cwd: Path
    exit_meanings: dict[int, str] = field(default_factory=dict)
    # Directories removed once the step ended, however it ended.
    discards: tuple[Path, ...] = ()


def plan(spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]) -> list[Step]:
    """The steps of the run. Pure: nothing is created or started."""
    planners = {
        "silver": _silver_steps,
        "select": _select_steps,
        "gold": _gold_steps,
        "silver-gold": _silver_gold_steps,
        "replay": _replay_steps,
    }
    return planners[spec.kind](spec, layout, environ)


def prepare(spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]) -> None:
    """Create the directories and generated files the planned steps expect."""
    (layout.work_dir / "spill").mkdir(parents=True, exist_ok=True)
    layout.temporary_dir.mkdir(parents=True, exist_ok=True)
    _link_extensions(layout, Path(environ["HOME"]))
    if spec.kind in GOLD_KINDS:
        _prepare_gold_project(spec, layout)
    if spec.kind == "replay":
        _write_replay_config(spec, layout)


def _link_extensions(layout: ContainerLayout, home: Path) -> None:
    """DuckDB looks under ``$HOME``, a tmpfs, so its persistent secret files stay in memory."""
    link = home / ".duckdb" / "extensions"
    if layout.baked_extensions_dir.is_dir() and not link.exists():
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(layout.baked_extensions_dir, target_is_directory=True)


def _silver_environment(
    spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str], prefix: str
) -> dict:
    bucket = environ.get(BUCKET_VARIABLE, "").strip()
    if not bucket:
        raise StepError(f"{BUCKET_VARIABLE} is required")
    env = {name: value for name, value in environ.items() if name not in _SILVER_STEP_VARIABLES}
    env.update(
        {
            "SILVER_OUTPUT_PREFIX": f"s3a://{bucket}/{prefix}",
            # The secret files are already in the environment. Sourcing them again inside
            # run_silver_window.sh could override the output prefix, so it finds none.
            "CS_SECRETS_DIR": str(layout.temporary_dir / "secrets-already-loaded"),
            "DUCKDB_THREADS": str(spec.duckdb_threads),
            "DUCKDB_MEMORY_LIMIT": spec.duckdb_memory_limit,
            "DUCKDB_TEMP_DIRECTORY": str(layout.work_dir / "spill"),
            "CS_IDENTITY_PACKAGE_PATH": str(layout.pipeline_dir),
            "PYTHONPATH": str(layout.common_dir),
        }
    )
    return env


def _silver_window_step(name: str, layout: ContainerLayout, env: dict) -> Step:
    argv = ["bash", str(layout.silver_dir / "docker" / "run_silver_window.sh")]
    return Step(name, argv, env, layout.silver_dir)


def _silver_steps(spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]) -> list[Step]:
    base = _silver_environment(spec, layout, environ, spec.write_prefix)
    return [
        _silver_window_step(
            f"{start}_{end}", layout, {**base, "MATCH_DATE_FROM": start, "MATCH_DATE_TO": end}
        )
        for start, end in spec.windows
    ]


def _select_steps(spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]) -> list[Step]:
    env = _silver_environment(
        spec, layout, environ, targets.silver_source_prefix(spec.silver_source)
    )
    env["SILVER_SELECT_MODE"] = spec.select_mode
    if spec.windows:
        env["MATCH_DATE_FROM"], env["MATCH_DATE_TO"] = spec.windows[0]
    return [_silver_window_step(f"select_{spec.select_mode}", layout, env)]


def _gold_project(layout: ContainerLayout) -> Path:
    return layout.temporary_dir / "gold"


def _gold_environment(
    spec: RunSpec,
    layout: ContainerLayout,
    environ: Mapping[str, str],
    *,
    silver_prefix: str,
    gold_prefix: str,
    duckdb_memory_limit: str,
) -> dict:
    refused = sorted(
        name
        for name in environ
        if name in _REFUSED_GOLD_VARIABLES or name.endswith(_REFUSED_GOLD_SUFFIX)
    )
    if refused:
        raise StepError(
            f"refusing the gold run: {', '.join(refused)} would redirect or reshape a Delta write; "
            "remove it from the secret files and the image"
        )
    project = _gold_project(layout)
    env = dict(environ)
    env.update(
        {
            "SILVER_PREFIX": silver_prefix,
            "GOLD_V2_PREFIX": gold_prefix,
            "GOLD_PREFIX": targets.legacy_gold_prefix(spec.scratch),
            "PYTHONPATH": os.pathsep.join([str(project), str(layout.common_dir)]),
            "DBT_PROFILES_DIR": str(project),
            "DBT_TARGET": "duckdb",
            "DBT_THREADS": str(spec.dbt_threads),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            # dbt's logs and compiled artifacts can quote the S3 secret DDL: tmpfs only.
            "DBT_TARGET_PATH": str(layout.temporary_dir / "dbt-target"),
            "DBT_LOG_PATH": str(layout.temporary_dir / "dbt-logs"),
            "DBT_DUCKDB_PATH": str(layout.work_dir / "gold_dbt.duckdb"),
            "DUCKDB_MEMORY_LIMIT": duckdb_memory_limit,
            "DUCKDB_TEMP_DIR": str(layout.work_dir / "spill"),
            # A native crash of a dbt process leaves a Python traceback in the step log.
            "PYTHONFAULTHANDLER": "1",
        }
    )
    return env


def _gold_argv(spec: RunSpec, start: str, end: str) -> list[str]:
    argv = ["python3", "scripts/rebuild_gold_v2_dbt_weekly.py", "--start", start, "--end", end]
    if spec.gold_tests:
        argv.append("--test-each-window")
    return argv


def _gold_steps(spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]) -> list[Step]:
    env = _gold_environment(
        spec,
        layout,
        environ,
        silver_prefix=targets.silver_source_prefix(spec.silver_source),
        gold_prefix=spec.write_prefix,
        duckdb_memory_limit=spec.duckdb_memory_limit,
    )
    return [
        Step(f"{start}_{end}", _gold_argv(spec, start, end), env, _gold_project(layout))
        for start, end in spec.windows
    ]


def _silver_gold_steps(
    spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]
) -> list[Step]:
    """Silver then gold of each window; gold reads the copy the silver step kept of its window."""
    silver = _silver_environment(spec, layout, environ, spec.write_prefix)
    # run_silver_window.sh calls ``python``: the silver libraries' one, not gold's.
    silver["PATH"] = os.pathsep.join(
        [str(layout.silver_libraries_dir / "bin"), environ.get("PATH", os.defpath)]
    )
    gold = _gold_environment(
        spec,
        layout,
        environ,
        silver_prefix=spec.write_prefix,
        gold_prefix=spec.gold_write_prefix,
        duckdb_memory_limit=spec.gold_duckdb_memory_limit,
    )
    steps = []
    for start, end in spec.windows:
        window = f"{start}_{end}"
        copy = layout.work_dir / "silver-window" / window
        silver_window = {
            **silver,
            "MATCH_DATE_FROM": start,
            "MATCH_DATE_TO": end,
            "SILVER_WINDOW_COPY_DIRECTORY": str(copy),
        }
        steps.append(_silver_window_step(f"{window}_silver", layout, silver_window))
        argv = [*_gold_argv(spec, start, end), "--silver-source-dir", str(copy)]
        steps.append(
            Step(f"{window}_gold", argv, gold, _gold_project(layout), discards=(copy,))
        )
    return steps


def _prepare_gold_project(spec: RunSpec, layout: ContainerLayout) -> None:
    """A throwaway copy of the gold project on the tmpfs, with this run's profile.

    dbt and the driver write into the project tree (``target/``, ``logs/``, ``scripts/logs/``).
    """
    import yaml

    project = _gold_project(layout)
    shutil.copytree(
        layout.gold_dir,
        project,
        ignore=shutil.ignore_patterns("target", "logs", "__pycache__", "*.duckdb", "profiles.yml"),
    )
    profile = yaml.safe_load((project / "profiles.yml.example").read_text(encoding="utf-8"))
    threads = spec.gold_duckdb_threads or spec.duckdb_threads
    profile["gold_layer"]["outputs"]["duckdb"]["settings"]["threads"] = threads
    (project / "profiles.yml").write_text(
        yaml.safe_dump(profile, sort_keys=False), encoding="utf-8"
    )


def _replay_steps(spec: RunSpec, layout: ContainerLayout, environ: Mapping[str, str]) -> list[Step]:
    repository = layout.silver_dir.parent
    env = {**environ, "PYTHONPATH": os.pathsep.join([str(repository), str(layout.common_dir)])}
    export = [
        "python3",
        "-m",
        "silver.groundtruth_replay.hltv_export",
        "--output-dir",
        str(layout.run_dir / "hltv"),
    ]
    replay = [
        "python3",
        "-m",
        "silver.groundtruth_replay",
        "--config",
        str(layout.run_dir / "replay.yaml"),
        "--output-dir",
        str(layout.run_dir / "report"),
    ]
    return [
        Step("hltv_export", export, env, repository),
        Step("replay", replay, env, repository, _REPLAY_EXIT_MEANINGS),
    ]


def _write_replay_config(spec: RunSpec, layout: ContainerLayout) -> None:
    """The checked-in replay config with this run's silver source, inputs and host resources."""
    import yaml

    checked_in = layout.silver_dir / "groundtruth_replay"
    config = yaml.safe_load((checked_in / "config.yaml").read_text(encoding="utf-8"))
    config["silver"].update(
        {"base_uri": None, "lake_prefix": targets.silver_source_prefix(spec.silver_source)}
    )
    config["hltv"] = {
        key: str(layout.run_dir / "hltv" / Path(value).name)
        for key, value in config["hltv"].items()
    }
    config["tally_exceptions_file"] = str(checked_in / config["tally_exceptions_file"])
    config["runtime"] = {
        "threads": spec.duckdb_threads,
        "memory_limit": spec.duckdb_memory_limit,
        "temp_directory": str(layout.work_dir / "spill"),
    }
    (layout.run_dir / "replay.yaml").write_text(
        yaml.safe_dump(config, sort_keys=False), encoding="utf-8"
    )
