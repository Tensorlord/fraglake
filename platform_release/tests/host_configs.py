"""A valid host configuration document; each negative test changes one value of it."""

from __future__ import annotations

from pathlib import PurePosixPath


def valid_config(base_dir: PurePosixPath | str) -> dict:
    resources = {"duckdb_threads": 2, "duckdb_memory_limit": "6GB", "container_memory": "9g"}
    return {
        "version": 3,
        "base_dir": PurePosixPath(base_dir).as_posix(),
        "docker_network": "host",
        "release_retention": 3,
        "max_concurrent_runs": 1,
        "resources": {
            "silver": dict(resources),
            "gold": dict(resources),
            "replay": dict(resources),
        },
        "gold_dbt_threads": 4,
        "airflow": {
            "bind_address": "192.0.2.10",
            "port": 8081,
            "uid": 1000,
            "gid": 1000,
            "docker_gid": 107,
            "memory": {
                "init": "1g",
                "apiserver": "1g",
                "scheduler": "3g",
                "dag_processor": "1g",
                "triggerer": "512m",
            },
            "parallelism": 8,
            "max_active_tasks_per_dag": 4,
        },
    }


def valid_facts(base_dir: PurePosixPath | str) -> dict:
    """``<base_dir>/config/host-facts.json`` of a host that agrees with :func:`valid_config`."""
    return {
        "version": 1,
        "base_dir": PurePosixPath(base_dir).as_posix(),
        "docker_data_root": "/srv/data/docker",
        "shared_pg_network": "shared-pg",
        "lan_bind_address": valid_config(base_dir)["airflow"]["bind_address"],
    }
