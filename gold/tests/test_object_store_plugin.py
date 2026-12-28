"""A dbt run of the example profile reads the lake with the shared object store HTTP settings.

``dbt show`` runs one statement on the connection dbt-duckdb builds from ``profiles.yml.example``,
so what it reports is what a model's query would have. Nothing is read from the lake; every
credential below is a fake.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

GOLD_ROOT = Path(__file__).resolve().parents[1]

CONTRACT_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
    "OVH_S3_ACCESS_KEY_ID": "test-access-key",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret-key",
    "OVH_S3_BUCKET": "test-lake-bucket",
    "OVH_S3_REGION": "waw",
}


def test_a_dbt_connection_bounds_a_hung_request_and_reuses_connections(tmp_path: Path) -> None:
    shutil.copy(GOLD_ROOT / "profiles.yml.example", tmp_path / "profiles.yml")
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("OVH_S3_", "SILVER_", "GOLD_", "DBT_", "DUCKDB_"))
    }
    environment.update(CONTRACT_ENVIRONMENT)
    environment["DBT_DUCKDB_PATH"] = str(tmp_path / "gold.duckdb")
    environment["DUCKDB_TEMP_DIR"] = (tmp_path / "spill").as_posix()
    # The profile alone must make the plugin importable, so the gold directory is kept off the search
    # path (here, and by -P below). Other entries stay: cs_platform_common may be importable only
    # through PYTHONPATH.
    environment["PYTHONPATH"] = os.pathsep.join(
        str(Path(entry).resolve())
        for entry in environment.get("PYTHONPATH", "").split(os.pathsep)
        if entry and Path(entry).resolve() != GOLD_ROOT
    )

    completed = subprocess.run(
        [
            # -P: without it, -m would put the working directory on the search path.
            sys.executable, "-P", "-m", "dbt.cli.main", "show", "--quiet", "--output", "json",
            "--inline",
            "select current_setting('http_timeout') as request_timeout_seconds, "
            "current_setting('httpfs_connection_caching') as connection_reuse",
            "--project-dir", str(GOLD_ROOT),
            "--profiles-dir", str(tmp_path),
            "--target-path", str(tmp_path / "target"),
            "--log-path", str(tmp_path / "logs"),
        ],
        cwd=GOLD_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=300,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    (row,) = json.loads(completed.stdout[completed.stdout.index("{"):])["show"]
    assert int(row["request_timeout_seconds"]) == 30
    assert str(row["connection_reuse"]).lower() == "true"
