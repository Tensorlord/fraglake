"""The bronze_parser binary does not define a
``-match-id`` flag (it exits 2 with ``flag provided but not defined``), and
the parser-emitted match ID never reaches bronze anyway -- enrichment stamps
the DAG-param HLTV match_id into every parquet table. These tests pin the
rendered parser bash command shape of the demo processing DAG so the flag
cannot be reintroduced.
"""

import importlib
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))

from tests.unit.test_dag_parser_failure_payload import (  # noqa: E402
    _install_main_dag_import_stubs,
)


def _import_dag_module(module_name: str):
    _install_main_dag_import_stubs()
    return importlib.import_module(module_name)


def _assert_command_shape(command: str, demo_path: str, output_dir: str) -> None:
    # The flag the binary rejects must not be rendered.
    assert "-match-id" not in command
    # Required parser inputs/outputs are still passed through.
    assert "-demo" in command
    assert demo_path in command
    assert "-output" in command
    assert output_dir in command
    assert "-format" in command
    assert "-sampling" in command
    assert "-weapon-fire-sample" in command
    # Partial-success exit-code capture wrapper is intact.
    assert "PARSER_EXIT_CODE_FILE" in command
    assert "PARSER_EXIT_CODE=$?" in command


def test_main_dag_parser_command_omits_match_id_flag():
    dag_module = _import_dag_module("dags.cs2_demo_processing_dag_databricks")
    command = dag_module._build_parser_bash_command(
        "/data/demos/2389331-map1.dem",
        "/opt/airflow/CS_data_pipeline/temp/demo_parsing/2389331_staging",
    )
    _assert_command_shape(
        command,
        demo_path="/data/demos/2389331-map1.dem",
        output_dir="/opt/airflow/CS_data_pipeline/temp/demo_parsing/2389331_staging",
    )
