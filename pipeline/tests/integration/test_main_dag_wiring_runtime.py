import os
import sys
import subprocess
import textwrap
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


def _has_path(dag, start_task_id: str, end_task_id: str) -> bool:
    visited: set[str] = set()
    queue = [start_task_id]
    while queue:
        current = queue.pop(0)
        if current in visited:
            continue
        visited.add(current)
        downstream = dag.get_task(current).downstream_task_ids
        if end_task_id in downstream:
            return True
        queue.extend(task_id for task_id in downstream if task_id not in visited)
    return False


@pytest.mark.integration
def test_main_dag_dependency_wiring_runtime_semantics_with_dagbag():
    script = textwrap.dedent(
        f"""
        import os
        import sys
        from pathlib import Path
        from airflow.models.dagbag import DagBag

        def has_path(dag, start_task_id: str, end_task_id: str) -> bool:
            visited = set()
            queue = [start_task_id]
            while queue:
                current = queue.pop(0)
                if current in visited:
                    continue
                visited.add(current)
                downstream = dag.get_task(current).downstream_task_ids
                if end_task_id in downstream:
                    return True
                queue.extend(task_id for task_id in downstream if task_id not in visited)
            return False

        root = Path(".").resolve()
        sys.path.insert(0, str(root))
        sys.path.insert(0, str(root / "dags"))
        os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
        dag_file = root / "dags" / "cs2_demo_processing_dag_databricks.py"

        dagbag = DagBag(
            dag_folder=str(dag_file),
            include_examples=False,
            safe_mode=False,
        )
        assert dagbag.import_errors == {{}}, dagbag.import_errors

        dag = dagbag.get_dag("cs2_demo_processing")
        assert dag is not None

        merge_task = dag.get_task("merge_match_tables")
        upload_task = dag.get_task("upload_parquet_to_minio")
        assert not bool(getattr(merge_task, "is_mapped", False))
        assert not bool(getattr(upload_task, "is_mapped", False))
        assert "mapped" not in type(merge_task).__name__.lower()
        assert "mapped" not in type(upload_task).__name__.lower()
        assert "register_uploaded_delta_tables_in_trino" not in dag.task_dict
        assert "build_status_update_payload_bundle" in upload_task.downstream_task_ids
        assert has_path(dag, "upload_parquet_to_minio", "update_processing_ops_success_s3")

        cleanup_parquet_task = dag.get_task("cleanup_local_staging_dir")
        assert str(cleanup_parquet_task.trigger_rule) == "all_done"
        assert "update_processing_ops_success_s3" in cleanup_parquet_task.upstream_task_ids
        assert "update_processing_ops_failure_s3" in cleanup_parquet_task.upstream_task_ids
        assert has_path(dag, "update_processing_ops_success_s3", "cleanup_local_staging_dir")
        assert has_path(dag, "update_processing_ops_failure_s3", "cleanup_local_staging_dir")

        cleanup_merged_task = dag.get_task("cleanup_merged_staging_dir")
        assert str(cleanup_merged_task.trigger_rule) == "all_done"
        assert "update_processing_ops_success_s3" in cleanup_merged_task.upstream_task_ids
        assert "update_processing_ops_failure_s3" in cleanup_merged_task.upstream_task_ids
        assert "merge_match_tables" in cleanup_merged_task.upstream_task_ids

        summary_task = dag.get_task("emit_match_outcome_summary")
        assert str(summary_task.trigger_rule) == "all_done"
        assert has_path(dag, "cleanup_local_staging_dir", "emit_match_outcome_summary")
        assert has_path(dag, "cleanup_merged_staging_dir", "emit_match_outcome_summary")

        assert has_path(dag, "attach_match_keys_to_demos", "prepare_parser_context")
        assert has_path(dag, "collect_match_group_results", "collect_merge_inputs_for_run")
        assert has_path(dag, "collect_merge_inputs_for_run", "merge_match_tables")
        assert has_path(dag, "merge_match_tables", "upload_parquet_to_minio")
        assert has_path(dag, "upload_parquet_to_minio", "build_status_update_payload_bundle")
        assert has_path(dag, "build_status_update_payload_bundle", "build_success_update_payloads")
        assert has_path(dag, "build_success_update_payloads", "update_processing_ops_success_s3")
        assert has_path(dag, "build_status_update_payload_bundle", "build_failure_update_payloads")
        assert has_path(dag, "build_failure_update_payloads", "update_processing_ops_failure_s3")
        assert "collect_successful_match_groups" not in dag.task_dict
        assert "collect_merge_inputs_by_match" not in dag.task_dict
        print("runtime_dagbag_wiring_ok")
        """
    ).strip()

    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "esports-airflow-worker-1",
            "sh",
            "-lc",
            "cd /opt/airflow/CS_data_pipeline && python -",
        ],
        input=script,
        text=True,
        capture_output=True,
        check=False,
        timeout=120,
    )
    combined_output = f"{result.stdout}\n{result.stderr}"
    assert result.returncode == 0, combined_output
    assert "runtime_dagbag_wiring_ok" in combined_output
