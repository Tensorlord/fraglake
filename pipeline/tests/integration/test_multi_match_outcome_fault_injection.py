import pytest

from dags.tasks import demo_batch_context


def _grouped_results_fixture():
    return [
        {
            "match_id": 2390001,
            "match_key": 9001,
            "successful_results": [
                {"success": True, "match_id": 2390001, "dem_file_key": "m1_map1.dem", "map_partition": 1}
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
        {
            "match_id": 2390002,
            "match_key": 9002,
            "successful_results": [
                {"success": True, "match_id": 2390002, "dem_file_key": "m2_map1.dem", "map_partition": 1}
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
    ]


@pytest.mark.integration
def test_fault_injection_strict_mode_fails_when_any_final_failure_exists():
    grouped_results = _grouped_results_fixture()
    upload_results = [
        {
            "contract_version": "upload_result.v1",
            "success": True,
            "stage": "upload",
            "error_message": None,
            "failure_class": "none",
            "match_id": 2390001,
            "match_key": 9001,
            "uploaded_files": ["s3://bucket/kill_events"],
            "table_metrics": [{"table_name": "kill_events", "status": "success"}],
            "failed_tables": [],
        },
        {
            "contract_version": "upload_result.v1",
            "success": False,
            "stage": "upload",
            "error_message": "[upload] match_id=2390002 timeout while writing delta table",
            "failure_class": "timeout",
            "match_id": 2390002,
            "match_key": 9002,
            "uploaded_files": [],
            "table_metrics": [{"table_name": "kill_events", "status": "failed"}],
            "failed_tables": [{"table_name": "kill_events", "status": "failed"}],
        },
    ]

    bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, upload_results)
    summary = demo_batch_context.summarize_multi_match_run_outcomes(grouped_results, bundle)
    evaluation = demo_batch_context.evaluate_final_outcome_mode(summary, outcome_mode="strict")

    assert evaluation["should_fail"] is True
    assert "strict mode failed" in str(evaluation["failure_reason"])


@pytest.mark.integration
def test_fault_injection_best_effort_succeeds_with_mixed_outcomes_when_at_least_one_upload_succeeds():
    grouped_results = _grouped_results_fixture()
    upload_results = [
        {
            "contract_version": "upload_result.v1",
            "success": True,
            "stage": "upload",
            "error_message": None,
            "failure_class": "none",
            "match_id": 2390001,
            "match_key": 9001,
            "uploaded_files": ["s3://bucket/kill_events"],
            "table_metrics": [{"table_name": "kill_events", "status": "success"}],
            "failed_tables": [],
        }
    ]

    bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, upload_results)
    summary = demo_batch_context.summarize_multi_match_run_outcomes(grouped_results, bundle)
    evaluation = demo_batch_context.evaluate_final_outcome_mode(summary, outcome_mode="best_effort")

    assert evaluation["should_fail"] is False
    assert summary["matches_uploaded_successfully"] == 1
    assert summary["total_final_failure_maps"] >= 1


@pytest.mark.integration
def test_fault_injection_best_effort_fails_when_zero_upload_successes():
    grouped_results = _grouped_results_fixture()

    bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, [])
    summary = demo_batch_context.summarize_multi_match_run_outcomes(grouped_results, bundle)
    evaluation = demo_batch_context.evaluate_final_outcome_mode(summary, outcome_mode="best_effort")

    assert summary["matches_uploaded_successfully"] == 0
    assert evaluation["should_fail"] is True
    assert evaluation["failure_reason"] == (
        "Final outcome best_effort failed: no matches uploaded successfully."
    )
