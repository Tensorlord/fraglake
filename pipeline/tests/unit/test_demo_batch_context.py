import pytest

from dags.tasks import demo_batch_context


def test_normalize_demo_local_path_converts_windows_drive_path():
    normalized = demo_batch_context.normalize_demo_local_path(r"C:\demos\2389331\map1.dem")
    assert normalized == "/mnt/c/demos/2389331/map1.dem"


def test_normalize_batch_demos_supports_legacy_single_demo_payload():
    result = demo_batch_context.normalize_batch_demos(
        {
            "demo_local_path": r"C:\demos\2389331\map1.dem",
            "s3_key": "",
            "dem_file_key": "",
            "map_partition": None,
        }
    )

    assert len(result) == 1
    assert result[0]["demo_local_path"] == "/mnt/c/demos/2389331/map1.dem"
    assert result[0]["dem_file_key"] == "map1.dem"
    assert result[0]["map_partition"] == 1


def test_normalize_batch_demos_handles_mixed_local_and_s3_entries():
    result = demo_batch_context.normalize_batch_demos(
        {
            "demos": [
                {
                    "demo_local_path": "/data/demos/2389331/2389331-vs-team-m1-ancient.dem",
                },
                {
                    "s3_key": "s3://example-demo-files/2389331/2389331-vs-team-m2-dust2.dem",
                },
            ]
        }
    )

    assert len(result) == 2
    assert result[0]["dem_file_key"] == "2389331-vs-team-m1-ancient.dem"
    assert result[0]["map_partition"] == 1
    assert result[1]["dem_file_key"] == "2389331-vs-team-m2-dust2.dem"
    assert result[1]["map_partition"] == 2


def test_derive_map_partition_from_dem_file_key_prefers_last_marker():
    # "m80" is a team token; map marker is the trailing "-m1-".
    result = demo_batch_context.derive_map_partition_from_dem_file_key(
        "m80-vs-heroic-academy-m1-dust2.dem"
    )
    assert result == 1


def test_derive_map_partition_from_dem_file_key_ignores_second_team_m80():
    assert (
        demo_batch_context.derive_map_partition_from_dem_file_key(
            "liquid-vs-m80-m1-ancient.dem"
        )
        == 1
    )
    assert (
        demo_batch_context.derive_map_partition_from_dem_file_key(
            "monte-vs-m80-m3-mirage.dem"
        )
        == 3
    )


def test_derive_map_partition_from_dem_file_key_defaults_missing_marker_to_one():
    result = demo_batch_context.derive_map_partition_from_dem_file_key(
        "ecstatic-vs-prestige-mirage.dem"
    )
    assert result == 1


def test_normalize_batch_demos_rewrites_invalid_explicit_map_partitions_from_filename():
    result = demo_batch_context.normalize_batch_demos(
        {
            "demos": [
                {
                    "demo_local_path": "/data/demos/2392607/liquid-vs-m80-m1-ancient.dem",
                    "map_partition": 80,
                },
                {
                    "demo_local_path": "/data/demos/2392607/ecstatic-vs-prestige-mirage.dem",
                    "map_partition": 0,
                },
            ]
        }
    )

    assert result[0]["map_partition"] == 1
    assert result[1]["map_partition"] == 1


def test_flatten_match_batches_rewrites_invalid_explicit_map_partitions_from_filename():
    result = demo_batch_context.flatten_match_batches(
        [
            {
                "match_id": 2392623,
                "demos": [
                    {
                        "demo_local_path": "/data/demos/2392623/monte-vs-m80-m3-mirage.dem",
                        "map_partition": 80,
                    },
                    {
                        "demo_local_path": "/data/demos/2392623/ecstatic-vs-prestige-mirage.dem",
                        "map_partition": 0,
                    },
                ],
            }
        ]
    )

    assert result[0]["map_partition"] == 3
    assert result[1]["map_partition"] == 1


def test_normalize_batch_demos_rejects_entry_without_local_or_s3_path():
    try:
        demo_batch_context.normalize_batch_demos({"demos": [{"dem_file_key": "map1.dem"}]})
    except ValueError as exc:
        assert "must include demo_local_path or s3_key" in str(exc)
    else:
        raise AssertionError("Expected ValueError when both demo_local_path and s3_key are missing")


def test_normalize_batch_demos_rejects_empty_batch_payload():
    with pytest.raises(ValueError, match="must contain at least one demo entry"):
        demo_batch_context.normalize_batch_demos({"match_id": 2389331, "demos": []})


def test_normalize_match_batches_supports_multi_match_payload():
    result = demo_batch_context.normalize_match_batches(
        {
            "matches": [
                {
                    "match_id": 2389331,
                    "demos": [
                        {"demo_local_path": "/data/demos/2389331/map1.dem"},
                        {"s3_key": "s3://example-demo-files/2389331/map2.dem"},
                    ],
                },
                {
                    "match_id": "2389332",
                    "demos": [
                        {"demo_local_path": "/data/demos/2389332/map1.dem"},
                    ],
                },
            ]
        }
    )

    assert len(result) == 2
    assert result[0]["match_id"] == 2389331
    assert len(result[0]["demos"]) == 2
    assert result[1]["match_id"] == 2389332
    assert result[1]["demos"][0]["dem_file_key"] == "map1.dem"


def test_normalize_match_batches_supports_legacy_payload_with_match_id():
    result = demo_batch_context.normalize_match_batches(
        {
            "match_id": 2389331,
            "demos": [
                {"demo_local_path": "/data/demos/2389331/map1.dem"},
                {"s3_key": "s3://example-demo-files/2389331/map2.dem"},
            ],
        }
    )

    assert result == [
        {
            "match_id": 2389331,
            "demos": [
                {
                    "dem_file_key": "map1.dem",
                    "map_partition": 1,
                    "demo_local_path": "/data/demos/2389331/map1.dem",
                },
                {
                    "dem_file_key": "map2.dem",
                    "map_partition": 1,
                    "s3_key": "s3://example-demo-files/2389331/map2.dem",
                },
            ],
        }
    ]


def test_normalize_match_batches_rejects_empty_matches_payload():
    with pytest.raises(ValueError, match="must contain at least one match entry"):
        demo_batch_context.normalize_match_batches({"matches": []})


def test_flatten_match_batches_adds_explicit_match_id_to_each_demo():
    match_batches = [
        {
            "match_id": 2389331,
            "demos": [
                {
                    "dem_file_key": "map1.dem",
                    "map_partition": 1,
                    "demo_local_path": "/data/demos/2389331/map1.dem",
                },
                {
                    "dem_file_key": "map2.dem",
                    "map_partition": 2,
                    "s3_key": "s3://example-demo-files/2389331/map2.dem",
                },
            ],
        },
        {
            "match_id": 2389332,
            "demos": [
                {
                    "dem_file_key": "map1.dem",
                    "map_partition": 1,
                    "demo_local_path": "/data/demos/2389332/map1.dem",
                }
            ],
        },
    ]

    flattened = demo_batch_context.flatten_match_batches(match_batches)

    assert len(flattened) == 3
    assert [item["match_id"] for item in flattened] == [2389331, 2389331, 2389332]
    assert [item["dem_file_key"] for item in flattened] == ["map1.dem", "map2.dem", "map1.dem"]


class _FakeHook:
    def __init__(self, processed_keys):
        self.processed_keys = set(processed_keys)
        self.calls = []

    def get_records(self, query, parameters):
        self.calls.append({"query": query, "parameters": parameters})
        return [(1,)] if parameters[1] in self.processed_keys else []


def test_filter_unprocessed_demos_returns_only_unprocessed_maps():
    hook = _FakeHook(processed_keys={"map1.dem"})
    demos = [
        {"dem_file_key": "map1.dem", "demo_local_path": "/data/demos/2389331/map1.dem"},
        {"dem_file_key": "map2.dem", "demo_local_path": "/data/demos/2389331/map2.dem"},
    ]

    unprocessed, skipped = demo_batch_context.filter_unprocessed_demos(hook, 2389331, demos)

    assert skipped == ["map1.dem"]
    assert [item["dem_file_key"] for item in unprocessed] == ["map2.dem"]
    assert len(hook.calls) == 2
    assert "fact_demo_processing_ops" in hook.calls[0]["query"]
    assert hook.calls[0]["parameters"] == (2389331, "map1.dem")


def test_filter_unprocessed_demos_bypasses_success_skip_when_force_reprocess_requested():
    hook = _FakeHook(processed_keys={"map1.dem", "map2.dem"})
    demos = [
        {"dem_file_key": "map1.dem", "demo_local_path": "/data/demos/2389331/map1.dem"},
        {"dem_file_key": "map2.dem", "demo_local_path": "/data/demos/2389331/map2.dem"},
    ]

    unprocessed, skipped = demo_batch_context.filter_unprocessed_demos(
        hook,
        2389331,
        demos,
        force_reprocess=True,
    )

    assert skipped == []
    assert [item["dem_file_key"] for item in unprocessed] == ["map1.dem", "map2.dem"]
    assert hook.calls == []


def test_force_reprocess_requested_accepts_missing_delta_contract_only_when_enabled():
    assert demo_batch_context.force_reprocess_requested(
        {
            "force_reprocess": True,
            "reprocess": {"enabled": True, "mode": "missing_delta_outputs"},
        }
    )
    assert demo_batch_context.force_reprocess_requested(
        {"reprocess": {"enabled": True, "mode": "backfill_missing_delta_outputs"}}
    )
    assert not demo_batch_context.force_reprocess_requested(
        {"reprocess": {"enabled": False, "mode": "missing_delta_outputs"}}
    )
    assert not demo_batch_context.force_reprocess_requested(
        {"reprocess": {"enabled": True, "mode": "other"}}
    )


def test_validate_match_load_atomicity_returns_ordered_processed_results():
    expected_demos = [
        {"dem_file_key": "map1.dem"},
        {"dem_file_key": "map2.dem"},
        {"dem_file_key": "map3.dem"},
    ]
    processed_results = [
        {"dem_file_key": "map2.dem", "local_parquet_dir": "/tmp/map2"},
        {"dem_file_key": "map1.dem", "local_parquet_dir": "/tmp/map1"},
        {"dem_file_key": "map3.dem", "local_parquet_dir": "/tmp/map3"},
    ]

    ready = demo_batch_context.validate_match_load_atomicity(expected_demos, processed_results)

    assert [item["dem_file_key"] for item in ready] == ["map1.dem", "map2.dem", "map3.dem"]


def test_validate_match_load_atomicity_raises_when_any_map_output_missing():
    expected_demos = [
        {"dem_file_key": "map1.dem"},
        {"dem_file_key": "map2.dem"},
        {"dem_file_key": "map3.dem"},
    ]
    processed_results = [
        {"dem_file_key": "map1.dem", "local_parquet_dir": "/tmp/map1"},
        {"dem_file_key": "map3.dem", "local_parquet_dir": "/tmp/map3"},
    ]

    with pytest.raises(ValueError, match="missing processed outputs"):
        demo_batch_context.validate_match_load_atomicity(expected_demos, processed_results)


def test_normalize_processed_map_results_accepts_lazy_iterable_sequence():
    class _MappedItem:
        def __init__(self, result):
            self.result = result

    class _LazySequence:
        def __init__(self, items):
            self._items = items

        def __iter__(self):
            return iter(self._items)

    lazy_results = _LazySequence(
        [
            _MappedItem({"dem_file_key": "map1.dem", "match_id": 2389331, "map_partition": 1}),
            {"dem_file_key": "map2.dem", "match_id": 2389331, "map_partition": 2},
            _MappedItem(None),
            "invalid",
        ]
    )

    normalized = demo_batch_context.normalize_processed_map_results(lazy_results)

    assert normalized == [
        {"dem_file_key": "map1.dem", "match_id": 2389331, "map_partition": 1},
        {"dem_file_key": "map2.dem", "match_id": 2389331, "map_partition": 2},
    ]


def test_collect_successful_map_results_carries_parse_timing_through_success_contract():
    """Parse start/completion recorded at the parse call site must ride the
    successful-result contract so the ops upsert can write non-vacuous
    created_at/demo_parsed_at timestamps."""
    processed_results = [
        {
            "success": True,
            "match_id": 2389331,
            "dem_file_key": "map1.dem",
            "map_partition": 1,
            "local_parquet_dir": "/tmp/map1",
            "parquet_files": ["/tmp/map1/kill_events.parquet"],
            "resolved_match_date": "2026-02-14",
            "parse_started_at": "2026-08-10T10:00:00",
            "parse_completed_at": "2026-08-10T10:00:10",
        }
    ]

    summary = demo_batch_context.collect_successful_map_results(
        [{"dem_file_key": "map1.dem", "map_partition": 1}],
        processed_results,
        match_id=2389331,
    )

    assert summary["success_count"] == 1
    result = summary["successful_results"][0]
    assert result["parse_started_at"] == "2026-08-10T10:00:00"
    assert result["parse_completed_at"] == "2026-08-10T10:00:10"


def test_collect_successful_map_results_all_maps_succeed():
    expected_demos = [
        {"dem_file_key": "map1.dem", "map_partition": 1},
        {"dem_file_key": "map2.dem", "map_partition": 2},
    ]
    processed_results = [
        {
            "success": True,
            "match_id": 2389331,
            "dem_file_key": "map1.dem",
            "map_partition": 1,
            "local_parquet_dir": "/tmp/map1",
            "parquet_files": ["/tmp/map1/kill_events.parquet"],
            "resolved_match_date": "2026-02-14",
            "inventory_schema_normalized": True,
        },
        {
            "success": True,
            "match_id": 2389331,
            "dem_file_key": "map2.dem",
            "map_partition": 2,
            "local_parquet_dir": "/tmp/map2",
            "parquet_files": ["/tmp/map2/kill_events.parquet"],
            "resolved_match_date": "2026-02-14",
            "inventory_schema_normalized": True,
        },
    ]

    summary = demo_batch_context.collect_successful_map_results(
        expected_demos,
        processed_results,
        match_id=2389331,
    )

    assert summary["expected_count"] == 2
    assert summary["success_count"] == 2
    assert summary["failure_count"] == 0
    assert [item["dem_file_key"] for item in summary["successful_results"]] == [
        "map1.dem",
        "map2.dem",
    ]
    assert all(item["inventory_schema_normalized"] is True for item in summary["successful_results"])


def test_collect_successful_map_results_partial_failure():
    expected_demos = [
        {"dem_file_key": "map1.dem", "map_partition": 1},
        {"dem_file_key": "map2.dem", "map_partition": 2},
        {"dem_file_key": "map3.dem", "map_partition": 3},
    ]
    processed_results = [
        {
            "success": True,
            "match_id": 2389331,
            "dem_file_key": "map1.dem",
            "map_partition": 1,
            "local_parquet_dir": "/tmp/map1",
            "parquet_files": ["/tmp/map1/kill_events.parquet"],
            "resolved_match_date": "2026-02-14",
        },
        {
            "success": False,
            "match_id": 2389331,
            "dem_file_key": "map2.dem",
            "map_partition": 2,
            "local_parquet_dir": "/tmp/map2",
            "parquet_files": [],
            "resolved_match_date": None,
            "error_message": "Parser command failed with exit code 1",
        },
    ]

    summary = demo_batch_context.collect_successful_map_results(
        expected_demos,
        processed_results,
        match_id=2389331,
    )

    assert summary["expected_count"] == 3
    assert summary["success_count"] == 1
    assert summary["failure_count"] == 2

    failed_by_key = {item["dem_file_key"]: item for item in summary["failed_results"]}
    assert failed_by_key["map2.dem"]["error_message"] == "Parser command failed with exit code 1"
    assert failed_by_key["map3.dem"]["error_message"] == "No mapped output produced for this demo"
    assert failed_by_key["map3.dem"]["inventory_schema_normalized"] is False


def test_collect_successful_map_results_all_failed():
    expected_demos = [
        {"dem_file_key": "map1.dem", "map_partition": 1},
        {"dem_file_key": "map2.dem", "map_partition": 2},
    ]
    processed_results = [
        {
            "success": False,
            "match_id": 2389331,
            "dem_file_key": "map1.dem",
            "map_partition": 1,
            "local_parquet_dir": "/tmp/map1",
            "parquet_files": [],
            "error_message": "Parser output incomplete",
        },
        {
            "success": False,
            "match_id": 2389331,
            "dem_file_key": "map2.dem",
            "map_partition": 2,
            "local_parquet_dir": "/tmp/map2",
            "parquet_files": [],
            "error_message": "Parser command failed with exit code 1",
        },
    ]

    summary = demo_batch_context.collect_successful_map_results(
        expected_demos,
        processed_results,
        match_id=2389331,
    )

    assert summary["success_count"] == 0
    assert summary["failure_count"] == 2


def test_group_demos_by_match_id_preserves_first_seen_match_order():
    demos = [
        {"match_id": 22, "dem_file_key": "m22_map1.dem"},
        {"match_id": 11, "dem_file_key": "m11_map1.dem"},
        {"match_id": 22, "dem_file_key": "m22_map2.dem"},
        {"match_id": 11, "dem_file_key": "m11_map2.dem"},
    ]

    grouped = demo_batch_context.group_demos_by_match_id(demos)

    assert [item["match_id"] for item in grouped] == [22, 11]
    assert [demo["dem_file_key"] for demo in grouped[0]["demos"]] == ["m22_map1.dem", "m22_map2.dem"]
    assert [demo["dem_file_key"] for demo in grouped[1]["demos"]] == ["m11_map1.dem", "m11_map2.dem"]


def test_group_processed_results_by_match_id_keeps_same_dem_file_key_isolated_per_match():
    expected_demos = [
        {"match_id": 2389331, "dem_file_key": "map1.dem"},
        {"match_id": 2389332, "dem_file_key": "map1.dem"},
    ]
    processed_results = [
        {"match_id": 2389331, "dem_file_key": "map1.dem", "success": True},
        {"match_id": 2389332, "dem_file_key": "map1.dem", "success": False},
    ]

    grouped = demo_batch_context.group_processed_results_by_match_id(
        processed_results,
        expected_demos=expected_demos,
    )

    assert [item["match_id"] for item in grouped] == [2389331, 2389332]
    assert grouped[0]["results"][0]["success"] is True
    assert grouped[1]["results"][0]["success"] is False


def test_summarize_match_map_results_supports_multi_match_partial_failure():
    expected_demos = [
        {"match_id": 2389331, "dem_file_key": "m1_map1.dem", "map_partition": 1},
        {"match_id": 2389331, "dem_file_key": "m1_map2.dem", "map_partition": 2},
        {"match_id": 2389332, "dem_file_key": "m2_map1.dem", "map_partition": 1},
    ]
    processed_results = [
        {
            "success": True,
            "match_id": 2389331,
            "dem_file_key": "m1_map1.dem",
            "map_partition": 1,
            "local_parquet_dir": "/tmp/m1_map1",
            "parquet_files": ["/tmp/m1_map1/kill_events.parquet"],
            "resolved_match_date": "2026-02-14",
        },
        {
            "success": False,
            "match_id": 2389332,
            "dem_file_key": "m2_map1.dem",
            "map_partition": 1,
            "local_parquet_dir": "/tmp/m2_map1",
            "parquet_files": [],
            "error_message": "Parser output incomplete",
        },
    ]
    match_key_mapping = [
        {"match_id": 2389331, "match_key": 1001},
        {"match_id": 2389332, "match_key": 1002},
    ]

    summaries = demo_batch_context.summarize_match_map_results(
        expected_demos,
        processed_results,
        match_key_mapping=match_key_mapping,
    )

    assert [item["match_id"] for item in summaries] == [2389331, 2389332]
    by_match_id = {item["match_id"]: item for item in summaries}

    match_1 = by_match_id[2389331]
    assert match_1["match_key"] == 1001
    assert match_1["success_count"] == 1
    assert match_1["failure_count"] == 1
    assert [item["dem_file_key"] for item in match_1["successful_results"]] == ["m1_map1.dem"]
    assert [item["dem_file_key"] for item in match_1["failed_results"]] == ["m1_map2.dem"]

    match_2 = by_match_id[2389332]
    assert match_2["match_key"] == 1002
    assert match_2["success_count"] == 0
    assert match_2["failure_count"] == 1
    assert match_2["failed_results"][0]["error_message"] == "Parser output incomplete"


def test_summarize_match_map_results_legacy_single_match_contract():
    legacy_conf = {
        "match_id": 2389555,
        "demos": [
            {"demo_local_path": "/data/demos/2389555/m1.dem"},
            {"demo_local_path": "/data/demos/2389555/m2.dem"},
        ],
    }
    match_batches = demo_batch_context.normalize_match_batches(legacy_conf)
    flattened = demo_batch_context.flatten_match_batches(match_batches)

    processed_results = [
        {
            "success": True,
            "match_id": 2389555,
            "dem_file_key": "m1.dem",
            "map_partition": None,
            "local_parquet_dir": "/tmp/m1",
            "parquet_files": ["/tmp/m1/kill_events.parquet"],
            "resolved_match_date": "2026-01-01",
        },
        {
            "success": True,
            "match_id": 2389555,
            "dem_file_key": "m2.dem",
            "map_partition": None,
            "local_parquet_dir": "/tmp/m2",
            "parquet_files": ["/tmp/m2/kill_events.parquet"],
            "resolved_match_date": "2026-01-01",
        },
    ]

    summaries = demo_batch_context.summarize_match_map_results(
        flattened,
        processed_results,
        match_key_mapping={2389555: 12345},
    )

    assert len(summaries) == 1
    summary = summaries[0]
    assert summary["match_id"] == 2389555
    assert summary["match_key"] == 12345
    assert summary["success_count"] == 2
    assert summary["failure_count"] == 0


def test_enforce_run_fanout_guardrails_raises_when_total_demos_exceeds_limit():
    demos = [
        {"match_id": 2389332, "dem_file_key": "m2_map1.dem"},
        {"match_id": 2389331, "dem_file_key": "m1_map1.dem"},
        {"match_id": 2389332, "dem_file_key": "m2_map2.dem"},
    ]

    with pytest.raises(ValueError) as exc:
        demo_batch_context.enforce_run_fanout_guardrails(
            demos,
            max_demos_per_run=2,
            max_matches_per_run=10,
            warn_demos_per_match=0,
        )

    assert (
        str(exc.value)
        == "Run guardrail exceeded: total_demos=3 > CS2_DEMO_MAX_DEMOS_PER_RUN=2; "
        "match_demo_counts=[2389331:1,2389332:2]"
    )


def test_enforce_run_fanout_guardrails_raises_when_total_matches_exceeds_limit():
    demos = [
        {"match_id": 2389333, "dem_file_key": "m3_map1.dem"},
        {"match_id": 2389331, "dem_file_key": "m1_map1.dem"},
        {"match_id": 2389332, "dem_file_key": "m2_map1.dem"},
    ]

    with pytest.raises(ValueError) as exc:
        demo_batch_context.enforce_run_fanout_guardrails(
            demos,
            max_demos_per_run=10,
            max_matches_per_run=2,
            warn_demos_per_match=0,
        )

    assert (
        str(exc.value)
        == "Run guardrail exceeded: total_matches=3 > CS2_DEMO_MAX_MATCHES_PER_RUN=2; "
        "match_demo_counts=[2389331:1,2389332:1,2389333:1]"
    )


def test_enforce_run_fanout_guardrails_allows_boundary_values_and_emits_warnings():
    demos = [
        {"match_id": 2389331, "dem_file_key": "m1_map1.dem"},
        {"match_id": 2389331, "dem_file_key": "m1_map2.dem"},
        {"match_id": 2389332, "dem_file_key": "m2_map1.dem"},
    ]

    snapshot = demo_batch_context.enforce_run_fanout_guardrails(
        demos,
        max_demos_per_run=3,
        max_matches_per_run=2,
        warn_demos_per_match=1,
    )

    assert snapshot["total_matches"] == 2
    assert snapshot["total_demos"] == 3
    assert snapshot["demos_per_match"] == [
        {"match_id": 2389331, "demo_count": 2},
        {"match_id": 2389332, "demo_count": 1},
    ]
    assert snapshot["warnings"] == [
        "Run fanout warning: match_id=2389331 demos=2 exceeds CS2_DEMO_WARN_DEMOS_PER_MATCH=1"
    ]


def test_build_status_update_payload_bundle_isolates_upload_failure_per_match():
    grouped_results = [
        {
            "match_id": 2389331,
            "match_key": 1001,
            "successful_results": [
                {
                    "success": True,
                    "match_id": 2389331,
                    "dem_file_key": "m1_map1.dem",
                    "map_partition": 1,
                    "local_parquet_dir": "/tmp/m1_map1",
                    "parquet_files": ["/tmp/m1_map1/kill_events.parquet"],
                }
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
        {
            "match_id": 2389332,
            "match_key": 1002,
            "successful_results": [
                {
                    "success": True,
                    "match_id": 2389332,
                    "dem_file_key": "m2_map1.dem",
                    "map_partition": 1,
                    "local_parquet_dir": "/tmp/m2_map1",
                    "parquet_files": ["/tmp/m2_map1/kill_events.parquet"],
                }
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
    ]
    upload_results = [
        {
            "match_id": 2389331,
            "match_key": 1001,
            "success": True,
            "stage": "upload",
            "failure_class": "none",
            "error_message": None,
            "uploaded_files": ["s3://bucket/kill_events"],
            "match_date": "2026-02-14",
        }
    ]

    bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, upload_results)

    assert [item["match_id"] for item in bundle["success_payloads"]] == [2389331]
    assert [item["parse_result"]["dem_file_key"] for item in bundle["success_payloads"]] == ["m1_map1.dem"]

    assert [item["match_id"] for item in bundle["failure_payloads"]] == [2389332]
    failed_demo = bundle["failure_payloads"][0]["failed_demo"]
    assert failed_demo["dem_file_key"] == "m2_map1.dem"
    assert failed_demo["error_message"] == (
        "[status-update-prep/upload] match_id=2389332 missing upload result for successful match group"
    )

    assert bundle["upload_outcomes"] == [
        {
            "match_id": 2389331,
            "match_key": 1001,
            "upload_status": "success",
            "upload_success": True,
            "upload_stage": "upload",
            "upload_failure_class": "none",
            "upload_error_message": None,
            "successful_map_count": 1,
            "failed_map_count": 0,
            "uploaded_file_count": 1,
            "upload_table_metric_count": 0,
            "upload_table_failure_count": 0,
            "upload_contract_version": "upload_result.v1",
            "upload_contract_validation_status": "normalized_legacy",
            "upload_contract_warning": (
                "[status-update-prep/upload/compat] match_id=2389331 "
                "normalized legacy upload payload without contract_version"
            ),
        },
        {
            "match_id": 2389332,
            "match_key": 1002,
            "upload_status": "failed",
            "upload_success": False,
            "upload_stage": "status-update-prep",
            "upload_failure_class": "missing_upload_result",
            "upload_error_message": (
                "[status-update-prep/upload] match_id=2389332 missing upload result for successful match group"
            ),
            "successful_map_count": 1,
            "failed_map_count": 0,
            "uploaded_file_count": 0,
            "upload_table_metric_count": 0,
            "upload_table_failure_count": 0,
            "upload_contract_version": "upload_result.v1",
            "upload_contract_validation_status": "derived_missing",
            "upload_contract_warning": None,
        },
    ]


def test_summarize_multi_match_run_outcomes_counts_and_deterministic_ordering():
    grouped_results = [
        {
            "match_id": 2389332,
            "match_key": 1002,
            "expected_count": 1,
            "success_count": 1,
            "failure_count": 0,
            "successful_results": [{"dem_file_key": "m2_map1.dem"}],
            "failed_results": [],
        },
        {
            "match_id": 2389331,
            "match_key": 1001,
            "expected_count": 2,
            "success_count": 1,
            "failure_count": 1,
            "successful_results": [{"dem_file_key": "m1_map1.dem"}],
            "failed_results": [{"dem_file_key": "m1_map2.dem", "error_message": "Parser output incomplete"}],
        },
    ]
    status_payload_bundle = {
        "success_payloads": [
            {"match_id": 2389331, "parse_result": {"dem_file_key": "m1_map1.dem"}},
        ],
        "failure_payloads": [
            {
                "match_id": 2389331,
                "failed_demo": {"dem_file_key": "m1_map2.dem", "error_message": "Parser output incomplete"},
            },
            {
                "match_id": 2389332,
                "failed_demo": {
                    "dem_file_key": "m2_map1.dem",
                    "error_message": "[upload] match_id=2389332 timeout while writing delta table",
                },
            },
        ],
        "upload_outcomes": [
            {"match_id": 2389331, "match_key": 1001, "upload_status": "success", "upload_error_message": None},
            {
                "match_id": 2389332,
                "match_key": 1002,
                "upload_status": "failed",
                "upload_error_message": "[upload] match_id=2389332 timeout while writing delta table",
            },
        ],
    }

    summary = demo_batch_context.summarize_multi_match_run_outcomes(
        grouped_results,
        status_payload_bundle,
    )

    assert summary["total_matches"] == 2
    assert summary["matches_with_parse_success"] == 2
    assert summary["matches_uploaded_successfully"] == 1
    assert summary["matches_with_only_failures"] == 1
    assert summary["total_final_success_maps"] == 1
    assert summary["total_final_failure_maps"] == 2
    assert [item["match_id"] for item in summary["matches"]] == [2389331, 2389332]
    assert summary["matches"][0]["final_success_count"] == 1
    assert summary["matches"][0]["final_failure_count"] == 1
    assert summary["matches"][1]["final_success_count"] == 0
    assert summary["matches"][1]["final_failure_count"] == 1
    assert summary["top_failure_reasons"] == [
        {"reason": "Parser output incomplete", "count": 1},
        {"reason": "[upload] match_id=2389332 timeout while writing delta table", "count": 1},
    ]


def test_legacy_single_match_payload_remains_compatible_with_status_bundle_contract():
    legacy_conf = {
        "match_id": 2389555,
        "demos": [
            {"demo_local_path": "/data/demos/2389555/m1.dem"},
            {"demo_local_path": "/data/demos/2389555/m2.dem"},
        ],
    }
    flattened = demo_batch_context.flatten_match_batches(
        demo_batch_context.normalize_match_batches(legacy_conf)
    )
    processed_results = [
        {
            "success": True,
            "match_id": 2389555,
            "dem_file_key": "m1.dem",
            "map_partition": None,
            "local_parquet_dir": "/tmp/m1",
            "parquet_files": ["/tmp/m1/kill_events.parquet"],
            "resolved_match_date": "2026-01-01",
        },
        {
            "success": True,
            "match_id": 2389555,
            "dem_file_key": "m2.dem",
            "map_partition": None,
            "local_parquet_dir": "/tmp/m2",
            "parquet_files": ["/tmp/m2/kill_events.parquet"],
            "resolved_match_date": "2026-01-01",
        },
    ]
    grouped_results = demo_batch_context.summarize_match_map_results(
        flattened,
        processed_results,
        match_key_mapping={2389555: 12345},
    )
    upload_results = [
        {
            "match_id": 2389555,
            "match_key": 12345,
            "success": True,
            "stage": "upload",
            "failure_class": "none",
            "error_message": None,
            "uploaded_files": ["s3://bucket/kill_events"],
            "match_date": "2026-01-01",
        }
    ]

    bundle = demo_batch_context.build_status_update_payload_bundle(
        grouped_results,
        upload_results,
    )

    assert [item["match_id"] for item in bundle["success_payloads"]] == [2389555, 2389555]
    assert bundle["failure_payloads"] == []


def test_build_status_update_payload_bundle_respects_explicit_upload_failure_contract():
    grouped_results = [
        {
            "match_id": 2389401,
            "match_key": 2001,
            "successful_results": [
                {"success": True, "match_id": 2389401, "dem_file_key": "m1_map1.dem", "map_partition": 1}
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
        {
            "match_id": 2389402,
            "match_key": 2002,
            "successful_results": [
                {"success": True, "match_id": 2389402, "dem_file_key": "m2_map1.dem", "map_partition": 1}
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
    ]
    upload_results = [
        {
            "success": True,
            "stage": "upload",
            "error_message": None,
            "failure_class": "none",
            "match_id": 2389401,
            "match_key": 2001,
            "uploaded_files": ["s3://bucket/kill_events"],
            "table_metrics": [{"table_name": "kill_events", "status": "success"}],
            "failed_tables": [],
        },
        {
            "success": False,
            "stage": "upload",
            "error_message": "[upload] match_id=2389402 timeout while writing delta table",
            "failure_class": "timeout",
            "match_id": 2389402,
            "match_key": 2002,
            "uploaded_files": [],
            "table_metrics": [{"table_name": "kill_events", "status": "failed"}],
            "failed_tables": [{"table_name": "kill_events", "status": "failed"}],
        },
    ]

    bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, upload_results)

    assert [item["match_id"] for item in bundle["success_payloads"]] == [2389401]
    assert [item["match_id"] for item in bundle["failure_payloads"]] == [2389402]
    assert bundle["failure_payloads"][0]["failed_demo"]["error_message"] == (
        "[upload] match_id=2389402 timeout while writing delta table"
    )
    assert bundle["upload_outcomes"] == [
        {
            "match_id": 2389401,
            "match_key": 2001,
            "upload_status": "success",
            "upload_success": True,
            "upload_stage": "upload",
            "upload_failure_class": "none",
            "upload_error_message": None,
            "successful_map_count": 1,
            "failed_map_count": 0,
            "uploaded_file_count": 1,
            "upload_table_metric_count": 1,
            "upload_table_failure_count": 0,
            "upload_contract_version": "upload_result.v1",
            "upload_contract_validation_status": "normalized_legacy",
            "upload_contract_warning": (
                "[status-update-prep/upload/compat] match_id=2389401 "
                "normalized legacy upload payload without contract_version"
            ),
        },
        {
            "match_id": 2389402,
            "match_key": 2002,
            "upload_status": "failed",
            "upload_success": False,
            "upload_stage": "upload",
            "upload_failure_class": "timeout",
            "upload_error_message": "[upload] match_id=2389402 timeout while writing delta table",
            "successful_map_count": 1,
            "failed_map_count": 0,
            "uploaded_file_count": 0,
            "upload_table_metric_count": 1,
            "upload_table_failure_count": 1,
            "upload_contract_version": "upload_result.v1",
            "upload_contract_validation_status": "normalized_legacy",
            "upload_contract_warning": (
                "[status-update-prep/upload/compat] match_id=2389402 "
                "normalized legacy upload payload without contract_version"
            ),
        },
    ]


def test_evaluate_final_outcome_mode_strict_and_best_effort_semantics():
    strict_failure = demo_batch_context.evaluate_final_outcome_mode(
        {
            "total_matches": 2,
            "matches_uploaded_successfully": 1,
            "total_final_failure_maps": 1,
            "top_failure_reasons": [{"reason": "x", "count": 1}],
        },
        outcome_mode="strict",
    )
    assert strict_failure["should_fail"] is True
    assert "strict mode failed" in str(strict_failure["failure_reason"])

    best_effort_mixed = demo_batch_context.evaluate_final_outcome_mode(
        {
            "total_matches": 2,
            "matches_uploaded_successfully": 1,
            "total_final_failure_maps": 2,
            "top_failure_reasons": [{"reason": "x", "count": 2}],
        },
        outcome_mode="best_effort",
    )
    assert best_effort_mixed["should_fail"] is False
    assert "Best-effort mode completed with failures" in str(best_effort_mixed["warning_message"])

    best_effort_zero_success = demo_batch_context.evaluate_final_outcome_mode(
        {
            "total_matches": 2,
            "matches_uploaded_successfully": 0,
            "total_final_failure_maps": 2,
            "top_failure_reasons": [{"reason": "x", "count": 2}],
        },
        outcome_mode="best_effort",
    )
    assert best_effort_zero_success["should_fail"] is True
    assert best_effort_zero_success["failure_reason"] == (
        "Final outcome best_effort failed: no matches uploaded successfully."
    )


def test_build_demo_download_status_updates_marks_complete_success_processed():
    summary = {
        "matches": [
            {
                "match_id": 2389331,
                "match_key": 101,
                "expected_map_count": 2,
                "final_success_count": 2,
                "final_failure_count": 0,
            }
        ]
    }

    updates = demo_batch_context.build_demo_download_status_updates(summary)

    assert updates == [
        {
            "match_id": 2389331,
            "match_key": 101,
            "processing_status": "processed",
            "demo_processed": True,
            "success_count": 2,
            "failure_count": 0,
            "expected_count": 2,
        }
    ]


def test_build_demo_download_status_updates_marks_partial_and_all_failed_retry_visible():
    summary = {
        "matches": [
            {
                "match_id": 2389331,
                "match_key": 101,
                "expected_map_count": 3,
                "final_success_count": 1,
                "final_failure_count": 2,
            },
            {
                "match_id": 2389332,
                "match_key": 102,
                "expected_map_count": 1,
                "final_success_count": 0,
                "final_failure_count": 1,
            },
        ]
    }

    updates = demo_batch_context.build_demo_download_status_updates(summary)

    assert [item["processing_status"] for item in updates] == ["partial_failed", "parse_failed"]
    assert [item["demo_processed"] for item in updates] == [False, False]


def test_partition_split_routed_status_updates_defers_split_routed_match():
    """AC3 negative: a match whose CURRENT processing_status is split_routed
    has its main-DAG final UPDATE deferred -- the main DAG must never
    downgrade split_routed to processed/demo_processed=true while a split
    group is outstanding."""
    updates = [
        {
            "match_id": 2389331,
            "match_key": 101,
            "processing_status": "processed",
            "demo_processed": True,
        },
        {
            "match_id": 2389332,
            "match_key": 102,
            "processing_status": "parse_failed",
            "demo_processed": False,
        },
    ]
    current_statuses = {2389331: "split_routed", 2389332: "pending"}

    appliable, deferred = demo_batch_context.partition_split_routed_status_updates(
        updates, current_statuses
    )

    assert deferred == [2389331]
    assert [item["match_id"] for item in appliable] == [2389332]
    assert all("split_routed" not in item for item in appliable)


def test_partition_split_routed_status_updates_passes_through_non_split_matches():
    """Control: matches not in split_routed are all appliable, in order."""
    updates = [
        {
            "match_id": 2389331,
            "match_key": 101,
            "processing_status": "processed",
            "demo_processed": True,
        },
        {
            "match_id": 2389332,
            "match_key": 102,
            "processing_status": "partial_failed",
            "demo_processed": False,
        },
    ]

    appliable, deferred = demo_batch_context.partition_split_routed_status_updates(
        updates, {}
    )

    assert deferred == []
    assert [item["match_id"] for item in appliable] == [2389331, 2389332]


def test_partition_split_routed_status_updates_defaults_missing_status_to_pending():
    """A row missing from the status probe is not split_routed (defaults to
    pending), so its update is appliable."""
    updates = [
        {
            "match_id": 2389331,
            "match_key": 101,
            "processing_status": "processed",
            "demo_processed": True,
        }
    ]

    appliable, deferred = demo_batch_context.partition_split_routed_status_updates(
        updates, {}
    )

    assert deferred == []
    assert len(appliable) == 1


def test_build_demo_feedback_request_payload_is_deterministic():
    request = demo_batch_context.build_demo_feedback_request(
        source_dag_id="cs2_demo_processing",
        source_run_id="manual__2026-05-05T01:00:00+00:00",
        reason="parser_terminal",
        summary={"total_matches": 1},
        outcome_evaluation={"should_fail": False},
    )

    assert request["source_dag_id"] == "cs2_demo_processing"
    assert request["source_run_id"] == "manual__2026-05-05T01:00:00+00:00"
    assert request["reason"] == "parser_terminal"
    assert request["payload"]["contract_version"] == "demo_feedback_request.v1"
    assert request["payload"]["summary"] == {"total_matches": 1}


def test_validate_upload_result_contract_accepts_explicit_v1_contract():
    result = demo_batch_context.validate_upload_result_contract(
        {
            "contract_version": "upload_result.v1",
            "success": True,
            "stage": "upload",
            "error_message": None,
            "failure_class": "none",
            "match_id": 2389501,
            "match_key": 5001,
            "uploaded_files": ["s3://bucket/round_events", "s3://bucket/kill_events"],
            "table_metrics": [{"table_name": "round_events", "status": "success"}],
            "failed_tables": [],
        },
        fallback_match_id=2389501,
        fallback_match_key=5001,
    )

    assert result["contract_version"] == "upload_result.v1"
    assert result["contract_validation_status"] == "validated_v1"
    assert result["contract_compatibility_warning"] is None
    assert result["success"] is True
    assert result["uploaded_files"] == ["s3://bucket/kill_events", "s3://bucket/round_events"]


def test_validate_upload_result_contract_normalizes_legacy_payload_with_warning(caplog):
    with caplog.at_level("WARNING"):
        result = demo_batch_context.validate_upload_result_contract(
            {
                "success": True,
                "stage": "upload",
                "failure_class": "none",
                "match_id": 2389502,
                "match_key": 5002,
                "uploaded_files": ["s3://bucket/kill_events"],
                "table_metrics": [],
                "failed_tables": [],
            },
            fallback_match_id=2389502,
            fallback_match_key=5002,
        )

    assert result["contract_version"] == "upload_result.v1"
    assert result["contract_validation_status"] == "normalized_legacy"
    assert "normalized legacy upload payload without contract_version" in str(
        result["contract_compatibility_warning"]
    )
    assert any("status-update-prep/upload/compat" in record.message for record in caplog.records)


def test_validate_upload_result_contract_rejects_malformed_v1_payload():
    result = demo_batch_context.validate_upload_result_contract(
        {
            "contract_version": "upload_result.v1",
            "success": True,
            "stage": "upload",
            "error_message": None,
            "failure_class": "none",
            "match_id": 2389503,
            "match_key": 5003,
            "uploaded_files": "not-a-list",
            "table_metrics": [],
            "failed_tables": [],
        },
        fallback_match_id=2389503,
        fallback_match_key=5003,
    )

    assert result["success"] is False
    assert result["failure_class"] == "invalid_upload_contract"
    assert result["contract_validation_status"] == "invalid"
    assert "field `uploaded_files` must be a list" in str(result["error_message"])


def test_build_run_observability_artifact_is_deterministic_and_contains_required_fields():
    summary = {
        "total_matches": 2,
        "matches_with_parse_success": 2,
        "matches_uploaded_successfully": 1,
        "matches_with_only_failures": 1,
        "total_final_success_maps": 1,
        "total_final_failure_maps": 2,
        "top_failure_reasons": [
            {"reason": "Parser output incomplete", "count": 1},
            {"reason": "[upload] timeout", "count": 1},
        ],
        "matches": [
            {
                "match_id": 2389602,
                "match_key": 6002,
                "expected_map_count": 1,
                "parse_success_count": 1,
                "parse_failure_count": 0,
                "upload_status": "failed",
                "upload_stage": "upload",
                "upload_failure_class": "timeout",
                "upload_contract_version": "upload_result.v1",
                "upload_contract_validation_status": "validated_v1",
                "upload_error_message": "[upload] timeout",
                "final_success_count": 0,
                "final_failure_count": 1,
            },
            {
                "match_id": 2389601,
                "match_key": 6001,
                "expected_map_count": 1,
                "parse_success_count": 1,
                "parse_failure_count": 0,
                "upload_status": "success",
                "upload_stage": "upload",
                "upload_failure_class": "none",
                "upload_contract_version": "upload_result.v1",
                "upload_contract_validation_status": "validated_v1",
                "upload_error_message": None,
                "final_success_count": 1,
                "final_failure_count": 0,
            },
        ],
    }
    bundle = {
        "success_payloads": [{"match_id": 2389601}],
        "failure_payloads": [{"match_id": 2389602}],
        "upload_outcomes": [
            {
                "match_id": 2389602,
                "match_key": 6002,
                "upload_status": "failed",
                "upload_success": False,
                "upload_stage": "upload",
                "upload_failure_class": "timeout",
                "upload_error_message": "[upload] timeout",
                "successful_map_count": 1,
                "failed_map_count": 0,
                "uploaded_file_count": 0,
                "upload_table_metric_count": 1,
                "upload_table_failure_count": 1,
                "upload_contract_version": "upload_result.v1",
                "upload_contract_validation_status": "validated_v1",
            },
            {
                "match_id": 2389601,
                "match_key": 6001,
                "upload_status": "success",
                "upload_success": True,
                "upload_stage": "upload",
                "upload_failure_class": "none",
                "upload_error_message": None,
                "successful_map_count": 1,
                "failed_map_count": 0,
                "uploaded_file_count": 2,
                "upload_table_metric_count": 2,
                "upload_table_failure_count": 0,
                "upload_contract_version": "upload_result.v1",
                "upload_contract_validation_status": "validated_v1",
            },
        ],
    }
    guardrail_snapshot = {
        "total_matches": 2,
        "total_demos": 2,
        "serialized_payload_bytes": 180,
        "demos_per_match": [
            {"match_id": 2389602, "demo_count": 1},
            {"match_id": 2389601, "demo_count": 1},
        ],
        "warnings": ["warn-b", "warn-a"],
    }
    context_meta = {
        "dag_id": "cs2_demo_processing",
        "run_id": "manual__2026-03-28T10:00:00+00:00",
        "logical_date": "2026-03-28T10:00:00+00:00",
        "outcome_mode": "best_effort",
    }
    outcome_evaluation = {
        "mode": "best_effort",
        "should_fail": False,
        "failure_reason": None,
        "warning_message": "mixed failures",
    }

    artifact = demo_batch_context.build_run_observability_artifact(
        summary=summary,
        status_update_payload_bundle=bundle,
        guardrail_snapshot=guardrail_snapshot,
        context_meta=context_meta,
        outcome_evaluation=outcome_evaluation,
    )

    assert artifact["artifact_version"] == "run_observability.v1"
    assert artifact["dag_id"] == "cs2_demo_processing"
    assert artifact["run_id"] == "manual__2026-03-28T10:00:00+00:00"
    assert artifact["logical_date"] == "2026-03-28T10:00:00+00:00"
    assert artifact["outcome_mode"] == "best_effort"
    assert artifact["should_fail"] is False
    assert [item["match_id"] for item in artifact["per_match_upload_outcomes"]] == [2389601, 2389602]
    assert artifact["guardrail_snapshot"]["warnings"] == ["warn-a", "warn-b"]
    assert artifact["top_failure_reasons"] == [
        {"reason": "Parser output incomplete", "count": 1},
        {"reason": "[upload] timeout", "count": 1},
    ]
    assert artifact["payload_sizes"]["status_bundle_bytes"] > 0
    assert artifact["payload_sizes"]["summary_bytes"] > 0


def test_fault_injection_multi_match_outcome_modes_mixed_and_zero_success():
    grouped_results = [
        {
            "match_id": 2389701,
            "match_key": 7001,
            "successful_results": [
                {"success": True, "match_id": 2389701, "dem_file_key": "m1_map1.dem", "map_partition": 1}
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
        {
            "match_id": 2389702,
            "match_key": 7002,
            "successful_results": [
                {"success": True, "match_id": 2389702, "dem_file_key": "m2_map1.dem", "map_partition": 1}
            ],
            "failed_results": [],
            "success_count": 1,
            "failure_count": 0,
            "expected_count": 1,
        },
    ]
    mixed_upload_results = [
        {
            "contract_version": "upload_result.v1",
            "success": True,
            "stage": "upload",
            "error_message": None,
            "failure_class": "none",
            "match_id": 2389701,
            "match_key": 7001,
            "uploaded_files": ["s3://bucket/kill_events"],
            "table_metrics": [{"table_name": "kill_events", "status": "success"}],
            "failed_tables": [],
        },
        {
            "contract_version": "upload_result.v1",
            "success": False,
            "stage": "upload",
            "error_message": "[upload] match_id=2389702 timeout while writing delta table",
            "failure_class": "timeout",
            "match_id": 2389702,
            "match_key": 7002,
            "uploaded_files": [],
            "table_metrics": [{"table_name": "kill_events", "status": "failed"}],
            "failed_tables": [{"table_name": "kill_events", "status": "failed"}],
        },
    ]

    mixed_bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, mixed_upload_results)
    mixed_summary = demo_batch_context.summarize_multi_match_run_outcomes(grouped_results, mixed_bundle)
    strict_eval = demo_batch_context.evaluate_final_outcome_mode(mixed_summary, outcome_mode="strict")
    best_effort_eval = demo_batch_context.evaluate_final_outcome_mode(
        mixed_summary,
        outcome_mode="best_effort",
    )

    assert strict_eval["should_fail"] is True
    assert best_effort_eval["should_fail"] is False

    zero_success_bundle = demo_batch_context.build_status_update_payload_bundle(grouped_results, [])
    zero_success_summary = demo_batch_context.summarize_multi_match_run_outcomes(
        grouped_results,
        zero_success_bundle,
    )
    best_effort_zero_success = demo_batch_context.evaluate_final_outcome_mode(
        zero_success_summary,
        outcome_mode="best_effort",
    )
    assert best_effort_zero_success["should_fail"] is True
    assert best_effort_zero_success["failure_reason"] == (
        "Final outcome best_effort failed: no matches uploaded successfully."
    )


def _flatten_demos_by_match(demos_by_match_id):
    conf = {
        "matches": [
            {"match_id": match_id, "demos": demos} for match_id, demos in demos_by_match_id.items()
        ]
    }
    return demo_batch_context.flatten_match_batches(demo_batch_context.normalize_match_batches(conf))


def _demo(file_name, **fields):
    return {"s3_key": f"2389331/{file_name}", **fields}


@pytest.mark.parametrize(
    "first, second, map_partition",
    [
        ("alpha-vs-bravo-m1-cache.dem", "alpha-vs-bravo-m1-dust2.dem", 1),
        ("alpha-vs-bravo-m1-ancient.dem", "alpha-vs-bravo-m2mirage.dem", 1),
        ("alpha-vs-bravo-m2-dust2.dem", "alpha-vs-bravo-m2-inferno.dem", 2),
    ],
)
def test_reject_shared_map_partitions_rejects_both_demos_of_one_slice(first, second, map_partition):
    demos = _flatten_demos_by_match({2389331: [_demo(first), _demo(second)]})

    marked = demo_batch_context.reject_shared_map_partitions(demos)

    assert len(marked) == 2
    for demo in marked:
        assert f"map_partition={map_partition}" in demo["rejection_reason"]
        assert first in demo["rejection_reason"]
        assert second in demo["rejection_reason"]


def test_reject_shared_map_partitions_rejects_the_whole_match_and_keeps_other_matches():
    demos = _flatten_demos_by_match(
        {
            2389331: [
                _demo("alpha-vs-bravo-m1-cache.dem"),
                _demo("alpha-vs-bravo-m1-dust2.dem"),
                _demo("alpha-vs-bravo-m2-nuke.dem"),
            ],
            2389332: [
                _demo("charlie-vs-delta-m1-cache.dem"),
                _demo("charlie-vs-delta-m2-nuke.dem"),
            ],
        }
    )

    marked = demo_batch_context.reject_shared_map_partitions(demos)

    assert [(demo["match_id"], "rejection_reason" in demo) for demo in marked] == [
        (2389331, True),
        (2389331, True),
        (2389331, True),
        (2389332, False),
        (2389332, False),
    ]


def test_reject_shared_map_partitions_takes_the_explicit_partition_over_the_file_name():
    demos = _flatten_demos_by_match(
        {
            2389331: [
                _demo("alpha-vs-bravo-m1-ancient.dem"),
                _demo("alpha-vs-bravo-m2mirage.dem", map_partition=2),
            ]
        }
    )

    marked = demo_batch_context.reject_shared_map_partitions(demos)

    assert [demo["map_partition"] for demo in marked] == [1, 2]
    assert all("rejection_reason" not in demo for demo in marked)


def test_reject_shared_map_partitions_checks_an_explicit_partition():
    demos = _flatten_demos_by_match(
        {
            2389331: [
                _demo("alpha-vs-bravo-m1-ancient.dem"),
                _demo("alpha-vs-bravo-m2-mirage.dem", map_partition=1),
            ]
        }
    )

    marked = demo_batch_context.reject_shared_map_partitions(demos)

    assert all("map_partition=1" in demo["rejection_reason"] for demo in marked)


@pytest.mark.parametrize("given", [None, "", 0, 80, "two"])
def test_flatten_marks_no_explicit_map_partition_without_a_valid_one_in_the_conf(given):
    demos = _flatten_demos_by_match({2389331: [_demo("alpha-vs-bravo-m2-mirage.dem", map_partition=given)]})

    assert demos[0]["map_partition"] == 2
    assert "explicit_map_partition" not in demos[0]


def test_a_demo_without_a_result_keeps_its_explicit_map_partition():
    demos = _flatten_demos_by_match({2389331: [_demo("alpha-vs-bravo-m2mirage.dem", map_partition=2)]})

    summaries = demo_batch_context.summarize_match_map_results(demos, [])

    failed = summaries[0]["failed_results"][0]
    assert (failed["map_partition"], failed["explicit_map_partition"]) == (2, 2)
