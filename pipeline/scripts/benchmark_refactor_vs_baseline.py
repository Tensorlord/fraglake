"""Unimplemented interface scaffold for a baseline-vs-refactor DAG benchmark.

Background: this module never had a working implementation. A unit
test (pipeline/tests/unit/test_benchmark_refactor_vs_baseline.py) exercising
this exact interface was added in a commit ("Main Dag adjusted to
direct parquet output", 2026-04-04) as part of the parquet-native-partial-
merge refactor, but the production script it imported via
importlib.util.spec_from_file_location was never committed at any point in
repo history. That refactor has since landed and is now the sole production
path, so there is no live "baseline" left to A/B against and the harness has
been dormant since day one.

The test was deleted rather than left permanently failing on
FileNotFoundError, but per reviewer feedback the interface shape it encoded
(function names + expected input/output shapes, inferred from the old test's
assertions) is preserved here as a documented, non-executing scaffold so a
future benchmark revival does not have to be reconstructed from git history
alone. Every function below raises NotImplementedError — this module is not
wired into any DAG, script entrypoint, or CI job.
"""

from __future__ import annotations

from typing import Any


def normalize_sample_manifest(payload: dict[str, Any]) -> dict[str, Any]:
    """Deduplicate a raw sample-day demo manifest and derive map partitions.

    Expected input shape::

        {
            "sample_day": "2026-02-14",
            "matches": [
                {
                    "match_id": 2389331,
                    "demos": [
                        {"dem_file_key": "...-m1-dust2.dem", "s3_key": "s3://.../map1.dem"},
                        {"dem_file_key": "...-m1-dust2.dem", "s3_key": "s3://.../map1-duplicate.dem"},
                        {"dem_file_key": "...-m2-inferno.dem", "s3_key": "s3://.../map2.dem"},
                    ],
                }
            ],
        }

    Expected output shape: the same top-level "sample_day" plus derived
    "total_matches" / "total_demos" counts, and a "matches" list where each
    match's "demos" have been deduplicated by "dem_file_key" (first
    occurrence wins) and annotated with a 1-indexed "map_partition" in
    first-seen order, e.g. for the input above::

        {
            "sample_day": "2026-02-14",
            "total_matches": 1,
            "total_demos": 2,
            "matches": [
                {
                    "match_id": 2389331,
                    "demos": [
                        {"dem_file_key": "...-m1-dust2.dem", "s3_key": "...", "map_partition": 1},
                        {"dem_file_key": "...-m2-inferno.dem", "s3_key": "...", "map_partition": 2},
                    ],
                }
            ],
        }
    """
    raise NotImplementedError(
        "benchmark harness not implemented; interface scaffold retained for future revival"
    )


def build_scenario_payloads(sample: dict[str, Any], scenario: str) -> list[dict[str, Any]]:
    """Shape a normalized sample manifest into per-scenario trigger payloads.

    ``sample`` is the output shape of ``normalize_sample_manifest`` (a dict
    with "sample_day", "total_matches", "total_demos", and "matches", where
    each match has "match_id" and a "demos" list of dicts with at least
    "dem_file_key", "s3_key", and "map_partition").

    ``scenario`` is either ``"baseline"`` or ``"refactor"``:

    - ``"baseline"``: one flattened per-demo config per output element (no
      "demos" key on any element), preserving match/demo order, e.g. for two
      matches with 2 and 1 demos respectively this returns 3 elements, each
      shaped like ``{"match_id": ..., "dem_file_key": ..., "s3_key": ..., ...}``.
    - ``"refactor"``: one per-match config per output element, each carrying
      "match_id" and the full "demos" list for that match, e.g. for two
      matches with 2 and 1 demos respectively this returns 2 elements.
    """
    raise NotImplementedError(
        "benchmark harness not implemented; interface scaffold retained for future revival"
    )


def build_acceptance_checks(baseline: dict[str, Any], refactor: dict[str, Any]) -> dict[str, bool]:
    """Compare baseline vs refactor scenario metrics against plan targets.

    Both ``baseline`` and ``refactor`` are metrics dicts with at least:
    "scheduler_trigger_overhead_seconds_total" (float), "peak_worker_rss_bytes"
    (int), and "failure_count" (int).

    Returns a dict with boolean keys:

    - "scheduler_overhead_reduced": refactor's scheduler overhead total is
      lower than baseline's.
    - "peak_worker_rss_reduced": refactor's peak worker RSS is lower than
      baseline's.
    - "failure_not_increased": refactor's failure_count did not increase
      relative to baseline's.
    - "all_passed": True iff all of the above are True.
    """
    raise NotImplementedError(
        "benchmark harness not implemented; interface scaffold retained for future revival"
    )


def render_markdown_report(report: dict[str, Any]) -> str:
    """Render a full benchmark run (both scenarios + acceptance checks) as Markdown.

    ``report`` is expected to carry: "generated_at", "dag_id", a "sample"
    summary ("sample_day", "total_matches", "total_demos"), a "scenarios"
    dict keyed by "baseline" / "refactor" (each with
    "end_to_end_runtime_seconds", "scheduler_trigger_count",
    "scheduler_trigger_overhead_seconds_total", "peak_worker_rss_bytes",
    "peak_worker_rss_human", "failure_count", and a "run_states" dict mapping
    run id -> terminal state), and an "acceptance_checks" dict matching the
    output of ``build_acceptance_checks``.

    The rendered Markdown is expected to surface every metric name
    ("end_to_end_runtime_seconds", "scheduler_trigger_count",
    "scheduler_trigger_overhead_seconds_total", "peak_worker_rss_bytes",
    "failure_count") and every run id from both scenarios' "run_states".
    """
    raise NotImplementedError(
        "benchmark harness not implemented; interface scaffold retained for future revival"
    )
