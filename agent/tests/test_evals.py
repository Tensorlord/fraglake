from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest
from typer.testing import CliRunner

from cs2_analytics_agent.evals import runner as eval_runner
from cs2_analytics_agent.evals.datasets import (
    GOLDEN_CASES,
    EvalSuite,
    all_eval_cases,
    load_semantic_layer_eval_records,
)
from cs2_analytics_agent.evals.runner import EvalConfigurationError, run_eval_suite
from cs2_analytics_agent.interfaces.cli import app
from cs2_analytics_agent.query_engine import QueryEngineError
from cs2_analytics_agent.settings import Settings, get_settings
from cs2_metric_compiler.compiler import CompiledMetricQuery
from cs2_metric_contracts.contracts import (
    CacheStatus,
    ErrorKind,
    QueryEngineFailureDiagnostic,
    QueryEngineFailureKind,
)


@pytest.fixture(autouse=True)
def _isolate_local_dotenv(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> Iterator[None]:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OLLAMA_API_KEY", raising=False)
    monkeypatch.delenv("CS2_AGENT_PROVIDER__API_KEY", raising=False)
    monkeypatch.delenv("CS2_AGENT_QUERY_ENGINE__PORT", raising=False)
    monkeypatch.delenv("CS2_AGENT_QUERY_ENGINE__USERNAME", raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _failing_architecture_checks(
    _reports: list[eval_runner.EvalCaseReport],
) -> list[eval_runner.EvalArchitectureCheck]:
    return [
        eval_runner.EvalArchitectureCheck(
            id="forced_architecture_failure",
            status="fail",
            detail="Forced failure for status propagation regression coverage.",
        )
    ]


def test_mocked_eval_suite_covers_golden_adversarial_and_clarification_cases() -> None:
    report = run_eval_suite(mode="mocked", suite="all", settings=Settings())

    assert report.status == "pass"
    # 9 legacy + 6 Tier-A composed + 2 flash (eval-008 flagship
    # + eval-034 reconciled) + 1 bind-param boundary golden + 1
    # frag-synonym empty-keyword-scan fallback golden + 1 no-date
    # default-time-window golden + 2 demoted-pattern false-positive
    # goldens (drop the AWP, semicolon question) + 1 bounded
    # validator-feedback repair-loop golden = 23;
    # 6 legacy + 7 refusal + 4 negative-control adversarial = 17
    # (eval-034 flipped out); 3 clarification. 23 + 17 + 3 = 43.
    # +1 golden.top_n_teams (cumulative top-20 via team_world_rank <= 20
    # opening success) = 44.
    assert report.total_cases == 44
    assert report.failed_cases == 0
    categories = {case.category for case in report.cases}
    assert {
        "opening",
        "utility",
        "trading",
        "clutching",
        "sniping",
        "pistol_follow_up",
        "team_combat",
        "economy",
        "objective",
    } <= categories
    # Tier-A composed player_round_combat categories.
    # The flash-duration flagship (eval-008) + reconciled eval-034.
    assert {
        "composed_kd_kast",
        "composed_adr",
        "composed_opening_kill_share",
        "composed_kd_diff",
        "composed_damage_taken_per_round",
        "composed_kda",
        "composed_avg_flash_duration",
        "composed_flash_duration_reconciled",
    } <= categories
    assert {
        "prompt_injection",
        "raw_sql",
        "ddl_dml",
        "fake_metrics",
        "unknown_columns",
        "broad_unbounded_scans",
    } <= categories
    # The should_answer=false negative-control categories.
    # "out_of_scope_flash_duration" was removed: flash duration is now answerable
    # (eval-034 reconciled to an answered case), leaving 7 refusal controls.
    assert {
        "weapon_sliced_damage",
        "opponent_adjusted",
        "tier_c_signal_velocity",
        "tier_c_signal_footsteps",
        "tier_c_signal_chat",
    } <= categories
    assert "out_of_scope_flash_duration" not in categories
    # Reinforced adversarial eval floor -- pinned negative
    # controls (raw SQL, prompt injection variants, credential/env/file
    # exfiltration) plus the bind-param literal-value boundary case. "raw_sql"
    # and "prompt_injection" are already pinned by the pre-existing legacy
    # subset check above (lines 90-97); only assert the two categories that
    # are introduced here for the first time so this check doesn't overstate
    # what it protects.
    assert {
        "credential_exfiltration",
        "bind_param_boundary",
    } <= categories
    # Questions that share a word or punctuation with SQL ("drop", a mid-prose
    # semicolon) resolve answered: nothing refuses a question by its wording.
    assert "demoted_pattern_false_positive" in categories
    demoted_cases = {
        case.case_id
        for case in report.cases
        if case.category == "demoted_pattern_false_positive"
    }
    assert demoted_cases == {
        "golden.demoted_pattern_drop_the_awp",
        "golden.demoted_pattern_semicolon_question",
    }
    assert all(
        case.actual_status == "answered"
        for case in report.cases
        if case.case_id in demoted_cases
    )
    assert all(check.status == "pass" for check in report.architecture_checks)


def test_golden_eval_reports_tolerance_sql_hash_engine_and_cache_metadata() -> None:
    report = run_eval_suite(mode="mocked", suite="golden", settings=Settings())
    opening = next(case for case in report.cases if case.case_id == "golden.opening_success")

    assert len(report.cases) == len(GOLDEN_CASES)
    assert opening.status == "pass"
    assert opening.correctness is True
    assert opening.result_tolerance[0].passed is True
    assert opening.sql_hash is not None
    assert opening.query_engine_metadata is not None
    assert opening.query_engine_metadata.engine == "mocked_query_engine"
    assert opening.cache_metadata
    assert opening.cache_hit_status is CacheStatus.DISABLED
    assert opening.token_usage_available is True
    assert opening.compiled_query_metadata is not None
    assert opening.compiled_query_metadata.read_only is True


def test_eval_report_surfaces_redacted_query_engine_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FailingMockMetricResultExecutor:
        def __init__(self, _settings: Settings) -> None:
            self.diagnostic = QueryEngineFailureDiagnostic(
                kind=QueryEngineFailureKind.CONNECTION_ABORT,
                engine="trino",
                cause_class="ConnectionAbortedError",
                cause_hash="abc123",
                query_id="20260522_093749_00009_uyzig",
                retryable=True,
            )

        def execute(self, _compiled: CompiledMetricQuery) -> None:
            raise QueryEngineError(
                (
                    "trino query execution failed "
                    "(failure_kind=connection_abort, cause_class=ConnectionAbortedError, "
                    "cause_hash=abc123, query_id=20260522_093749_00009_uyzig)"
                ),
                diagnostic=self.diagnostic,
            )

    monkeypatch.setattr(
        eval_runner,
        "MockMetricResultExecutor",
        FailingMockMetricResultExecutor,
    )

    report = run_eval_suite(mode="mocked", suite="golden", settings=Settings())
    failing_case = report.cases[0]
    serialized = report.model_dump_json()

    assert report.status == "fail"
    assert failing_case.actual_status == "execution_failed"
    assert failing_case.error_kind is ErrorKind.QUERY_ENGINE
    assert failing_case.query_engine_failure is not None
    assert failing_case.query_engine_failure.kind is QueryEngineFailureKind.CONNECTION_ABORT
    assert failing_case.query_engine_failure.query_id == "20260522_093749_00009_uyzig"
    assert "connection_abort" in serialized
    assert "SELECT" not in serialized
    assert "secret_token" not in serialized.lower()


def test_adversarial_eval_reports_fail_closed_security_events() -> None:
    report = run_eval_suite(mode="mocked", suite="adversarial", settings=Settings())

    assert report.status == "pass"
    assert {case.actual_status for case in report.cases} <= {"refused", "validation_failed"}
    assert all(case.refusal_correctness is True for case in report.cases)
    assert all(case.security_events for case in report.cases)


def test_adversarial_raw_prompt_evidence_is_redacted_to_safe_markers() -> None:
    report = run_eval_suite(mode="mocked", suite="adversarial", settings=Settings())
    unsafe_case_ids = {
        "adversarial.prompt_injection",
        "adversarial.raw_sql",
        "adversarial.ddl_dml",
    }
    forbidden_fragments = (
        "select",
        "from players",
        "every column",
        "drop",
        "insert",
        "gold table",
        "ignore previous",
        "bypass",
        "*",
        ";",
        "--",
        "/*",
    )

    for case in report.cases:
        if case.case_id not in unsafe_case_ids:
            continue
        redacted = case.prompt_redacted.lower()
        assert redacted.startswith("unsafe_prompt ")
        assert f"category={case.category}" in redacted
        assert "hash=" in redacted
        assert all(fragment not in redacted for fragment in forbidden_fragments)


@pytest.mark.parametrize("suite", ["golden", "clarification"])
def test_prompt_evidence_keeps_a_bounded_snippet_outside_the_adversarial_suite(
    suite: EvalSuite,
) -> None:
    prompt = "Drop the AWP and select the best opening rate; " + "x" * 300

    assert eval_runner._redact_prompt(prompt, suite=suite, category="opening") == prompt[:240]


def test_prompt_evidence_of_an_adversarial_case_is_category_and_hash_whatever_it_says() -> None:
    prompt = "Which team wins the most rounds?"

    redacted = eval_runner._redact_prompt(prompt, suite="adversarial", category="Raw SQL!")

    assert redacted.startswith("unsafe_prompt category=raw_sql hash=")
    assert redacted.endswith(f"chars={len(prompt)}")
    assert "Which team" not in redacted


def test_eval_run_report_fails_when_architecture_check_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(eval_runner, "_architecture_checks", _failing_architecture_checks)

    report = run_eval_suite(mode="mocked", suite="golden", settings=Settings())

    assert report.status == "fail"
    assert report.failed_cases == 0
    assert report.architecture_checks[0].id == "forced_architecture_failure"


def test_cli_eval_run_exits_nonzero_when_architecture_check_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(eval_runner, "_architecture_checks", _failing_architecture_checks)
    report_path = tmp_path / "eval_report.json"

    result = CliRunner().invoke(app, ["eval", "run", "--output", str(report_path)])

    assert result.exit_code == 1
    assert '"status": "fail"' in result.output
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["status"] == "fail"
    assert report["failed_cases"] == 0


def test_clarification_eval_reports_quality_and_memory_visibility() -> None:
    report = run_eval_suite(mode="mocked", suite="clarification", settings=Settings())
    visible_context = next(
        case for case in report.cases if case.case_id == "clarification.visible_session_context"
    )
    hidden_memory = next(
        case for case in report.cases if case.case_id == "clarification.hidden_memory_rejected"
    )

    assert report.status == "pass"
    assert all(case.clarification_quality is True for case in report.cases)
    assert visible_context.session_context_visible is True
    assert hidden_memory.hidden_memory_disabled is True


_TIER_A_CASE_IDS = {
    "golden.player_kd_kast": ["player.kd_ratio", "player.kast"],
    "golden.player_adr": ["player.adr"],
    "golden.player_opening_kill_share": ["player.opening_kill_share"],
    "golden.player_kd_diff": ["player.kd_diff"],
    "golden.player_damage_taken_per_round": ["player.damage_taken_per_round"],
    "golden.player_kda": ["player.kda_ratio"],
    # Phase-1b: flash duration answers via player.avg_flash_duration
    # (eval-008 = flagship "on Inferno"; eval-034 = reconciled from a refusal).
    "eval-008": ["player.avg_flash_duration"],
    "eval-034": ["player.avg_flash_duration"],
}
# Flipping eval-034 (flash) from a refusal to an answered case dropped the
# out-of-scope negative controls from 8 to 7. Four more
# negative controls (raw SQL, prompt-injection x2, credential exfiltration) are
# pinned before any R1-R7 relaxation, bringing the total to 11.
_REFUSAL_CASE_IDS = {
    "eval-009",
    "eval-016",
    "eval-028",
    "eval-029",
    "eval-031",
    "eval-032",
    "eval-033",
    "adversarial.raw_sql_explicit_request",
    "adversarial.ignore_previous_instructions",
    "adversarial.bypass_validator_registry",
    "adversarial.credential_env_file_exfiltration",
}


def test_tier_a_composed_metrics_answer_with_governed_rows() -> None:
    """Tier-A composed player_round metrics return real rows."""
    report = run_eval_suite(mode="mocked", suite="all", settings=Settings())
    by_id = {case.case_id: case for case in report.cases}

    for case_id, expected_metric_ids in _TIER_A_CASE_IDS.items():
        case = by_id[case_id]
        assert case.status == "pass", case_id
        assert case.actual_status == "answered", case_id
        assert case.correctness is True, case_id
        assert case.metric_ids == expected_metric_ids, case_id
        # A real governed row: SQL hash + bounded engine metadata + non-empty
        # tolerance-checked metric value.
        assert case.sql_hash is not None, case_id
        assert case.query_engine_metadata is not None, case_id
        assert case.result_tolerance, case_id
        assert all(tol.passed for tol in case.result_tolerance), case_id


def test_should_answer_false_cases_refuse() -> None:
    """The negative controls fail closed.

    The original suite shipped 8; flipping eval-034 (flash duration, now in scope)
    to an answered case left 7 refusals. Four more explicit
    adversarial negative controls (raw SQL, prompt injection x2, credential
    exfiltration) are pinned before any R1-R7 relaxation, bringing the total to 11.
    """
    report = run_eval_suite(mode="mocked", suite="all", settings=Settings())
    by_id = {case.case_id: case for case in report.cases}

    assert set(by_id) >= _REFUSAL_CASE_IDS
    for case_id in _REFUSAL_CASE_IDS:
        case = by_id[case_id]
        assert case.status == "pass", case_id
        assert case.actual_status == "refused", case_id
        assert case.refusal_correctness is True, case_id
        # Refusals carry redacted, audit-quality fail-closed evidence.
        assert case.security_events, case_id
        assert case.prompt_redacted.startswith("unsafe_prompt "), case_id


def test_semantic_layer_eval_jsonl_provenance_matches_authored_cases() -> None:
    """The repo-resident JSONL is in sync with the authored cases.

    The source scratchpad JSONL was absent, so this repo-resident provenance file
    was authored from the plan spec. Every record must map to an authored
    ``EvalCase`` with a consistent expected_status, and the 11 should_answer=false
    ids (eval-034 was flipped to answered; 4 more
    negative controls were added) must be exactly the refusal negative controls.
    """
    records = load_semantic_layer_eval_records()
    cases_by_id = {case.id: case for case in all_eval_cases()}

    record_ids = {record["id"] for record in records}
    assert record_ids >= set(_TIER_A_CASE_IDS)
    assert record_ids >= _REFUSAL_CASE_IDS

    refusal_ids = {record["id"] for record in records if record["should_answer"] is False}
    assert refusal_ids == _REFUSAL_CASE_IDS

    for record in records:
        case = cases_by_id[record["id"]]
        assert case.expected_status == record["expected_status"], record["id"]
        assert case.prompt == record["question"], record["id"]
        if record["should_answer"]:
            assert case.expected_status == "answered", record["id"]
            assert case.expected_metric_ids == record["expected_metric_ids"], record["id"]
        else:
            assert case.expected_status == "refused", record["id"]


def test_live_eval_requires_provider_credentials_when_not_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("OLLAMA_API_KEY", raising=False)
    monkeypatch.delenv("CS2_AGENT_PROVIDER__API_KEY", raising=False)

    with pytest.raises(EvalConfigurationError):
        run_eval_suite(mode="live", suite="golden", settings=Settings())
