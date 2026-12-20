"""Tests for the package-relative prompt/template data loader."""

from __future__ import annotations

import pytest

from cs2_analytics_agent import prompt_data


def test_load_planner_system_instructions_matches_legacy_literal() -> None:
    text = prompt_data.load_planner_system_instructions()
    assert text.startswith("You convert CS2 analytics questions into governed metric calls.")
    assert text.endswith(
        "Never produce SQL, table names, DDL/DML, file paths, credentials, or registry mutations."
    )
    # No trailing newline: byte-identical to the original inline string literal.
    assert not text.endswith("\n")


def test_load_dashboard_system_instructions_matches_legacy_literal() -> None:
    text = prompt_data.load_dashboard_system_instructions()
    assert text.startswith("You design governed CS2 analytics dashboards.")
    assert text.endswith(
        "Do not emit legacy or shorthand widget fields such as metric_id, dimensions,\n"
        "aggregation, x_axis, y_axis, or sort_by at the widget top level."
    )
    assert not text.endswith("\n")


def test_load_dashboard_output_contract_has_expected_top_level_kinds() -> None:
    contract = prompt_data.load_dashboard_output_contract()
    assert set(contract) == {"dashboard_design", "clarification", "refusal"}
    assert contract["dashboard_design"]["kind"] == "dashboard_design"


def test_load_answer_composer_templates_has_expected_keys() -> None:
    templates = prompt_data.load_answer_composer_templates()
    # result_* keys were removed when compose_result moved to the clean
    # readable format (no JSON dump / caveats / execution lines).
    assert set(templates) == {
        "clarification_line",
        "clarification_options_suffix",
        "refusal_line",
        "error_line",
    }


@pytest.mark.parametrize(
    "loader_name",
    [
        "load_planner_system_instructions",
        "load_dashboard_system_instructions",
        "load_dashboard_output_contract",
        "load_answer_composer_templates",
    ],
)
def test_missing_data_file_is_a_boot_error(
    loader_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing/renamed data file must fail loudly (FileNotFoundError), never silently."""
    monkeypatch.setattr(prompt_data, "_PROMPTS_DIR", prompt_data._PROMPTS_DIR / "does_not_exist")
    monkeypatch.setattr(prompt_data, "_ANSWERS_DIR", prompt_data._ANSWERS_DIR / "does_not_exist")
    loader = getattr(prompt_data, loader_name)
    with pytest.raises(FileNotFoundError):
        loader()
