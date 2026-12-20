from __future__ import annotations

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
# GitHub workflows live in the monorepo's .github/, one level above ml/.
MONOREPO_ROOT = REPO_ROOT.parent
ACTIVE_V2_TARGETS = (
    "team_pick_unordered_v2",
    "team_pick_ordered_v2",
    "leftover_v2",
)
RETIRED_TARGETS = ("occurrence", "decider", "ordered_matrix")


def _read_repo_file(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


def test_release_workflow_promotes_only_v2_targets() -> None:
    workflow_text = (MONOREPO_ROOT / ".github" / "workflows" / "map_prediction_release.yml").read_text(encoding="utf-8")

    assert "promote_v2_model.py" in workflow_text
    assert "promote_model.py" not in workflow_text
    for target in ACTIVE_V2_TARGETS:
        assert f"- {target}" in workflow_text
    for target in RETIRED_TARGETS:
        assert f"- {target}" not in workflow_text


def test_model_io_examples_are_active_v2_only() -> None:
    examples_text = _read_repo_file("map_prediction_model/docs/model_io_examples.json")

    for target in ACTIVE_V2_TARGETS:
        assert target in examples_text
    retired_example_tokens = (
        "p_occurrence",
        "p_decider",
        "occurrence_rank",
        "decider_rank",
        "ordered_response_example",
    )
    for token in retired_example_tokens:
        assert token not in examples_text


def test_readme_default_examples_use_v2_targets_only() -> None:
    readme_text = _read_repo_file("map_prediction_model/README.md")

    assert "--targets team_pick_unordered_v2" in readme_text
    assert "--targets occurrence,decider" not in readme_text
    assert "promote_v2_model.py" in readme_text
    assert "promote_model.py" not in readme_text
    assert "model_family_retired" in readme_text
