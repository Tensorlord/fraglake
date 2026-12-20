"""The gold_v2 accepted values of ``event_state_capture_status`` are silver's enum.

``event_state_capture_status`` is passed through from silver
``event_state_availability`` (``int_round_capture_status`` COALESCEs a map
without an availability row to 'unavailable'). The expected set is written
down from the silver contract, not from gold code: ``silver/README.md``
"Event-State Availability Contract", status values ``captured``, ``partial``
and ``unavailable``. ``partial`` is a real, allowed value: an allowed exception
in ``allowed_missing_source_maps`` keeps status ``partial`` (2393150 m1/m3 of 2026-04-10), and a gold
list without it fails the window.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

GOLD_V2_MODELS_DIR = Path(__file__).resolve().parents[1] / "models" / "marts" / "gold_v2"

SILVER_CAPTURE_STATUS_VALUES = {"captured", "partial", "unavailable"}

COLUMN = "event_state_capture_status"

# Every gold_v2 model that carries the column with an accepted_values test.
MODELS_WITH_CAPTURE_STATUS = [
    ("schema_int_intermediates.yml", "int_round_capture_status"),
    ("schema_fact_economy_round.yml", "fact_economy_round"),
    ("schema_fact_player_round.yml", "fact_player_round"),
    ("schema_fact_team_round.yml", "fact_team_round"),
]


def _accepted_values(schema_file: str, model_name: str) -> list[list[str]]:
    schema = yaml.safe_load((GOLD_V2_MODELS_DIR / schema_file).read_text(encoding="utf-8"))
    (model,) = [m for m in schema["models"] if m["name"] == model_name]
    (column,) = [c for c in model["columns"] if c["name"] == COLUMN]
    return [
        test["accepted_values_windowed"]["arguments"]["values"]
        for test in column.get("tests", [])
        if isinstance(test, dict) and "accepted_values_windowed" in test
    ]


@pytest.mark.parametrize(("schema_file", "model_name"), MODELS_WITH_CAPTURE_STATUS)
def test_capture_status_accepted_values_are_the_silver_enum(schema_file, model_name):
    value_lists = _accepted_values(schema_file, model_name)
    assert len(value_lists) == 1, f"{model_name}.{COLUMN}: expected one accepted_values_windowed test"
    assert set(value_lists[0]) == SILVER_CAPTURE_STATUS_VALUES


def test_every_gold_v2_capture_status_accepted_values_test_is_checked():
    """A new model with the column and an accepted_values test must join the list above."""
    checked = set(MODELS_WITH_CAPTURE_STATUS)
    found = set()
    for schema_path in sorted(GOLD_V2_MODELS_DIR.glob("schema_*.yml")):
        schema = yaml.safe_load(schema_path.read_text(encoding="utf-8")) or {}
        for model in schema.get("models", []):
            for column in model.get("columns", []):
                if column.get("name") != COLUMN:
                    continue
                if any(
                    isinstance(test, dict) and "accepted_values_windowed" in test
                    for test in column.get("tests", [])
                ):
                    found.add((schema_path.name, model["name"]))
    assert found == checked
