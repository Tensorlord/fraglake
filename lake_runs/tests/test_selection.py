"""The selection of a select run: the date ranges on the selector's ``SILVER_SELECTION_JSON=`` line."""

from __future__ import annotations

import importlib.util
import json
import sys

import pytest

from lake_runs import selection
from lake_runs.tests.conftest import REPO_ROOT


def _line(payload) -> str:
    return selection.OUTPUT_PREFIX + json.dumps(payload)


def _payload(**overrides) -> dict:
    payload = {
        "mode": "incremental",
        "dates": ["2026-04-01", "2026-04-02", "2026-04-03", "2026-04-11"],
        "ranges": [["2026-04-01", "2026-04-03"], ["2026-04-11", "2026-04-11"]],
    }
    payload.update(overrides)
    return payload


def _log(*lines: str) -> str:
    return "\n".join(["INFO reading bronze round_events", *lines, "INFO done"]) + "\n"


def test_the_ranges_of_the_line_become_from_to_pairs():
    assert selection.parse(_log(_line(_payload()))) == [
        {"from": "2026-04-01", "to": "2026-04-03"},
        {"from": "2026-04-11", "to": "2026-04-11"},
    ]


def test_a_line_that_also_lists_released_matches_is_accepted():
    line = _line(_payload(released_matches=[2390001, 2390002]))

    assert selection.parse(_log(line)) == [
        {"from": "2026-04-01", "to": "2026-04-03"},
        {"from": "2026-04-11", "to": "2026-04-11"},
    ]


def test_a_selection_without_dates_is_empty():
    assert selection.parse(_log(_line(_payload(dates=[], ranges=[])))) == []


def test_a_log_without_the_line_is_an_error_naming_it():
    with pytest.raises(selection.SelectionError, match="SILVER_SELECTION_JSON="):
        selection.parse(_log())


def test_two_lines_are_an_error():
    with pytest.raises(selection.SelectionError, match="2"):
        selection.parse(_log(_line(_payload()), _line(_payload(ranges=[]))))


def test_malformed_json_is_an_error():
    with pytest.raises(selection.SelectionError, match="JSON"):
        selection.parse(_log(selection.OUTPUT_PREFIX + '{"ranges": [["2026-04-01", '))


@pytest.mark.parametrize(
    "payload",
    [
        ["2026-04-01", "2026-04-03"],
        _payload(ranges=None),
        {"mode": "incremental", "dates": []},
        _payload(ranges=[["2026-04-01"]]),
        _payload(ranges=[["2026-04-01", "2026-04-02", "2026-04-03"]]),
        _payload(ranges=["2026-04-01:2026-04-03"]),
        _payload(ranges=[["2026-04-01", "2026-13-01"]]),
        _payload(ranges=[["20260401", "20260403"]]),
        _payload(ranges=[["2026-04-03", "2026-04-01"]]),
        _payload(ranges=[[20260401, 20260403]]),
    ],
)
def test_a_line_that_does_not_hold_valid_ranges_is_an_error(payload):
    with pytest.raises(selection.SelectionError):
        selection.parse(_log(_line(payload)))


def test_the_prefix_is_the_one_the_selector_prints(monkeypatch):
    path = REPO_ROOT / "silver" / "pipeline" / "window_selection.py"
    module_spec = importlib.util.spec_from_file_location("silver_window_selection", path)
    module = importlib.util.module_from_spec(module_spec)
    monkeypatch.setitem(sys.modules, module_spec.name, module)
    module_spec.loader.exec_module(module)

    assert module.SELECTION_OUTPUT_PREFIX == selection.OUTPUT_PREFIX
