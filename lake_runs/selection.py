"""The dates a select run chose, read from the selector's output for the run's status.

``python -m pipeline.window_selection`` (``silver/pipeline/window_selection.py``) prints its result
as one line ``SILVER_SELECTION_JSON={"mode": ..., "dates": [...], "ranges": [[from, to], ...],
"released_matches": [match_id, ...]}``; the matches released from deferral stay in the log. The supervisor reads that line from the step's log, after redaction, and records the ranges in
``status.json`` as ``selection``: ``[{"from": "YYYY-MM-DD", "to": "YYYY-MM-DD"}, ...]``, inclusive.
"""

from __future__ import annotations

import json

from lake_runs.spec import SpecError, check_window

OUTPUT_PREFIX = "SILVER_SELECTION_JSON="


class SelectionError(ValueError):
    """The selector's output holds no single, valid selection."""


def parse(log_text: str) -> list[dict[str, str]]:
    """The ranges of the one ``SILVER_SELECTION_JSON=`` line in ``log_text``."""
    lines = [line for line in log_text.splitlines() if line.startswith(OUTPUT_PREFIX)]
    if len(lines) != 1:
        raise SelectionError(
            f"the selector printed {len(lines)} {OUTPUT_PREFIX} lines, expected exactly 1"
        )
    try:
        payload = json.loads(lines[0][len(OUTPUT_PREFIX) :])
    except ValueError as exc:
        raise SelectionError(f"the {OUTPUT_PREFIX} line is not valid JSON: {exc}") from exc
    ranges = payload.get("ranges") if isinstance(payload, dict) else None
    if not isinstance(ranges, list):
        raise SelectionError(f"the {OUTPUT_PREFIX} line has no list of ranges")
    selection = []
    for pair in ranges:
        if not isinstance(pair, list) or len(pair) != 2:
            raise SelectionError(f"selected range {pair!r} is not [from, to]")
        try:
            check_window((pair[0], pair[1]))
        except SpecError as exc:
            raise SelectionError(f"selected range {pair!r}: {exc}") from exc
        selection.append({"from": pair[0], "to": pair[1]})
    return selection
