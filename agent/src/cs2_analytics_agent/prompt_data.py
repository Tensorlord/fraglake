"""Package-relative loader for externalized prompt/template data files.

Provider system prompts, the dashboard output-contract schema, and the
``AnswerComposer`` format strings were previously Python string / dict literals
inline in ``planner.py`` and ``dashboard_tool.py``. They now live as data files
packaged under ``cs2_analytics_agent/data/{prompts,answers}/`` -- the wheel
packages the whole ``src/cs2_analytics_agent`` tree (``pyproject.toml``
``[tool.hatch.build.targets.wheel] packages``), so these files ship with every
install. Loading is package-relative to this module's own directory, following
the precedent in ``evals/datasets.py`` (``Path(__file__).resolve().parent /
"data" / ...``).

Boot-failure contract
----------------------
Every loader below is called at IMPORT TIME by ``planner.py`` /
``dashboard_tool.py`` module-level assignments (e.g. ``SYSTEM_INSTRUCTIONS =
load_planner_system_instructions()``). A missing or corrupt data file therefore
raises ``FileNotFoundError`` / ``json.JSONDecodeError`` during module import --
before the API app, CLI, or MCP server can serve a single request. There is no
silent fallback to an inline default.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

_DATA_DIR = Path(__file__).resolve().parent / "data"
_PROMPTS_DIR = _DATA_DIR / "prompts"
_ANSWERS_DIR = _DATA_DIR / "answers"


def _read_text(path: Path) -> str:
    """Read a UTF-8 text data file, removing the final trailing newline.

    Source files are stored with a trailing newline (standard text-file
    convention); this removes exactly that one newline to reconstruct the
    original no-trailing-newline Python string literal byte-for-byte.
    """
    text = path.read_text(encoding="utf-8")
    if text.endswith("\n"):
        return text[:-1]
    return text


def _read_json(path: Path) -> Any:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def load_planner_system_instructions() -> str:
    """Load the planner's provider system prompt (formerly ``planner.SYSTEM_INSTRUCTIONS``)."""
    return _read_text(_PROMPTS_DIR / "planner_system_instructions.txt")


def load_dashboard_system_instructions() -> str:
    """Load the dashboard designer's system prompt.

    Formerly ``dashboard_tool.SYSTEM_INSTRUCTIONS``.
    """
    return _read_text(_PROMPTS_DIR / "dashboard_system_instructions.txt")


def load_dashboard_output_contract() -> dict[str, Any]:
    """Load the dashboard output-contract schema (formerly ``_DASHBOARD_OUTPUT_CONTRACT``)."""
    return dict(_read_json(_PROMPTS_DIR / "dashboard_output_contract.json"))


def load_answer_composer_templates() -> dict[str, str]:
    """Load the ``DefaultAnswerComposer`` format-string templates."""
    return dict(_read_json(_ANSWERS_DIR / "answer_composer_templates.json"))
