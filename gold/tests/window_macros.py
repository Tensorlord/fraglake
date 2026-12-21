"""Render the gold SQL macros that read the build window, outside dbt.

dbt hands the window to the macros through ``DBT_WINDOW_START_DATE`` /
``DBT_WINDOW_END_DATE`` (``macros/gold_window.sql``). Tests that render a model or a macro
with plain jinja2 install the same names here, from the ``window_start_date`` /
``window_end_date`` dictionary the test already holds, so the macros run unchanged.
"""

from __future__ import annotations

from pathlib import Path
from typing import Mapping

from jinja2 import Environment

_MACROS = Path(__file__).resolve().parents[1] / "macros"
_ENV_NAMES = {
    "window_start_date": "DBT_WINDOW_START_DATE",
    "window_end_date": "DBT_WINDOW_END_DATE",
}


class _Exceptions:
    @staticmethod
    def raise_compiler_error(message: str) -> None:
        raise RuntimeError(message)


def macro_source(*names: str) -> str:
    """The text of the named macro files, preceded by ``gold_window.sql`` they build on."""
    return "\n".join((_MACROS / name).read_text(encoding="utf-8") for name in ("gold_window.sql", *names))


def install_window(env: Environment, window: Mapping[str, str] | None) -> None:
    """Give ``env`` what dbt gives a compiling node: ``execute``, ``env_var`` holding the
    window (none when ``window`` is None or empty) and ``exceptions``."""
    environ = {_ENV_NAMES[key]: value for key, value in (window or {}).items() if key in _ENV_NAMES}
    env.globals["execute"] = True
    env.globals["env_var"] = lambda name, default=None: environ.get(name, default)
    env.globals["exceptions"] = _Exceptions
    env.globals.setdefault("var", lambda name, default=None: default)
