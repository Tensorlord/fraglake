"""What one run does: the request the launcher validates and the supervisor executes."""

from __future__ import annotations

import dataclasses
import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from lake_runs import targets

KINDS = ("silver", "select", "gold", "silver-gold", "replay")
# The kinds that write the lake, window by window, and the kinds that build gold_v2.
WINDOW_KINDS = ("silver", "gold", "silver-gold")
GOLD_KINDS = ("gold", "silver-gold")
SELECT_MODES = ("incremental", "backfill")
SPEC_VERSION = 3

_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

Window = tuple[str, str]


class SpecError(ValueError):
    """The request of a run is incomplete or malformed."""


def parse_window(text: str) -> Window:
    """``YYYY-MM-DD`` (one day) or ``YYYY-MM-DD:YYYY-MM-DD`` (inclusive range)."""
    parts = text.split(":")
    if len(parts) > 2:
        raise SpecError(f"window {text!r} must be DATE or FROM:TO")
    window = (parts[0], parts[-1])
    check_window(window)
    return window


def check_window(window: Window) -> None:
    days = []
    for value in window:
        if not isinstance(value, str) or not _DATE.fullmatch(value):
            raise SpecError(f"window date {value!r} must be YYYY-MM-DD")
        try:
            days.append(date.fromisoformat(value))
        except ValueError as exc:
            raise SpecError(f"window date {value!r} is not a date") from exc
    if days[0] > days[1]:
        raise SpecError(f"window {window[0]}:{window[1]} ends before it starts")


@dataclass(frozen=True)
class RunSpec:
    run_id: str
    kind: str
    release: str
    windows: list[Window]
    scratch: str | None
    write_live: str | None
    silver_source: str | None
    select_mode: str | None
    gold_tests: bool
    # dbt threads of a run that builds gold (the host configuration); None for every other kind.
    dbt_threads: int | None
    # DuckDB of the run's steps; of a silver-gold run, of its silver steps.
    duckdb_threads: int
    duckdb_memory_limit: str
    # A silver-gold run only: the live gold_v2 prefix typed out, and DuckDB of its gold steps.
    write_live_gold: str | None = None
    gold_duckdb_threads: int | None = None
    gold_duckdb_memory_limit: str | None = None

    def validate(self) -> None:
        if self.kind not in KINDS:
            raise SpecError(f"unknown run kind {self.kind!r}")
        targets.check(
            self.kind, self.scratch, self.write_live, self.silver_source, self.write_live_gold
        )
        for window in self.windows:
            check_window(window)
        if self.kind in WINDOW_KINDS and not self.windows:
            raise SpecError(f"a {self.kind} run needs at least one --window")
        if self.kind == "select":
            if self.select_mode not in SELECT_MODES:
                raise SpecError(f"a select run needs --mode, one of {', '.join(SELECT_MODES)}")
            if len(self.windows) > 1:
                raise SpecError(
                    "a select run takes at most one --window (the limits of the selection)"
                )
        elif self.select_mode is not None:
            raise SpecError("--mode belongs to a select run")
        if self.kind == "replay" and self.windows:
            raise SpecError("a replay run judges the whole silver source and takes no --window")
        if self.gold_tests and self.kind not in GOLD_KINDS:
            raise SpecError("--test belongs to a gold or silver-gold run")
        if self.kind in GOLD_KINDS:
            if not isinstance(self.dbt_threads, int) or self.dbt_threads < 1:
                raise SpecError(f"a {self.kind} run needs a dbt thread count of 1 or more")
        elif self.dbt_threads is not None:
            raise SpecError("a dbt thread count belongs to a gold or silver-gold run")
        gold_duckdb = (self.gold_duckdb_threads, self.gold_duckdb_memory_limit)
        if self.kind == "silver-gold":
            if None in gold_duckdb:
                raise SpecError("a silver-gold run needs the DuckDB resources of its gold steps")
        elif gold_duckdb != (None, None):
            raise SpecError("DuckDB resources of gold steps belong to a silver-gold run")

    @property
    def write_prefix(self) -> str | None:
        """The prefix the run writes; of a silver-gold run, its silver."""
        return targets.write_prefix(self.kind, self.scratch, self.write_live)

    @property
    def gold_write_prefix(self) -> str | None:
        """The gold_v2 prefix of a silver-gold run; None for every other kind."""
        return targets.gold_write_prefix(self.kind, self.scratch, self.write_live_gold)

    def to_document(self) -> dict:
        return {"version": SPEC_VERSION, **dataclasses.asdict(self)}

    def write(self, path: Path) -> None:
        path.write_text(json.dumps(self.to_document(), indent=2) + "\n", encoding="utf-8")

    @classmethod
    def read(cls, path: Path) -> RunSpec:
        """Read and validate the spec file the launcher wrote."""
        document = json.loads(path.read_text(encoding="utf-8"))
        if document.pop("version", None) != SPEC_VERSION:
            raise SpecError(f"{path.name}: unsupported version")
        try:
            document["windows"] = [(start, end) for start, end in document["windows"]]
            spec = cls(**document)
        except (KeyError, TypeError, ValueError) as exc:
            raise SpecError(f"{path.name} does not describe a run") from exc
        spec.validate()
        return spec
