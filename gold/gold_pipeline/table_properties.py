"""Delta table properties of the gold_v2 tables, and the command that sets them on existing tables.

Every gold_v2 table carries ``delta.checkpointInterval = 10``. delta-rs writes a checkpoint after
every 100th commit unless the table says otherwise. A gold run commits to a table at least once
per window, so a table drifted to 60-117 JSON commits past its last checkpoint, and every load
and every write of it replayed them over the network. A checkpoint every 10 commits bounds that
replay to at most 9 JSON commits.

New tables get the property when ``write_gold_delta`` creates them
(:func:`configuration_for_new_table`). Tables that already exist get it once from this module's
command. Reads are unaffected: the property changes nothing in the data or the schema.

The command touches this one property and nothing else: it commits
``set_table_properties({"delta.checkpointInterval": "10"})``, which leaves every other table
property as it is, and it commits nothing on a table that already has the value (running it twice
is the same as running it once).

Usage (credentials come from the shared lake contract environment, as for every gold command):

    # Dry run (the default): list every gold_v2 table and what the command would change.
    python -m gold_pipeline.table_properties

    # Same for chosen tables only.
    python -m gold_pipeline.table_properties --table fact_clutch --table fact_economy_round

    # Set the property on the tables that lack it (one metadata-only commit per table).
    python -m gold_pipeline.table_properties --apply

    # A table named by its full location instead of by layer and name (repeatable).
    python -m gold_pipeline.table_properties --path s3://bucket/prefix/fact_clutch --apply

Each table prints one line: its name, the value it has now (``unset`` when absent), and the
outcome: ``ok`` (already set), ``would set`` (dry run), ``set`` (changed) or ``FAILED``. The last
line is a summary. Exit code 0 when every table ends at the wanted value (or, in a dry run, when
the listing succeeded); 1 when a table could not be read, written or verified.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

from cs_platform_common.lake_access import writer_post_commit_properties

CHECKPOINT_INTERVAL_PROPERTY = "delta.checkpointInterval"
CHECKPOINT_INTERVAL = "10"

_UNSET = "unset"


def configuration_for_new_table() -> dict[str, str]:
    """The table properties a gold_v2 table is created with (a fresh dict on every call)."""
    return {CHECKPOINT_INTERVAL_PROPERTY: CHECKPOINT_INTERVAL}


@dataclass(frozen=True)
class TableResult:
    """Outcome of the command for one table."""

    target: str
    before: str | None
    after: str | None
    outcome: str  # "ok", "would set", "set" or "FAILED"
    error: str | None = None


def current_checkpoint_interval(
    table_uri: str, storage_options: Mapping[str, str] | None
) -> str | None:
    """The table's ``delta.checkpointInterval``, or ``None`` when the property is absent."""
    from deltalake import DeltaTable

    table = DeltaTable(table_uri, storage_options=dict(storage_options or {}))
    return table.metadata().configuration.get(CHECKPOINT_INTERVAL_PROPERTY)


def set_checkpoint_interval(
    table_uri: str, storage_options: Mapping[str, str] | None, *, apply: bool
) -> TableResult:
    """Bring one table to ``delta.checkpointInterval = 10``; with ``apply=False`` only report.

    A table that already has the value gets no commit. Any failure is returned in the result
    (outcome ``FAILED``), not raised, so one unreadable table does not hide the others.
    """
    from deltalake import DeltaTable

    options = dict(storage_options or {})
    try:
        before = current_checkpoint_interval(table_uri, options)
        if before == CHECKPOINT_INTERVAL:
            return TableResult(table_uri, before, before, "ok")
        if not apply:
            return TableResult(table_uri, before, before, "would set")
        table = DeltaTable(table_uri, storage_options=options)
        table.alter.set_table_properties(
            {CHECKPOINT_INTERVAL_PROPERTY: CHECKPOINT_INTERVAL},
            post_commithook_properties=writer_post_commit_properties(),
        )
        after = current_checkpoint_interval(table_uri, options)
        if after != CHECKPOINT_INTERVAL:
            return TableResult(
                table_uri, before, after, "FAILED", f"value after the commit is {after!r}"
            )
        return TableResult(table_uri, before, after, "set")
    except Exception as exc:  # noqa: BLE001 - reported per table, never raised
        return TableResult(table_uri, None, None, "FAILED", f"{type(exc).__name__}: {exc}")


def set_checkpoint_interval_on_tables(
    table_uris: Sequence[str], storage_options: Mapping[str, str] | None, *, apply: bool
) -> list[TableResult]:
    """:func:`set_checkpoint_interval` for each table, in order."""
    return [set_checkpoint_interval(uri, storage_options, apply=apply) for uri in table_uris]


def _display(value: str | None) -> str:
    return _UNSET if value is None else value


def format_result(result: TableResult) -> str:
    """One output line: ``<outcome>  <value now> -> <wanted value>  <table>``."""
    line = f"{result.outcome:<9} {_display(result.before):>5} -> {CHECKPOINT_INTERVAL}  {result.target}"
    if result.error:
        line += f"  ({result.error})"
    return line


def summarize(results: Sequence[TableResult], *, apply: bool) -> str:
    """The closing line of the command's output."""
    counts = {name: sum(1 for r in results if r.outcome == name) for name in ("ok", "would set", "set", "FAILED")}
    text = (
        f"{len(results)} table(s): {counts['ok']} already at {CHECKPOINT_INTERVAL}, "
        f"{counts['set']} set, {counts['would set']} would be set, {counts['FAILED']} failed."
    )
    if not apply and counts["would set"]:
        text += " Dry run: no table was changed. Run again with --apply to set the property."
    return text


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m gold_pipeline.table_properties",
        description=(
            f"Set {CHECKPOINT_INTERVAL_PROPERTY}={CHECKPOINT_INTERVAL} on existing gold_v2 tables. "
            "Dry run unless --apply is given. Changes no other table property."
        ),
    )
    parser.add_argument(
        "--table",
        dest="tables",
        action="append",
        default=[],
        metavar="NAME",
        help="gold_v2 table name (repeatable). Default when no --table and no --path is given: every gold_v2 table.",
    )
    parser.add_argument(
        "--path",
        dest="paths",
        action="append",
        default=[],
        metavar="URI",
        help="Full table location, s3:// or local (repeatable).",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        default=False,
        help="Commit the property. Without it the command only reports what it would change.",
    )
    return parser


def resolve_targets(
    tables: Sequence[str],
    paths: Sequence[str],
    *,
    list_tables: Callable[[], list[str]] | None = None,
) -> list[str]:
    """Table locations to process: the ``--path`` values, then the named or all gold_v2 tables."""
    from gold_pipeline.pinned_reads import GOLD_V2_LAYER, enumerate_layer_tables, pinned_delta_path

    targets = list(paths)
    names = list(tables)
    if not names and not targets:
        names = (list_tables or (lambda: enumerate_layer_tables(layer=GOLD_V2_LAYER)))()
    targets.extend(pinned_delta_path(name, layer=GOLD_V2_LAYER) for name in names)
    return targets


def main(
    argv: Sequence[str] | None = None,
    *,
    storage_options: Mapping[str, str] | None = None,
    list_tables: Callable[[], list[str]] | None = None,
) -> int:
    """Run the command; ``storage_options`` and ``list_tables`` let a caller supply its own."""
    args = _build_parser().parse_args(argv)
    if storage_options is None:
        from gold_pipeline.delta_writer import get_storage_options

        storage_options = get_storage_options()
    targets = resolve_targets(args.tables, args.paths, list_tables=list_tables)
    if not targets:
        print("no gold_v2 table found")
        return 1
    mode = "apply" if args.apply else "dry run"
    print(f"{CHECKPOINT_INTERVAL_PROPERTY}={CHECKPOINT_INTERVAL} on {len(targets)} table(s) ({mode})")
    results: list[TableResult] = []
    for target in targets:
        result = set_checkpoint_interval(target, storage_options, apply=args.apply)
        results.append(result)
        print(format_result(result), flush=True)
    print(summarize(results, apply=args.apply))
    return 1 if any(r.outcome == "FAILED" for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
