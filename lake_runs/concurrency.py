"""Which lake runs may run at once on one host.

Runs of one kind may run beside each other, up to the number the host configuration allows: each
takes its own memory cap. Two runs that write the same prefix must not share a date. A window
replaces the partitions of its dates, and a writer that loses a commit to the other one retries, so
the later run would silently replace the earlier one's rows of a shared date. A ``silver-gold`` run
writes two prefixes and both count; its gold tables too are written by window, partitioned by date,
except ``held_maps``, which every window rewrites as a whole, with its own check of the table version.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from lake_runs.spec import RunSpec


def _share_a_date(windows: Sequence[Sequence[str]], others: Sequence[Sequence[str]]) -> bool:
    """Whether two lists of inclusive ``(from, to)`` ISO date windows overlap."""
    return any(
        start <= other_end and other_start <= end
        for start, end in windows
        for other_start, other_end in others
    )


def refusal(spec: RunSpec, active: Mapping[str, Mapping], limit: int) -> str | None:
    """Why ``spec`` may not start beside the running runs, ``None`` when it may.

    ``active`` holds the status document of every running run by run id; ``limit`` is the number of
    runs that may run at once.
    """
    if not active:
        return None
    names = ", ".join(sorted(active))
    if len(active) >= limit:
        return f"{len(active)} lake run(s) already running on this host ({names}), at most {limit} at once"
    others = sorted(run_id for run_id, run in active.items() if run["kind"] != spec.kind)
    if others:
        return (
            f"a lake run of another kind is running on this host ({', '.join(others)}): "
            f"only {spec.kind} runs may run beside each other"
        )
    written = {spec.write_prefix, spec.gold_write_prefix} - {None}
    for run_id, run in sorted(active.items()):
        shared = written & {run["write_prefix"], run.get("gold_write_prefix")}
        if shared and _share_a_date(spec.windows, run["windows"]):
            prefixes = ", ".join(sorted(shared))
            return f"running lake run {run_id} writes {prefixes} for dates of this request"
    return None
