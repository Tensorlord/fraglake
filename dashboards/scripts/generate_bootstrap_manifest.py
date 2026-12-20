#!/usr/bin/env python3
"""Derive the topologically ordered bootstrap manifest for evidence_views_duckdb.

DuckDB binds view references at ``CREATE VIEW`` time (unlike Trino, which
re-resolves on each query), so a view that reads another view (e.g.
``v_player_round_combat`` selects from ``v_team_round_combat``) MUST be
created after its dependency or the ``CREATE VIEW`` statement fails.

This script:
1. Parses every ``dashboards/sql/evidence_views_duckdb/gold/*.sql`` file
   (the delta_scan layer -- no inter-dependencies, order-independent).
2. Parses every ``dashboards/sql/evidence_views_duckdb/v_*.sql`` file and
   extracts its ``evidence_views.v_<name>`` references to build a
   view -> view dependency graph (the ``views`` section, schema
   ``evidence_views``).
3. Parses every ``dashboards/sql/evidence_views_duckdb/agent_*.sql``
   file the same way (the ``agent_views`` section, schema ``agent``) -- these
   are thin governed-namespace aliases over the ``views`` layer (e.g.
   ``agent.agent_player_round`` selects from ``evidence_views.v_player_round_combat``),
   so they depend on ``views`` entries and are emitted as their own section
   rather than folded into ``views`` (which several tests pin to the strict
   evidence_views v_* file set/count).
4. Runs Kahn's algorithm to produce a topological order per section.
5. MERGES ``gold`` + ``views`` + ``agent_views`` into
   ``dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json``, preserving
   any other top-level sections already present (e.g. the ``gold_powerbi_*`` /
   ``contract_views`` / ``gold_ml_base`` sections written by
   ``gold_powerbi_duckdb_port.py``) -- this script no longer blindly overwrites
   the whole file, so it is safe to run independently of that script's order.
6. Raises if a cycle is detected (would mean a genuine circular view
   definition, which is impossible to bootstrap on DuckDB).

Re-run this whenever a view's dependency set changes; it is deterministic
(ties broken by view name) so the emitted manifest is stable across runs.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PORTED_DIR = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"
GOLD_DIR = PORTED_DIR / "gold"
MANIFEST_PATH = PORTED_DIR / "bootstrap_manifest.json"

_VIEW_REF_RE = re.compile(r"\bevidence_views\.(v_[a-z0-9_]+)\b")

# Physical gold marts named for the table itself rather than the
# gold_ prefix (e.g. agent_team_rank_asof.sql, a delta_scan wrapper over the
# physical gold.agent_team_rank_asof Delta table). Deliberately an EXPLICIT
# allowlist, not a bare `*.sql` glob: a bare glob would silently auto-promote
# any future stray/experimental .sql file dropped into this directory into a
# 'gold' bootstrap-manifest entry. Extend this set (a reviewed, disclosed
# choice) when a new non-gold_-prefixed delta_scan leaf lands.
_EXTRA_GOLD_LEAF_STEMS = {"agent_team_rank_asof"}


def build_gold_entries() -> list[dict]:
    """Every gold_*.sql file in the gold/ delta_scan-leaf directory, plus the
    explicit _EXTRA_GOLD_LEAF_STEMS allowlist above, becomes a 'gold' manifest
    entry. All entries in this directory are delta_scan leaves with no
    inter-dependencies regardless of naming, so ordering semantics are
    unaffected either way -- only which .sql files get auto-promoted."""
    entries = []
    for path in sorted(GOLD_DIR.glob("*.sql")):
        name = path.stem
        if not (name.startswith("gold_") or name in _EXTRA_GOLD_LEAF_STEMS):
            continue
        entries.append(
            {
                "schema": "gold",
                "name": name,
                "file": f"gold/{path.name}",
                "depends_on": [],
            }
        )
    return entries


def _build_view_graph(glob_pattern: str) -> dict[str, set[str]]:
    graph: dict[str, set[str]] = {}
    for path in sorted(PORTED_DIR.glob(glob_pattern)):
        name = path.stem
        text = path.read_text(encoding="utf-8")
        refs = {ref for ref in _VIEW_REF_RE.findall(text) if ref != name}
        graph[name] = refs
    return graph


def build_view_graph() -> dict[str, set[str]]:
    return _build_view_graph("v_*.sql")


def build_agent_view_graph() -> dict[str, set[str]]:
    """Thin agent-namespace alias views (``agent_*.sql``); their only
    references are into the ``evidence_views`` schema built by ``build_view_graph``
    above, so this reuses the same reference regex."""
    return _build_view_graph("agent_*.sql")


def topological_order(graph: dict[str, set[str]]) -> list[str]:
    # Deps that reference a node OUTSIDE this graph (e.g. an agent_views entry
    # pointing at a v_* name that only exists in the views graph) are treated as
    # already satisfied here -- cross-section ordering is guaranteed by manifest
    # LAYER order (views before agent_views), not by this function.
    remaining = {name: set(deps) & set(graph) for name, deps in graph.items()}
    ordered: list[str] = []
    while remaining:
        # Ready = no unresolved dependencies. Sort by name for determinism.
        ready = sorted(name for name, deps in remaining.items() if not deps)
        if not ready:
            cycle_members = sorted(remaining)
            raise RuntimeError(
                f"cycle detected in evidence_views dependency graph among: {cycle_members}"
            )
        ordered.extend(ready)
        for name in ready:
            del remaining[name]
        for deps in remaining.values():
            deps.difference_update(ready)
    return ordered


def _build_entries(schema: str, graph: dict[str, set[str]], order: list[str]) -> list[dict]:
    entries = []
    for name in order:
        entries.append(
            {
                "schema": schema,
                "name": name,
                "file": f"{name}.sql",
                "depends_on": sorted(graph[name]),
            }
        )
    return entries


def build_view_entries(graph: dict[str, set[str]], order: list[str]) -> list[dict]:
    return _build_entries("evidence_views", graph, order)


def build_agent_view_entries(graph: dict[str, set[str]], order: list[str]) -> list[dict]:
    return _build_entries("agent", graph, order)


def main() -> None:
    gold_entries = build_gold_entries()
    graph = build_view_graph()
    order = topological_order(graph)
    view_entries = build_view_entries(graph, order)

    agent_graph = build_agent_view_graph()
    agent_order = topological_order(agent_graph)
    agent_view_entries = build_agent_view_entries(agent_graph, agent_order)

    existing_manifest: dict = {}
    if MANIFEST_PATH.exists():
        existing_manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))

    manifest = dict(existing_manifest)
    manifest["$schema_note"] = (
        "Topologically ordered DuckDB bootstrap manifest for the evidence views. "
        "'gold' entries have no inter-dependencies (delta_scan leaves) and may run in "
        "any order, but must all run before 'views'. 'views' is strictly ordered: "
        "a view's 'depends_on' entries all appear earlier in the list, satisfying "
        "DuckDB's create-time view-reference binding. 'agent_views' is a "
        "thin governed-namespace alias layer over 'views' -- it must run after 'views' "
        "and is a SEPARATE section (not folded into 'views') so the strict evidence_views "
        "v_* file-set invariants elsewhere stay unaffected."
    )
    manifest["gold"] = gold_entries
    manifest["views"] = view_entries
    manifest["agent_views"] = agent_view_entries

    MANIFEST_PATH.write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    print(
        f"wrote {MANIFEST_PATH} with {len(gold_entries)} gold entries, "
        f"{len(view_entries)} view entries, {len(agent_view_entries)} agent_views entries"
    )
    for i, name in enumerate(order, start=1):
        print(f"  {i:2d}. {name}  depends_on={sorted(graph[name])}")
    for i, name in enumerate(agent_order, start=1):
        print(f"  agent {i}. {name}  depends_on={sorted(agent_graph[name])}")


if __name__ == "__main__":
    main()
