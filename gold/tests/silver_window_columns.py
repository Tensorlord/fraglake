"""Columns the gold_v2 int models read from each prefetched silver table.

``columns_read_from_silver_window`` parses compiled model SQL with DuckDB's own SQL parser
(``json_serialize_sql``: no database, no network) and returns, per ``silver_window`` table, the
columns the SQL references through it. A column reference is attributed through the table alias of
its ``FROM`` or ``JOIN``; an unqualified reference counts for the table only when it is the one
source of its query, and one that could belong to several sources is reported as ambiguous instead
of guessed. ``SELECT *`` and ``COLUMNS(...)`` over a prefetched table are reported too: the
prefetch reads a column list, so a model that took every column would silently see fewer.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field

SILVER_WINDOW_SCHEMA = "silver_window"
_NODE_TYPES = {"SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE", "CTE_NODE"}


@dataclass
class SilverWindowUsage:
    """What one or more compiled models read from the prefetched tables."""

    columns: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    tables_read: set[str] = field(default_factory=set)
    # (table, how) for a star or a COLUMNS(...) expression over a prefetched table.
    wildcards: list[tuple[str, str]] = field(default_factory=list)
    # (column, candidate tables) for an unqualified column of a query with several sources.
    ambiguous: list[tuple[str, tuple[str, ...]]] = field(default_factory=list)
    # Tables read by a query whose WHERE has no lower and upper bound on their ``match_date``.
    unfiltered: list[str] = field(default_factory=list)

    def merge(self, other: SilverWindowUsage) -> None:
        for table, names in other.columns.items():
            self.columns[table] |= names
        self.tables_read |= other.tables_read
        self.wildcards += other.wildcards
        self.ambiguous += other.ambiguous
        self.unfiltered += other.unfiltered


def columns_read_from_silver_window(sql: str, connection) -> SilverWindowUsage:
    """Parse ``sql`` with ``connection`` (any DuckDB connection) and collect its silver_window reads."""
    raw = connection.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0]
    parsed = json.loads(raw)
    if parsed.get("error"):
        raise ValueError(f"DuckDB could not parse the SQL: {parsed.get('error_message')}")
    usage = SilverWindowUsage()
    for statement in parsed["statements"]:
        _node(statement["node"], [], usage)
    return usage


def _is_node(value: object) -> bool:
    return isinstance(value, dict) and isinstance(value.get("type"), str) and value["type"] in _NODE_TYPES


def _node(node: dict, outer: list[dict], usage: SilverWindowUsage) -> None:
    for entry in node.get("cte_map", {}).get("map", []):
        _node(entry["value"]["query"]["node"], outer, usage)
    if node["type"] != "SELECT_NODE":
        for side in ("left", "right"):
            if side in node:
                _node(node[side], outer, usage)
        _walk(node.get("modifiers", []), outer, usage, set())
        return

    scope: dict[str, tuple[str, str]] = {}
    conditions: list[dict] = []
    _from(node.get("from_table"), scope, conditions, outer, usage)
    chain = [scope, *outer]
    for alias, (schema, table) in scope.items():
        if schema == SILVER_WINDOW_SCHEMA and _window_bounds(
            node.get("where_clause"), alias, len(scope) == 1
        ) != {"lower", "upper"}:
            usage.unfiltered.append(table)
    select_aliases = {
        item["alias"].lower()
        for item in node.get("select_list", [])
        if isinstance(item, dict) and item.get("alias")
    }
    for key, value in node.items():
        if key in ("cte_map", "from_table", "type"):
            continue
        _walk(value, chain, usage, select_aliases)
    for condition in conditions:
        _walk(condition, chain, usage, set())


def _from(
    table: dict | None,
    scope: dict[str, tuple[str, str]],
    conditions: list[dict],
    outer: list[dict],
    usage: SilverWindowUsage,
) -> None:
    if not table:
        return
    kind = table["type"]
    if kind == "BASE_TABLE":
        name = table["table_name"].lower()
        schema = table["schema_name"].lower()
        alias = (table["alias"] or table["table_name"]).lower()
        scope[alias] = (schema, name)
        if schema == SILVER_WINDOW_SCHEMA:
            usage.tables_read.add(name)
    elif kind == "JOIN":
        _from(table["left"], scope, conditions, outer, usage)
        _from(table["right"], scope, conditions, outer, usage)
        if table.get("condition"):
            conditions.append(table["condition"])
    elif kind == "SUBQUERY":
        scope[(table["alias"] or "").lower()] = ("", "")
        _node(table["subquery"]["node"], outer, usage)
    else:
        # A table function or a value list: a source that is not a prefetched table.
        scope[(table.get("alias") or kind).lower()] = ("", "")
        _walk({k: v for k, v in table.items() if k != "type"}, outer, usage, set())


def _walk(value: object, chain: list[dict], usage: SilverWindowUsage, select_aliases: set[str]) -> None:
    if isinstance(value, list):
        for item in value:
            _walk(item, chain, usage, select_aliases)
        return
    if not isinstance(value, dict):
        return
    if _is_node(value):
        _node(value, chain, usage)
        return
    kind = value.get("class")
    if kind == "COLUMN_REF":
        _column(value["column_names"], chain, usage, select_aliases)
        return
    if kind == "STAR":
        _star(value, chain, usage)
    for child in value.values():
        _walk(child, chain, usage, select_aliases)


def _silver_window_tables(scope: dict[str, tuple[str, str]]) -> list[str]:
    return [name for schema, name in scope.values() if schema == SILVER_WINDOW_SCHEMA]


def _conjuncts(expression: dict | None) -> list[dict]:
    if not expression:
        return []
    if expression.get("type") == "CONJUNCTION_AND":
        return [part for child in expression["children"] for part in _conjuncts(child)]
    return [expression]


def _has_column_ref(value: object) -> bool:
    if isinstance(value, list):
        return any(_has_column_ref(item) for item in value)
    if not isinstance(value, dict):
        return False
    return value.get("class") == "COLUMN_REF" or any(_has_column_ref(v) for v in value.values())


def _is_match_date(value: dict, alias: str, only_source: bool) -> bool:
    if value.get("class") != "COLUMN_REF":
        return False
    names = [name.lower() for name in value["column_names"]]
    return names == [alias, "match_date"] or (only_source and names == ["match_date"])


def _window_bounds(where: dict | None, alias: str, only_source: bool) -> set[str]:
    """Which of ``lower`` and ``upper`` the AND-ed conditions of ``where`` put on ``alias.match_date``."""
    bounds: set[str] = set()
    for condition in _conjuncts(where):
        kind = condition.get("type")
        if kind not in ("COMPARE_GREATERTHANOREQUALTO", "COMPARE_LESSTHANOREQUALTO"):
            continue
        left, right = condition["left"], condition["right"]
        if _is_match_date(left, alias, only_source) and not _has_column_ref(right):
            column_is_left = True
        elif _is_match_date(right, alias, only_source) and not _has_column_ref(left):
            column_is_left = False
        else:
            continue
        is_lower = (kind == "COMPARE_GREATERTHANOREQUALTO") == column_is_left
        bounds.add("lower" if is_lower else "upper")
    return bounds


def _column(names: list[str], chain: list[dict], usage: SilverWindowUsage, select_aliases: set[str]) -> None:
    names = [name.lower() for name in names]
    column = names[-1]
    if len(names) >= 2:
        qualifier = names[-2]
        for scope in chain:
            if qualifier in scope:
                schema, table = scope[qualifier]
                if schema == SILVER_WINDOW_SCHEMA:
                    usage.columns[table].add(column)
                return
        return
    if column in select_aliases or not chain:
        return
    scope = chain[0]
    candidates = _silver_window_tables(scope)
    if not candidates:
        return
    if len(scope) == 1:
        usage.columns[candidates[0]].add(column)
    else:
        usage.ambiguous.append((column, tuple(sorted(candidates))))


def _star(value: dict, chain: list[dict], usage: SilverWindowUsage) -> None:
    how = "COLUMNS(...)" if value.get("columns") else "*"
    relation = (value.get("relation_name") or "").lower()
    if not chain:
        return
    scope = chain[0]
    if relation:
        schema, table = scope.get(relation, ("", ""))
        if schema == SILVER_WINDOW_SCHEMA:
            usage.wildcards.append((table, how))
    else:
        for table in _silver_window_tables(scope):
            usage.wildcards.append((table, how))
