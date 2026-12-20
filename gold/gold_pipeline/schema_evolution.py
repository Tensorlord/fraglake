"""One-time Delta schema evolution requested by the operator for named tables.

``write_gold_delta`` is strict by default (``schema_mode=None``): any schema drift
raises ``SchemaMismatchError``. When a table's Delta schema must change once (new
columns, a renamed column), the operator names that table and the evolution mode for
a single run; the driver hands the request to the dbt subprocess in the
``SCHEMA_EVOLUTION_ENV`` environment variable, and ``write_gold_delta`` reads it.

Spec format: comma-separated ``table=mode`` pairs, e.g.
``fact_weapon_usage=overwrite,fact_player_round=merge``. The table name is the
``model_name`` the model passes to ``write_gold_delta``.

Modes (deltalake ``schema_mode`` values):

* ``merge``     -- adds new columns, keeps existing ones. Rows of partitions that are
  not rewritten read NULL in the new columns. A renamed column leaves the old column
  behind as a dead column.
* ``overwrite`` -- replaces the table schema with the written one (drops columns the
  write no longer has). Rows of other partitions are retained and read NULL in
  columns they never had.

This module has no third-party imports so the driver can validate a spec offline.
"""

from __future__ import annotations

from typing import Mapping

SCHEMA_EVOLUTION_ENV = "GOLD_SCHEMA_EVOLUTION"
SCHEMA_EVOLUTION_MODES = ("merge", "overwrite")


def parse_schema_evolution(spec: str) -> dict[str, str]:
    """Parse ``table=mode[,table=mode...]`` into ``{table: mode}``.

    Raises ``ValueError`` on an empty spec, a malformed pair, an empty table name,
    a duplicate table or a mode outside ``SCHEMA_EVOLUTION_MODES``.
    """
    result: dict[str, str] = {}
    pairs = [p.strip() for p in spec.split(",")]
    for pair in pairs:
        table, sep, mode = (s.strip() for s in pair.partition("="))
        if not sep or not table or not mode:
            raise ValueError(
                f"invalid schema evolution entry {pair!r} in {spec!r}; "
                "expected table=mode"
            )
        if mode not in SCHEMA_EVOLUTION_MODES:
            raise ValueError(
                f"unknown schema evolution mode {mode!r} for table {table!r}; "
                f"expected one of {SCHEMA_EVOLUTION_MODES}"
            )
        if table in result:
            raise ValueError(f"table {table!r} named twice in {spec!r}")
        result[table] = mode
    return result


def schema_mode_for(model_name: str, env: Mapping[str, str]) -> str | None:
    """Return the deltalake ``schema_mode`` requested for ``model_name``.

    ``None`` (strict) when the env var is unset/blank or does not name the table.
    A set but invalid spec raises ``ValueError`` so a typo never silently falls back
    to strict for the table the operator meant to evolve.
    """
    spec = env.get(SCHEMA_EVOLUTION_ENV, "").strip()
    if not spec:
        return None
    return parse_schema_evolution(spec).get(model_name)
