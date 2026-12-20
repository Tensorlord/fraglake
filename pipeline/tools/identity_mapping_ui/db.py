"""Database access helpers for the identity mapping review UI."""

from __future__ import annotations

import os
from contextlib import closing
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import quote, urlparse

from cs_data_pipeline.identity_resolution import PostgresIdentityRepository
from tools.identity_mapping_ui import queries


DSN_ENV_VAR = "IDENTITY_RESOLUTION_POSTGRES_DSN"
ENV_FILE_ENV_VAR = "IDENTITY_RESOLUTION_ENV_FILE"
DEFAULT_ENV_FILE = Path(__file__).resolve().parents[2] / "scripts" / ".env"
POSTGRES_ENV_KEYS = (
    "POSTGRES_HOST",
    "POSTGRES_DATABASE",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
)


class IdentityUiError(ValueError):
    """Raised for invalid UI input before a database write is attempted."""


def get_dsn(
    env_var: str = DSN_ENV_VAR,
    *,
    env_file: str | Path | None = None,
) -> str:
    dsn = os.getenv(env_var, "").strip()
    if _is_placeholder_dsn(dsn):
        dsn = ""
    if not dsn:
        env_values = _load_env_values(env_file)
        dsn = env_values.get(env_var, "").strip()
        if _is_placeholder_dsn(dsn):
            dsn = ""
    if dsn:
        return dsn

    built_dsn = _build_postgres_dsn(env_file=env_file)
    if built_dsn:
        return built_dsn

    env_path = _env_file_path(env_file)
    raise IdentityUiError(
        f"Missing {env_var}; also could not build a DSN from POSTGRES_* "
        f"settings in {env_path}"
    )


def connect(dsn: str | None = None) -> Any:
    try:
        import psycopg2  # type: ignore
    except Exception as exc:  # pragma: no cover - depends on local environment
        raise RuntimeError("psycopg2 is required for identity mapping UI") from exc

    return psycopg2.connect(dsn or get_dsn())


def ensure_schema(dsn: str | None = None) -> None:
    PostgresIdentityRepository(lambda: connect(dsn)).ensure_schema()


def fetch_rows(conn: Any, query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    with closing(conn.cursor()) as cur:
        cur.execute(query, tuple(params))
        rows = cur.fetchall()
        if not rows:
            return []
        if isinstance(rows[0], Mapping):
            return [dict(row) for row in rows]
        names = [column[0] for column in cur.description]
        return [dict(zip(names, row)) for row in rows]


def insert_player_override(
    conn: Any,
    *,
    steam_id_64: str,
    hltv_player_id: int,
    reason: str,
    author: str,
    match_id: int | None = None,
    map_partition: int | None = None,
    is_global: bool = False,
) -> int | None:
    query, params = _build_write_query(
        queries.build_insert_player_override_query,
        steam_id_64=steam_id_64,
        hltv_player_id=hltv_player_id,
        reason=reason,
        author=author,
        match_id=match_id,
        map_partition=map_partition,
        is_global=is_global,
    )
    with closing(conn.cursor()) as cur:
        cur.execute(query, params)
        row = cur.fetchone()
    conn.commit()
    return int(row[0]) if row else None


def insert_team_override(
    conn: Any,
    *,
    alias: str,
    hltv_team_id: int,
    reason: str,
    author: str,
    match_id: int | None = None,
    map_partition: int | None = None,
    is_global: bool = False,
) -> int | None:
    query, params = _build_write_query(
        queries.build_insert_team_override_query,
        alias=alias,
        hltv_team_id=hltv_team_id,
        reason=reason,
        author=author,
        match_id=match_id,
        map_partition=map_partition,
        is_global=is_global,
    )
    with closing(conn.cursor()) as cur:
        cur.execute(query, params)
        row = cur.fetchone()
    conn.commit()
    return int(row[0]) if row else None


def deactivate_player_override(conn: Any, override_id: int) -> None:
    query, params = _build_write_query(
        queries.build_deactivate_player_override_query,
        override_id,
    )
    _execute_and_commit(conn, query, params)


def deactivate_team_override(conn: Any, override_id: int) -> None:
    query, params = _build_write_query(
        queries.build_deactivate_team_override_query,
        override_id,
    )
    _execute_and_commit(conn, query, params)


def add_do_not_map_entry(
    conn: Any,
    *,
    steam_id_64: str,
    entity_type: str,
    reason: str,
    author: str,
) -> None:
    query, params = _build_write_query(
        queries.build_insert_do_not_map_query,
        steam_id_64=steam_id_64,
        entity_type=entity_type,
        reason=reason,
        author=author,
    )
    _execute_and_commit(conn, query, params)


def deactivate_do_not_map_entry(conn: Any, steam_id_64: str) -> bool:
    """Switch off the active entry of a Steam ID; False when it has none."""
    query, params = _build_write_query(
        queries.build_deactivate_do_not_map_query,
        steam_id_64,
    )
    with closing(conn.cursor()) as cur:
        cur.execute(query, params)
        deactivated = cur.fetchone() is not None
    conn.commit()
    return deactivated


def _execute_and_commit(
    conn: Any,
    query: str,
    params: Sequence[Any],
) -> None:
    with closing(conn.cursor()) as cur:
        cur.execute(query, tuple(params))
    conn.commit()


def _build_write_query(builder: Any, *args: Any, **kwargs: Any) -> tuple[str, tuple[Any, ...]]:
    try:
        return builder(*args, **kwargs)
    except ValueError as exc:
        raise IdentityUiError(str(exc)) from exc


def _is_placeholder_dsn(dsn: str) -> bool:
    text = dsn.strip().lower()
    if not text:
        return False
    if text in {"postgres://...", "postgresql://...", "..."}:
        return True
    try:
        parsed = urlparse(text)
    except ValueError:
        return False
    return parsed.hostname in {"...", "your-host", "your-actual-host.com"}


def _build_postgres_dsn(env_file: str | Path | None = None) -> str | None:
    env_values = _load_env_values(env_file)

    def lookup(name: str, default: str = "") -> str:
        return os.getenv(name, env_values.get(name, default)).strip()

    missing = [key for key in POSTGRES_ENV_KEYS if not lookup(key)]
    if missing:
        return None

    host = lookup("POSTGRES_HOST")
    port = lookup("POSTGRES_PORT", "5432")
    database = lookup("POSTGRES_DATABASE")
    user = lookup("POSTGRES_USER")
    password = lookup("POSTGRES_PASSWORD")
    sslmode = lookup(
        "POSTGRES_SSLMODE",
        "require" if "neon.tech" in host.lower() else "prefer",
    )
    return (
        "postgresql://"
        f"{quote(user, safe='')}:{quote(password, safe='')}@"
        f"{host}:{port}/{quote(database, safe='')}"
        f"?sslmode={quote(sslmode, safe='')}"
    )


def _load_env_values(env_file: str | Path | None = None) -> dict[str, str]:
    path = _env_file_path(env_file)
    if not path.exists():
        return {}

    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        values[key] = _clean_env_value(value)
    return values


def _clean_env_value(value: str) -> str:
    text = value.strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in {"'", '"'}:
        return text[1:-1]
    if "#" in text:
        text = text.split("#", 1)[0].rstrip()
    return text


def _env_file_path(env_file: str | Path | None = None) -> Path:
    explicit = env_file or os.getenv(ENV_FILE_ENV_VAR)
    return Path(explicit).expanduser() if explicit else DEFAULT_ENV_FILE
