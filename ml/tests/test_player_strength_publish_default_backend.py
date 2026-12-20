"""Default publisher-backend resolution stops defaulting to Trino.

Covers:
  - resolve_default_player_strength_publisher_backend resolves a non-Trino
    (Postgres) backend by default, from config/env, not a hardcoded class
    swap; an env override still reaches TrinoSqlAlchemyPublisherBackend as an
    explicit rollback dial; an unknown value fails loud.
  - publish_player_strength_history(..., backend=None) — the real default
    entrypoint — goes through the Postgres factory when nothing is passed.
  - AC3 NEGATIVE CONTROL (live, gated on local Postgres reachability): with NO
    backend argument and NO PLAYER_STRENGTH_PUBLISH_BACKEND override, a real
    publish_player_strength_history(...) call completes and rows land in the
    local Docker Postgres target — proving the default path no longer needs
    Trino. This test does NOT require Trino to be reachable; it only requires
    it to be ABSENT from the call path (no backend passed, no Trino env set).
  - AC4: TrinoSqlAlchemyPublisherBackend remains explicitly selectable through
    the SAME top-level publish_player_strength_history entrypoint (not just at
    the backend-object level), proving the rollback path still works end to
    end.
"""

from __future__ import annotations

import os
from pathlib import Path
import sys
import uuid
import warnings

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating.publish import (  # noqa: E402
    DuckDBPostgresPublisherBackend,
    PlayerStrengthPublishConfig,
    TrinoSqlAlchemyPublisherBackend,
    _retry_on_transient,
    _trino_to_pg_ddl,
    publish_player_strength_history,
    resolve_default_player_strength_publisher_backend,
    resolve_player_strength_history_refresh_relation,
    resolve_player_strength_history_relation,
    resolve_player_strength_publish_input_relation,
)


PLATFORM_PG_HOST = "127.0.0.1"
PLATFORM_PG_PORT = 5433
PLATFORM_PG_DB = "cs_platform"
PLATFORM_PG_USER = "airflow"
PLATFORM_PG_PASSWORD = "airflow"


def _set_platform_pg_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Inject the PLATFORM_PG_* connection variables of the local Postgres target.

    The publish path has no credential defaults (it fails closed), so a live test
    must set them itself and never depend on ambient variables.
    """
    monkeypatch.setenv("PLATFORM_PG_HOST", PLATFORM_PG_HOST)
    monkeypatch.setenv("PLATFORM_PG_PORT", str(PLATFORM_PG_PORT))
    monkeypatch.setenv("PLATFORM_PG_DB", PLATFORM_PG_DB)
    monkeypatch.setenv("PLATFORM_PG_USER", PLATFORM_PG_USER)
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", PLATFORM_PG_PASSWORD)


def _platform_pg_available() -> bool:
    try:
        import psycopg2  # noqa: F401
    except ImportError:
        return False
    try:
        conn = _raw_connect()
    except psycopg2.OperationalError:
        # Narrowed from a broad `except
        # Exception` -- OperationalError is psycopg2's own exception for a
        # connection-establishment failure (unreachable host, refused
        # connection, auth failure, timeout), which is exactly the "Postgres
        # isn't up" condition this reachability probe exists to detect. Any
        # other exception (e.g. a programming error in this helper) should
        # still propagate and fail the test loudly instead of being read as
        # "Postgres unavailable".
        return False
    conn.close()
    return True


def _raw_connect():
    import psycopg2

    return psycopg2.connect(
        host=PLATFORM_PG_HOST,
        port=PLATFORM_PG_PORT,
        dbname=PLATFORM_PG_DB,
        user=PLATFORM_PG_USER,
        password=PLATFORM_PG_PASSWORD,
        sslmode="disable",
        connect_timeout=5,
    )


def _history_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "rating_version": "player_strength_v1",
        "config_hash": "cfg",
        "match_id": "m1",
        "match_key": "m1",
        "match_date": "2026-01-01",
        "match_datetime": "2026-01-01T12:00:00Z",
        "event_key": "e1",
        "event_name": "event",
        "player_steam_id": "p1",
        "player_hltv_id": 1,
        "player_canonical_name": "player one",
        "player_identity_status": "matched",
        "player_name": "p1",
        "component": "combat",
        "mu": 26.0,
        "sigma": 7.5,
        "dashboard_rating": 52.0,
        "dashboard_uncertainty": 18.0,
        "conservative_rating": 34.0,
        "history_depth": 2,
        "observation_count": 40.0,
        "days_since_update": 3.0,
        "is_provisional": False,
        "last_update_match_datetime": "2026-01-01T12:00:00Z",
        "source_map_count": 1,
        "source_snapshot_row_count": 1,
    }
    base.update(overrides)
    return base


# ===========================================================================
# Offline: resolution registry itself (no DB, no network)
# ===========================================================================
def test_default_resolution_is_postgres_backend_with_no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PLAYER_STRENGTH_PUBLISH_BACKEND", raising=False)

    backend = resolve_default_player_strength_publisher_backend(
        PlayerStrengthPublishConfig(), env={}
    )

    assert isinstance(backend, DuckDBPostgresPublisherBackend)
    assert not isinstance(backend, TrinoSqlAlchemyPublisherBackend)


def test_env_override_selects_trino_explicitly() -> None:
    backend = resolve_default_player_strength_publisher_backend(
        PlayerStrengthPublishConfig(),
        env={"PLAYER_STRENGTH_PUBLISH_BACKEND": "trino"},
    )

    assert isinstance(backend, TrinoSqlAlchemyPublisherBackend)


def test_env_override_is_case_insensitive_and_whitespace_tolerant() -> None:
    backend = resolve_default_player_strength_publisher_backend(
        PlayerStrengthPublishConfig(),
        env={"PLAYER_STRENGTH_PUBLISH_BACKEND": " Trino \n"},
    )

    assert isinstance(backend, TrinoSqlAlchemyPublisherBackend)


def test_unknown_backend_name_fails_loud() -> None:
    with pytest.raises(ValueError, match="Unknown PLAYER_STRENGTH_PUBLISH_BACKEND"):
        resolve_default_player_strength_publisher_backend(
            PlayerStrengthPublishConfig(),
            env={"PLAYER_STRENGTH_PUBLISH_BACKEND": "bogus"},
        )


def test_publish_player_strength_history_default_path_builds_postgres_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """publish_player_strength_history(..., backend=None) uses the Postgres
    factory, never TrinoSqlAlchemyPublisherBackend, when nothing is passed."""
    monkeypatch.delenv("PLAYER_STRENGTH_PUBLISH_BACKEND", raising=False)

    captured: dict[str, object] = {}

    class _RecordingPostgresBackend:
        # Accepts the `schema_name` keyword that
        # _build_postgres_publisher_backend now passes through from
        # config.schema (previously discarded) -- this double's constructor
        # signature must match the real DuckDBPostgresPublisherBackend
        # constructor it stands in for.
        #
        # MINOR-1 (round-5): NO default here, deliberately. The prior default
        # ("hltv_ml") was identical to PlayerStrengthPublishConfig().schema's
        # own default, so `captured["schema_name"] == PlayerStrengthPublishConfig().schema`
        # passed vacuously whether or not `_build_postgres_publisher_backend`
        # actually threaded config.schema through -- proven by running this
        # test against the code before the fix, where `_build_postgres_publisher_backend`
        # calls `DuckDBPostgresPublisherBackend()` with no schema_name at all.
        # A required keyword makes that call raise TypeError instead of
        # silently defaulting, so a reverted threading now fails loudly.
        def __init__(self, *, schema_name: str) -> None:
            captured["built"] = self
            captured["schema_name"] = schema_name

        def replace_rows(self, *a: object, **k: object) -> None:
            captured["replace_rows_called"] = True

        def execute_sql(self, *a: object, **k: object) -> None:
            captured["execute_sql_called"] = True

        def describe_published_relation(self, relation_name: str) -> str:
            # Required Protocol method; this
            # test double doesn't assert on the described shape, so an
            # identity implementation is enough to keep it callable.
            return relation_name

    import player_strength_rating.publish as publish_mod

    monkeypatch.setattr(publish_mod, "DuckDBPostgresPublisherBackend", _RecordingPostgresBackend)

    # MINOR-1 (round-5): use a config.schema value that DIFFERS from the
    # module's own default ("hltv_ml") so the assertion below can only pass
    # if config.schema was genuinely threaded through to schema_name -- not
    # merely equal to it by coincidence with a stale hardcoded default.
    config = PlayerStrengthPublishConfig(schema="default_backend_regression_schema")
    publish_player_strength_history(pd.DataFrame([_history_row()]), config=config)

    assert isinstance(captured["built"], _RecordingPostgresBackend)
    assert captured["schema_name"] == config.schema
    assert captured["replace_rows_called"] is True
    assert captured["execute_sql_called"] is True


# ===========================================================================
# Regression: catalog-qualified (3-part) relation refs INSIDE a translated
# CREATE-OR-REPLACE-TABLE-AS-SELECT body (not just the CREATE target) must be
# reduced to 2-part schema.table -- Postgres has no catalog level and rejects
# a 3-part name with "cross-database references are not implemented". Found
# by the live AC3 negative-control test above before this fix existed.
# ===========================================================================
def test_trino_to_pg_ddl_strips_catalog_from_select_body_from_clause() -> None:
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.player_strength_rating_history AS\n"
        "SELECT CAST(mu AS DOUBLE) AS mu\n"
        "FROM main.hltv_ml.player_strength_rating_history__refresh"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert "main.hltv_ml" not in translated
    assert '"hltv_ml"."player_strength_rating_history__refresh"' in translated
    assert '"hltv_ml"."player_strength_rating_history"' in translated
    assert "DOUBLE PRECISION" in translated


# ===========================================================================
# The catalog-ref rewrite must not corrupt a
# hyphenated identifier, a single-quoted string literal, or a `--` comment --
# each case below reproduces a distinct corruption the reviewer observed
# against a blanket "any dotted identifier" regex.
# ===========================================================================
def test_trino_to_pg_ddl_does_not_mangle_hyphenated_catalog_reference() -> None:
    """`iceberg-main.hltv_ml.bar` must NOT be read as catalog `main` just
    because a word boundary sits after the hyphen."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "SELECT * FROM iceberg-main.hltv_ml.bar"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert "iceberg-main.hltv_ml.bar" in translated
    assert 'iceberg-"hltv_ml"."bar"' not in translated


def test_trino_to_pg_ddl_does_not_rewrite_inside_string_literal() -> None:
    """A catalog-qualified-looking substring inside a SQL string literal is
    data, not a relation reference, and must survive untouched."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "SELECT * FROM main.hltv_ml.bar WHERE label = 'main.hltv_ml.legacy'"
    )

    translated = _trino_to_pg_ddl(stmt)

    # The real FROM-clause reference IS rewritten...
    assert '"hltv_ml"."bar"' in translated
    # ...but the string literal's contents are left byte-for-byte alone.
    assert "'main.hltv_ml.legacy'" in translated
    assert '"hltv_ml"."legacy"' not in translated


def test_trino_to_pg_ddl_does_not_rewrite_inside_sql_comment() -> None:
    """A catalog-qualified-looking substring inside a `--` comment is
    documentation, not a relation reference, and must survive untouched."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "SELECT * FROM main.hltv_ml.bar -- see main.hltv_ml.docs for details"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert '"hltv_ml"."bar"' in translated
    assert "-- see main.hltv_ml.docs for details" in translated
    assert '"hltv_ml"."docs"' not in translated


# ===========================================================================
# _SQL_STRING_OR_COMMENT_RE only handled `'...'`
# and `--` comments. Each probe below reproduces a distinct corruption the
# reviewer observed against the pre-fix regex (none reachable TODAY via the
# materialized SQL this module actually renders, since it contains no `'`,
# `/*`, or `$` -- these are latent-corruption regression guards). All four
# are non-vacuous against the pre-fix code: the pre-fix regex has no dollar-quote,
# no E'...'-escape, and no block-comment alternative at all.
# ===========================================================================
def test_trino_to_pg_ddl_does_not_rewrite_inside_dollar_quoted_string() -> None:
    """A catalog-qualified-looking substring inside a `$$...$$` dollar-quoted
    string is data, not a relation reference, and must survive untouched."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "SELECT * FROM main.hltv_ml.bar WHERE label = $$main.hltv_ml.zzz$$"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert '"hltv_ml"."bar"' in translated
    assert "$$main.hltv_ml.zzz$$" in translated
    assert '"hltv_ml"."zzz"' not in translated


def test_trino_to_pg_ddl_does_not_corrupt_backslash_escaped_e_string() -> None:
    """`E'...'` strings escape an embedded quote with a backslash, not by
    doubling it. The pre-fix `'...'`-only (doubled-quote) alternative closed
    the match early at the escaped quote, desyncing the scanner and silently
    rewriting the tail of the literal -- this is data corruption, not just a
    missed FROM ref."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "SELECT * FROM main.hltv_ml.bar WHERE x = E'it\\'s main.hltv_ml.q'"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert '"hltv_ml"."bar"' in translated
    # The literal must survive byte-for-byte, including the dotted substring
    # inside it -- it must NOT be silently rewritten into a quoted identifier.
    assert "E'it\\'s main.hltv_ml.q'" in translated
    assert '"hltv_ml"."q"' not in translated


def test_trino_to_pg_ddl_block_comment_does_not_desync_scanner() -> None:
    """An apostrophe inside a `/* */` block comment must not be read as the
    start of a real string literal -- that would desync the scanner and let
    a genuine FROM reference AFTER the comment escape rewriting entirely."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "/* don't */ SELECT * FROM main.hltv_ml.bar /* won't */"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert '"hltv_ml"."bar"' in translated
    assert "/* don't */" in translated
    assert "/* won't */" in translated


def test_trino_to_pg_ddl_does_not_rewrite_inside_block_comment() -> None:
    """A catalog-qualified-looking substring inside a `/* */` block comment
    is documentation, not a relation reference, and must survive untouched."""
    stmt = (
        "CREATE OR REPLACE TABLE main.hltv_ml.foo AS\n"
        "/* main.hltv_ml.docs */ SELECT * FROM main.hltv_ml.bar"
    )

    translated = _trino_to_pg_ddl(stmt)

    assert '"hltv_ml"."bar"' in translated
    assert "/* main.hltv_ml.docs */" in translated
    assert '"hltv_ml"."docs"' not in translated


# ===========================================================================
# PlayerStrengthHistoryPublishResult.relation_name
# must reflect the backend actually used, not always the raw Trino-shaped
# `catalog.schema.table` string -- a caller doing
# `SELECT * FROM {result.relation_name}` against Postgres previously hit
# "FeatureNotSupported: cross-database references are not implemented".
# ===========================================================================
def test_duckdb_postgres_backend_describes_relation_without_catalog() -> None:
    backend = DuckDBPostgresPublisherBackend()

    described = backend.describe_published_relation(
        "main.hltv_ml.player_strength_rating_history"
    )

    assert described == '"hltv_ml"."player_strength_rating_history"'


def test_publish_result_relation_name_reflects_postgres_backend_shape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The default (Postgres) path's result.relation_name must be the
    2-part quoted shape a Postgres client can actually query, not the
    3-part Trino shape. Uses the REAL DuckDBPostgresPublisherBackend (so the
    full wiring through publish_player_strength_history is exercised), with
    only its I/O methods monkeypatched to avoid a live connection."""
    monkeypatch.delenv("PLAYER_STRENGTH_PUBLISH_BACKEND", raising=False)

    backend = DuckDBPostgresPublisherBackend()
    monkeypatch.setattr(backend, "replace_rows", lambda *a, **k: None)
    monkeypatch.setattr(backend, "execute_sql", lambda *a, **k: None)

    result = publish_player_strength_history(
        pd.DataFrame([_history_row()]),
        backend=backend,
    )

    config = PlayerStrengthPublishConfig()
    assert result.relation_name == backend.describe_published_relation(
        resolve_player_strength_history_relation(config)
    )
    assert "main." not in result.relation_name


# ===========================================================================
# The round-2 fix only covered
# result.relation_name -- input_relation_name and refresh_relation_name still
# emitted the raw 3-part Trino shape on the Postgres default path. Reproduced
# live: `SELECT COUNT(*) FROM {result.input_relation_name}` against Postgres
# hit "FeatureNotSupported: cross-database references are not implemented"
# and the `main._revchk_f3.player_strength_rating_history__publish_input`
# table persisted in the schema. This test is non-vacuous against the
# pre-fix source: before the fix, input_relation_name/refresh_relation_name
# were assigned directly from `published.*` (the raw Trino-shaped strings),
# so both assertions below fail on the pre-fix code.
# ===========================================================================
def test_publish_result_input_and_refresh_relation_names_reflect_postgres_backend_shape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """input_relation_name and refresh_relation_name on the default (Postgres)
    path must ALSO be the 2-part quoted shape a Postgres client can actually
    query -- not just relation_name. Uses the REAL
    DuckDBPostgresPublisherBackend (full wiring through
    publish_player_strength_history), with only its I/O methods monkeypatched
    to avoid a live connection."""
    monkeypatch.delenv("PLAYER_STRENGTH_PUBLISH_BACKEND", raising=False)

    backend = DuckDBPostgresPublisherBackend()
    monkeypatch.setattr(backend, "replace_rows", lambda *a, **k: None)
    monkeypatch.setattr(backend, "execute_sql", lambda *a, **k: None)

    result = publish_player_strength_history(
        pd.DataFrame([_history_row()]),
        backend=backend,
    )

    # Derive the expected shape from the SAME
    # resolver + describe_published_relation path the production code uses,
    # instead of a hardcoded '"hltv_ml"."..."' literal that silently drifts
    # the moment the schema/table naming changes -- consistent with the
    # sibling test above (test_publish_result_relation_name_reflects_postgres_backend_shape),
    # which now also derives its expectation.
    config = PlayerStrengthPublishConfig()
    assert result.input_relation_name == backend.describe_published_relation(
        resolve_player_strength_publish_input_relation(config)
    )
    assert result.refresh_relation_name == backend.describe_published_relation(
        resolve_player_strength_history_refresh_relation(config)
    )
    assert "main." not in result.input_relation_name
    assert "main." not in result.refresh_relation_name


def test_publish_result_fails_loudly_when_backend_lacks_description(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """describe_published_relation is now a
    REQUIRED PlayerStrengthHistoryPublisherBackend Protocol method, not an
    optional duck-typed hook. The prior "unknown custom backend" rationale
    for a silent getattr-fallback was unfounded (exactly 2 real
    implementations + test doubles exist) and the reviewer confirmed the
    fallback was silently WRONG in practice: it let a backend missing this
    method report an unqueryable relation string with no error. A backend
    that omits it must now fail loudly (AttributeError) instead of silently
    reporting a relation shape its own clients can't actually query."""

    class _MinimalBackend:
        def replace_rows(self, *a: object, **k: object) -> None:
            return None

        def execute_sql(self, *a: object, **k: object) -> None:
            return None

    with pytest.raises(AttributeError, match="describe_published_relation"):
        publish_player_strength_history(
            pd.DataFrame([_history_row()]),
            backend=_MinimalBackend(),
        )


def test_publish_fails_before_any_side_effect_when_backend_lacks_description() -> None:
    """A review observed that an earlier
    "fail loudly" AttributeError fired AFTER replace_rows/execute_sql had
    already committed -- side effects performed BEFORE the loud failure:
    ['replace_rows', 'execute_sql']. A caller treating that exception as
    "publish failed" would retry an already-completed publish. The backend
    is now validated at entry, before either side effect runs.

    Non-vacuous against the pre-fix code: on that code, `_require_describe_published_relation`
    does not exist and the pass-through `_describe_published_relation` was
    only called AFTER replace_rows/execute_sql, so `calls` would contain
    ["replace_rows", "execute_sql"] by the time the AttributeError fired --
    the `assert calls == []` below fails on the pre-fix source.
    """

    calls: list[str] = []

    class _MinimalBackend:
        def replace_rows(self, *a: object, **k: object) -> None:
            calls.append("replace_rows")

        def execute_sql(self, *a: object, **k: object) -> None:
            calls.append("execute_sql")

    with pytest.raises(AttributeError, match="describe_published_relation"):
        publish_player_strength_history(
            pd.DataFrame([_history_row()]),
            backend=_MinimalBackend(),
        )

    assert calls == []


# ===========================================================================
# AC4: explicit Trino rollback path still works end-to-end through the SAME
# top-level entrypoint (offline: fake SQLAlchemy connection, no live Trino).
# ===========================================================================
def test_publish_player_strength_history_explicit_trino_backend_still_works(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = PlayerStrengthPublishConfig()
    backend = TrinoSqlAlchemyPublisherBackend(config)

    executed: list[object] = []

    class _FakeConn:
        def __enter__(self) -> "_FakeConn":
            return self

        def __exit__(self, *exc: object) -> bool:
            return False

        def execute(self, statement: object, *args: object, **kwargs: object) -> None:
            executed.append(statement)

    monkeypatch.setattr(backend, "_connect", lambda: _FakeConn())

    result = publish_player_strength_history(
        pd.DataFrame([_history_row()]),
        config=config,
        backend=backend,
    )

    # The explicit Trino backend was actually driven (schema/table DDL + insert
    # + the materialized-SQL refresh), proving the rollback path is reachable
    # through the same public entrypoint the default path uses.
    assert len(executed) > 1
    assert result.relation_name == resolve_player_strength_history_relation(config)


# ===========================================================================
# AC3 NEGATIVE CONTROL (live): default path (no backend arg, no Trino env)
# actually lands rows in local Postgres. Trino need not even be reachable —
# this proves the default path never attempts to reach it.
#
# This is the ONLY test proving AC3. A plain
# module-level `skipif` on Postgres reachability means the acceptance
# criterion can silently stop being checked in ANY environment where
# Postgres happens to be down (including CI), with the run still reporting
# green. `_ac3_negative_control_must_run()` turns that into a hard failure
# whenever CI's own ambient `CI=true` env var (set automatically by every
# major CI runner -- GitHub Actions, GitLab, CircleCI, Azure Pipelines,
# Travis -- with no workflow-file change required) is present; a local dev
# machine without Postgres running still gets the same quiet skip every
# other live-DB test in this package already uses (see
# test_player_strength_publish_platform_pg_swap.py's module-level pytestmark).
# ===========================================================================
def _ac3_negative_control_must_run() -> bool:
    """Whether an unreachable Postgres must FAIL this test instead of
    skipping it (see module docstring above for the CI=true rationale)."""
    return str(os.environ.get("CI", "")).strip().lower() in {"1", "true", "yes"}


@_retry_on_transient
def _drop_disposable_schema(schema: str) -> None:
    """Best-effort-but-RETRIED cleanup of a disposable AC3 test schema.

    A bare `finally: conn = _raw_connect(); ...`
    leaks the schema forever if the reconnect itself hits a transient blip --
    observed live: a stale `_pubtest_default_...` schema orphaned in cs_platform
    from an earlier flaky run. Reuses the module's own bounded transient
    retry (the same one guarding every real publish write) so a flaky
    reconnect gets a few attempts before this genuinely gives up.
    """
    conn = _raw_connect()
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        conn.close()


def test_negative_control_default_publish_lands_rows_with_trino_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not _platform_pg_available():
        if _ac3_negative_control_must_run():
            pytest.fail(
                "AC3 negative control cannot run: local Postgres "
                "(127.0.0.1:5433) is unreachable but CI=true. This is the "
                "ONLY test proving publish_player_strength_history's default "
                "path lands rows without Trino -- fix Postgres reachability, "
                "do not let this silently skip in CI."
            )
        pytest.skip(
            "local Postgres (127.0.0.1:5433) unreachable; skipping live "
            "default-backend negative control"
        )

    _set_platform_pg_env(monkeypatch)
    # No backend argument. No PLAYER_STRENGTH_PUBLISH_BACKEND override
    # (defaults to "postgres"). No PLAYER_STRENGTH_TRINO_* env set either, so
    # this exercises the exact call shape a real scheduled caller would use.
    monkeypatch.delenv("PLAYER_STRENGTH_PUBLISH_BACKEND", raising=False)
    for var in (
        "PLAYER_STRENGTH_TRINO_HOST",
        "PLAYER_STRENGTH_TRINO_PORT",
        "PLAYER_STRENGTH_TRINO_CATALOG",
        "PLAYER_STRENGTH_TRINO_SCHEMA",
        "PLAYER_STRENGTH_TRINO_USER",
    ):
        monkeypatch.delenv(var, raising=False)

    schema = f"_pubtest_default_{uuid.uuid4().hex[:12]}"
    conn = _raw_connect()
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        cur.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        conn.close()

    try:
        config = PlayerStrengthPublishConfig(catalog="main", schema=schema)
        # Derive the expected count from the
        # input fixture instead of a hardcoded literal, so this keeps
        # asserting the real invariant ("rows landed == rows sent") rather
        # than a number that would otherwise drift silently out of sync with
        # the fixture below.
        input_rows = [_history_row(), _history_row(match_id="m2", match_key="m2")]
        expected_row_count = len(input_rows)

        result = publish_player_strength_history(
            pd.DataFrame(input_rows),
            config=config,
            # backend intentionally omitted: this IS the default-path AC3 case.
        )

        assert result.row_count == expected_row_count

        conn = _raw_connect()
        try:
            cur = conn.cursor()
            cur.execute(f'SELECT COUNT(*) FROM "{schema}"."player_strength_rating_history"')
            row_count = int(cur.fetchone()[0])
        finally:
            conn.close()

        assert row_count == expected_row_count, (
            "rows must actually land in Postgres via the default (non-Trino) path"
        )
    finally:
        try:
            _drop_disposable_schema(schema)
        except Exception as exc:  # noqa: BLE001 - best-effort cleanup only
            # Never mask the real test outcome with a cleanup failure; warn
            # loudly instead of silently leaking the schema (finding 5).
            warnings.warn(
                f"AC3 negative-control cleanup failed to drop disposable "
                f"schema {schema!r} after retries; it may be leaked in "
                f"cs_platform: {exc}",
                stacklevel=2,
            )


# ===========================================================================
# AC6 NEGATIVE CONTROL (live): MINOR-4, round-5. The CI comment previously
# claimed this file's gate covered a "PLAYER_STRENGTH_TRINO_* inert-env
# test" -- no such test existed; AC6 (the historically-named
# PLAYER_STRENGTH_TRINO_* env vars must not steer the default publish path)
# had ZERO automated coverage and was only ever checked by manual reviewer
# inspection. This test closes that gap: with PLAYER_STRENGTH_TRINO_HOST /
# PORT / USER pointed at a target nothing listens on (a blackhole) and
# PLAYER_STRENGTH_TRINO_CATALOG set to a bogus value, the default (no
# backend=, no config= override -- fully env-driven via
# resolve_player_strength_publish_config()) publish path must still land
# rows in the correct Postgres schema.
#
# Non-vacuous: PLAYER_STRENGTH_TRINO_PORT=1 is a port nothing ever listens
# on. If a future change rewired the "postgres" registry key onto the Trino
# factory (the exact regression AC6 exists to prevent), the first statement
# TrinoSqlAlchemyPublisherBackend issues would try to dial 127.0.0.1:1 and
# fail with a connection-refused error instead of silently landing rows --
# reproduced live by temporarily monkeypatching
# publish_mod._PUBLISHER_BACKEND_FACTORIES["postgres"] onto
# _build_trino_publisher_backend under this exact blackhole env: the call
# raises instead of completing.
# ===========================================================================

def test_ac6_trino_blackhole_env_does_not_steer_default_publish_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not _platform_pg_available():
        if _ac3_negative_control_must_run():
            pytest.fail(
                "AC6 negative control cannot run: local Postgres "
                "(127.0.0.1:5433) is unreachable but CI=true. This is the "
                "ONLY test proving PLAYER_STRENGTH_TRINO_* env vars pointed "
                "at a blackhole (plus a bogus catalog) cannot steer the "
                "default publish path away from Postgres -- fix Postgres "
                "reachability, do not let this silently skip in CI."
            )
        pytest.skip(
            "local Postgres (127.0.0.1:5433) unreachable; skipping live "
            "AC6 blackhole-env negative control"
        )

    _set_platform_pg_env(monkeypatch)
    monkeypatch.delenv("PLAYER_STRENGTH_PUBLISH_BACKEND", raising=False)

    schema = f"_pubtest_ac6_{uuid.uuid4().hex[:12]}"
    # Blackhole host/port/user + a bogus catalog: if the default path ever
    # actually dialed Trino with these, it would fail loudly (nothing
    # listens on 127.0.0.1:1) instead of silently landing rows -- so a
    # passing test below is proof Trino was never touched.
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_HOST", "127.0.0.1")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_PORT", "1")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_USER", "bogus_user_should_never_connect")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_CATALOG", "bogus_catalog_should_never_resolve")
    monkeypatch.setenv("PLAYER_STRENGTH_TRINO_SCHEMA", schema)

    conn = _raw_connect()
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        cur.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        conn.close()

    try:
        input_rows = [_history_row(), _history_row(match_id="m2", match_key="m2")]
        expected_row_count = len(input_rows)

        # No config, no backend: the real production default-path call
        # shape, fully env-driven through resolve_player_strength_publish_config().
        result = publish_player_strength_history(pd.DataFrame(input_rows))

        assert result.row_count == expected_row_count

        conn = _raw_connect()
        try:
            cur = conn.cursor()
            cur.execute(f'SELECT COUNT(*) FROM "{schema}"."player_strength_rating_history"')
            row_count = int(cur.fetchone()[0])
        finally:
            conn.close()

        assert row_count == expected_row_count, (
            "rows must land in Postgres via the default path even when "
            "PLAYER_STRENGTH_TRINO_* env vars point at an unreachable host "
            "and a bogus catalog"
        )
    finally:
        try:
            _drop_disposable_schema(schema)
        except Exception as exc:  # noqa: BLE001 - best-effort cleanup only
            warnings.warn(
                f"AC6 negative-control cleanup failed to drop disposable "
                f"schema {schema!r} after retries; it may be leaked in "
                f"cs_platform: {exc}",
                stacklevel=2,
            )
