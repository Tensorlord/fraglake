"""Live-cs_platform regression guard for the atomic publish swap (F1/F2).

These tests exercise DuckDBPostgresPublisherBackend against the REAL local
cs_platform (127.0.0.1:5433, airflow/airflow, sslmode=disable) on a DISPOSABLE
schema that each test CREATEs and DROPs CASCADE in setup/teardown.  They never
touch the real ``hltv_ml.player_strength*`` objects.

The non-negotiable goal (F2) is an automated guard that the staging-rename swap
works WHEN A DEPENDENT VIEW EXISTS — i.e. that a SECOND publish of an
already-populated schema succeeds instead of hard-failing with
``DependentObjectsStillExist`` (the F1 bug).

If cs_platform is unreachable the whole module skips cleanly so the suite still
passes offline / in CI.
"""

from __future__ import annotations

from pathlib import Path
import sys
import uuid

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating.publish import (  # noqa: E402
    DuckDBPostgresPublisherBackend,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
    prepare_published_player_strength_history,
)


PLATFORM_PG_HOST = "127.0.0.1"
PLATFORM_PG_PORT = 5433
PLATFORM_PG_DB = "cs_platform"
PLATFORM_PG_USER = "airflow"
PLATFORM_PG_PASSWORD = "airflow"

# config_hash baked into player_strength_views_platform_pg.sql WHERE clauses; the
# synthetic rows must carry it so the views return rows.
# This is the canonical-identity hash (gold_schema_version=canonical_identity_2026_06).
VIEWS_CONFIG_HASH = "550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e"
VIEWS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_views_platform_pg.sql"

PUBLISH_TABLE = "player_strength_rating_history"
DEPENDENT_VIEWS = (
    "v_player_strength_ratings_history",
    "v_player_strength_ratings_current",
    # current_ranked depends on current; it is dropped via CASCADE in the swap
    # and recreated by statement order (after current).  Listing it here makes
    # the swap regression guard also prove it survives the drop/recreate cycle.
    "v_player_strength_ratings_current_ranked",
    "v_player_strength_ratings_ml_asof",
)


def _platform_pg_available() -> bool:
    try:
        import psycopg2  # noqa: F401
    except ImportError:
        return False
    try:
        conn = _raw_connect()
    except Exception:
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


pytestmark = pytest.mark.skipif(
    not _platform_pg_available(),
    reason="cs_platform (127.0.0.1:5433) unreachable; skipping live publish swap guard",
)


def _history_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "rating_version": "player_strength_v1",
        "config_hash": VIEWS_CONFIG_HASH,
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


def _synthetic_history() -> pd.DataFrame:
    # A couple of components across two matches so the views (which GROUP BY and
    # roll up an 'overall' component) have something to chew on.
    components = ("combat", "opening", "trading", "utility", "clutch")
    rows = []
    for match_idx, (mid, mdt) in enumerate(
        (("m1", "2026-01-01T12:00:00Z"), ("m2", "2026-01-08T12:00:00Z"))
    ):
        for comp in components:
            rows.append(
                _history_row(
                    match_id=mid,
                    match_key=mid,
                    match_datetime=mdt,
                    last_update_match_datetime=mdt,
                    component=comp,
                    history_depth=2 + match_idx,
                )
            )
    return pd.DataFrame(rows)


@pytest.fixture()
def disposable_schema():
    schema = f"_pubtest_{uuid.uuid4().hex[:12]}"
    conn = _raw_connect()
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        cur.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        conn.close()
    try:
        yield schema
    finally:
        conn = _raw_connect()
        try:
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            conn.close()


def _backend(schema: str) -> DuckDBPostgresPublisherBackend:
    return DuckDBPostgresPublisherBackend(
        platform_pg_host=PLATFORM_PG_HOST,
        platform_pg_port=PLATFORM_PG_PORT,
        platform_pg_db=PLATFORM_PG_DB,
        platform_pg_user=PLATFORM_PG_USER,
        platform_pg_password=PLATFORM_PG_PASSWORD,
        schema_name=schema,
    )


def _create_dependent_views(backend: DuckDBPostgresPublisherBackend, schema: str) -> None:
    """Create the three dependent views on the disposable schema.

    The .sql hardcodes the ``hltv_ml`` schema; rewrite it to the disposable
    schema so we never touch the real objects.
    """
    views_sql = VIEWS_SQL_PATH.read_text(encoding="utf-8")
    views_sql = views_sql.replace("hltv_ml.", f'"{schema}".')
    backend.execute_sql(views_sql)


def _disposable_views_sql(schema: str) -> str:
    """The dependent-view DDL rewritten to the disposable schema.

    The .sql hardcodes ``hltv_ml.``; rewrite it so we never touch real objects.
    """
    views_sql = VIEWS_SQL_PATH.read_text(encoding="utf-8")
    return views_sql.replace("hltv_ml.", f'"{schema}".')


def _publish(
    backend: DuckDBPostgresPublisherBackend,
    schema: str,
    history: pd.DataFrame,
    *,
    views_sql: str | None = None,
) -> int:
    relation_name = f"{schema}.{PUBLISH_TABLE}"
    prepared = prepare_published_player_strength_history(history)
    backend.replace_rows(
        relation_name,
        prepared.rows,
        schema_name=schema,
        column_types=PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
        chunk_size=500,
        views_sql=views_sql,
    )
    return len(prepared.rows)


def _row_count(schema: str, relation: str) -> int:
    conn = _raw_connect()
    try:
        cur = conn.cursor()
        cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{relation}"')
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def _view_exists(schema: str, view: str) -> bool:
    conn = _raw_connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT 1 FROM information_schema.views "
            "WHERE table_schema = %s AND table_name = %s",
            (schema, view),
        )
        return cur.fetchone() is not None
    finally:
        conn.close()


def test_second_publish_succeeds_with_dependent_views(disposable_schema: str) -> None:
    """F1 + M-A regression guard: publish, create views, then publish AGAIN.

    Before the F1 fix the second swap failed with DependentObjectsStillExist
    because Postgres refuses a plain DROP TABLE on a base table that has
    dependent views.  After F1 the swap drops the views (CASCADE) inside the
    same transaction.

    M-A: the views are now ALSO recreated inside that same swap transaction
    (views_sql threaded into replace_rows), so there is NO no-view window.  This
    test asserts the 3 views exist and return rows IMMEDIATELY after the second
    replace_rows returns, with NO separate post-swap view-recreate step.
    """
    schema = disposable_schema
    backend = _backend(schema)
    history = _synthetic_history()
    views_sql = _disposable_views_sql(schema)

    # First publish: base table created, no views yet.  No views_sql here (the
    # views can't exist before the base table), matching the orchestrator's
    # first-run reality where views_sql is harmless (DROP IF EXISTS is a no-op).
    n1 = _publish(backend, schema, history, views_sql=views_sql)
    assert n1 == len(history)
    assert _row_count(schema, PUBLISH_TABLE) == n1

    # The first publish already recreated the views inside the swap txn.
    for view in DEPENDENT_VIEWS:
        assert _view_exists(schema, view), f"view {view} missing after first publish"

    # Confirm views are queryable.
    for view in DEPENDENT_VIEWS:
        conn = _raw_connect()
        try:
            cur = conn.cursor()
            cur.execute(f'SELECT * FROM "{schema}"."{view}" LIMIT 1')
            cur.fetchall()
        finally:
            conn.close()

    # Second publish: the F1 path (views already exist -> swap must drop them).
    # M-A: the views must be recreated INSIDE the swap, so they exist the
    # instant replace_rows returns — WITHOUT any separate recreate call.
    n2 = _publish(backend, schema, history, views_sql=views_sql)
    assert n2 == len(history)
    assert _row_count(schema, PUBLISH_TABLE) == n2

    # M-A acceptance: views exist immediately after replace_rows, no gap.
    for view in DEPENDENT_VIEWS:
        assert _view_exists(schema, view), (
            f"view {view} missing immediately after replace_rows — the swap "
            f"did not recreate it inside the txn (no-view window regression)"
        )

    # And they return rows (the synthetic history rolls up an 'overall').
    conn = _raw_connect()
    try:
        cur = conn.cursor()
        cur.execute(
            f'SELECT COUNT(*) FROM "{schema}".'
            f'"v_player_strength_ratings_history" WHERE component = \'overall\''
        )
        assert int(cur.fetchone()[0]) > 0
    finally:
        conn.close()


def test_swap_staging_into_target_survives_dependent_view(disposable_schema: str) -> None:
    """Direct unit test of the swap helper with a dependent view present.

    Builds a base table + a dependent view + a staging table by hand, then
    calls _swap_staging_into_target and asserts it succeeds (the view is
    dropped CASCADE inside the swap txn) and the swapped-in table survives.
    """
    schema = disposable_schema
    backend = _backend(schema)

    conn = _raw_connect()
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f'CREATE TABLE "{schema}"."{PUBLISH_TABLE}" (id BIGINT, label TEXT)')
        cur.execute(f'INSERT INTO "{schema}"."{PUBLISH_TABLE}" VALUES (1, \'old\')')
        # A dependent view that would block a plain DROP TABLE.
        cur.execute(
            f'CREATE VIEW "{schema}"."v_player_strength_ratings_history" AS '
            f'SELECT * FROM "{schema}"."{PUBLISH_TABLE}"'
        )
        # Build the staging table with new content.
        staging = f"{PUBLISH_TABLE}__staging"
        cur.execute(f'CREATE TABLE "{schema}"."{staging}" (id BIGINT, label TEXT)')
        cur.execute(f'INSERT INTO "{schema}"."{staging}" VALUES (2, \'new\')')
    finally:
        conn.close()

    # The swap must succeed even though a dependent view exists.
    backend._swap_staging_into_target(schema, f"{PUBLISH_TABLE}__staging", PUBLISH_TABLE)

    conn = _raw_connect()
    try:
        cur = conn.cursor()
        cur.execute(f'SELECT id, label FROM "{schema}"."{PUBLISH_TABLE}"')
        rows = cur.fetchall()
        assert rows == [(2, "new")]
        # The dependent view was dropped by the swap (it is recreated by the
        # view-execution step in the real pipeline). Recreate + query to prove
        # the base table is in a state the view can be rebuilt against.
        cur.execute(
            f'CREATE VIEW "{schema}"."v_player_strength_ratings_history" AS '
            f'SELECT * FROM "{schema}"."{PUBLISH_TABLE}"'
        )
        cur.execute(f'SELECT id, label FROM "{schema}"."v_player_strength_ratings_history"')
        assert cur.fetchall() == [(2, "new")]
    finally:
        conn.close()


def test_sqlalchemy_url_preserves_sslmode_and_connects() -> None:
    """F3 guard: URL.create builds a usable URL carrying sslmode=disable."""
    from sqlalchemy import create_engine, text

    backend = _backend("public")
    url = backend._sqlalchemy_url()
    rendered = url.render_as_string(hide_password=False)
    assert "sslmode=disable" in rendered
    assert rendered.startswith("postgresql+psycopg2://")

    # default airflow creds still connect
    engine = create_engine(url)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT 1")).scalar() == 1
    engine.dispose()
