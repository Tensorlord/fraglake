"""``daily`` end to end into a disposable Postgres (spec acceptance 2 and 8, on the synthetic history).

The published fixture probabilities must equal those of the stored ``prediction-set``; a run whose gate fails leaves
the previous publication in place. The Postgres server, roles and per-test database come from the publication
tests (``POSTGRES_TEST_DSN`` or a ``postgres:17`` container; skipped without Docker).
"""
from __future__ import annotations

import shutil
import sys
from contextlib import closing
from datetime import date
from pathlib import Path

import psycopg
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from match_winner_jobs_support import MemoryObjectClient, SyntheticHistory, make_world  # noqa: E402
from match_winner_model import jobs  # noqa: E402
from match_winner_model.publication import publish  # noqa: E402
from match_winner_model.versions import PREDICTION_SET, read_tables  # noqa: E402
from test_match_winner_publication import SCHEMA, admin_dsn, database, roles  # noqa: E402,F401


@pytest.fixture(scope="module")
def promoted(tmp_path_factory):
    history = SyntheticHistory()
    directory = tmp_path_factory.mktemp("promoted")
    world = make_world(directory, history)
    result = jobs.run_fit_monthly(world.ctx, date(2026, 4, 5))
    jobs.run_promote(world.ctx, result.model_id, "1.0.0")
    return history, dict(world.client.objects), directory / "registry", result.model_id


def _published_fixtures(dsn: str) -> dict:
    with closing(psycopg.connect(dsn)) as connection:
        rows = connection.execute(
            f"SELECT hltv_match_id, predictor, p_team1_win FROM {SCHEMA}.match_winner_predictions "
            "WHERE NOT played").fetchall()
    return {(m, p): v for m, p, v in rows}


def _publication_days(dsn: str) -> list:
    with closing(psycopg.connect(dsn)) as connection:
        return [r[0] for r in connection.execute(f"SELECT as_of_day FROM {SCHEMA}.match_winner_publication")]


def test_daily_publishes_the_stored_fixture_probabilities_and_a_failed_gate_keeps_them(tmp_path, promoted,
                                                                                       database):  # noqa: F811
    history, objects, registry, model_id = promoted
    client = MemoryObjectClient()
    client.objects.update(objects)
    shutil.copytree(registry, tmp_path / "registry")
    world = make_world(tmp_path, history, client=client)
    world.ctx.publish = lambda content: publish(content, SCHEMA, lambda: psycopg.connect(database["publisher"]))

    jobs.run_daily(world.ctx, date(2026, 4, 10))
    (prediction_set,) = [m for m in world.ctx.store.versions([PREDICTION_SET]) if m.facts["as_of"] == "2026-04-10"]
    stored = read_tables(world.ctx.store, prediction_set, tmp_path / "check")["match_winner_predictions.parquet"]
    stored = stored.to_pandas()
    stored = stored[~stored.played]
    expected = {(m, p): v for m, p, v in zip(stored.hltv_match_id, stored.predictor, stored.p_team1_win)}
    published = _published_fixtures(database["reader"])
    assert published and published == expected
    assert _publication_days(database["reader"]) == [date(2026, 4, 10)]

    world.source.drop_share = 0.1
    with pytest.raises(jobs.GateFailure):
        jobs.run_daily(world.ctx, date(2026, 4, 11))
    assert _published_fixtures(database["reader"]) == expected
    assert _publication_days(database["reader"]) == [date(2026, 4, 10)]
