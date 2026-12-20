"""The pooled clan registry votes with every table of both checked-in configs.

``config.yaml`` writes the ``kill_events`` quality filter over several lines with ``--``
comments. Joining those lines into one made the first comment swallow the rest of the
condition, so the vote SQL of kill_events (and the table's own transform) failed to parse and
the registry silently built without kill_events. Expected outcomes are written down from the
spec of the registry: every table listed in ``CLAN_CLEANING_PLAYER_COLUMNS`` whose bronze is
readable votes.
"""

from dataclasses import replace

import duckdb
import pytest

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_base_pipeline import CLAN_CLEANING_PLAYER_COLUMNS
from silver.pipeline.duckdb_entity_pipelines import (
    KillEventsDuckDBPipeline,
    PlayerStatesDuckDBPipeline,
)
from silver.pipeline.duckdb_type_helpers import spark_filter_to_sql, strip_sql_line_comments

from duckdb_golden_helpers import (
    PIPELINE_DIR,
    build_kill_events_bronze_table,
    build_player_states_bronze_table,
    write_bronze_table,
)

CONFIG_FILES = ["config.yaml", "config_local.yaml"]
KILL_FILTER_WITH_COMMENTS = """
(
  -- Knife kills within 3 units
  (weapon_type = 405 AND distance <= 3) OR
  -- Exclude these weapons
  weapon_type NOT IN (406, 407, 402, 403, 408, 0) OR
  -- No headshots with grenades or knives
  NOT (weapon_class IN (5, 6) AND is_headshot = true)
)
"""
KILL_FILTER_WITHOUT_COMMENTS = """
(
  (weapon_type = 405 AND distance <= 3) OR
  weapon_type NOT IN (406, 407, 402, 403, 408, 0) OR
  NOT (weapon_class IN (5, 6) AND is_headshot = true)
)
"""


def _config(config_file, bronze_root):
    config = load_config(str(PIPELINE_DIR / config_file))
    config = replace(
        config,
        bronze=replace(config.bronze, base_path=bronze_root.as_posix()),
        delta=replace(config.delta, silver_base_path=None),
    )
    config.map_name_repair.enabled = False
    config.data_quality.clan_name_cleaning["scope_columns"] = ["match_id", "map_partition"]
    return config


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_registry_includes_kill_events_on_each_checked_in_config(tmp_path, config_file):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "kill_events", build_kill_events_bronze_table())
    write_bronze_table(bronze_root, "player_states", build_player_states_bronze_table())
    config = _config(config_file, bronze_root)
    con = duckdb.connect(":memory:")

    registry = PlayerStatesDuckDBPipeline(con, config)._ensure_clan_majority_registry()

    assert registry.ready, registry.reason
    assert set(registry.entities) == {"kill_events", "player_states"}
    failed = {k: v for k, v in registry.skipped.items() if v.startswith("vote_failed")}
    assert failed == {}
    assert registry.skipped.keys() == set(CLAN_CLEANING_PLAYER_COLUMNS) - {"kill_events", "player_states"}


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_kill_events_votes_come_from_its_two_player_clan_columns(tmp_path, config_file):
    """The two bronze kills name killerA/ClanA and killerB/ClanB as killer and victim: four
    votes in all, two per player."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "kill_events", build_kill_events_bronze_table())
    config = _config(config_file, bronze_root)
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(con, config)

    votes = con.execute(pipeline._clan_vote_rows_sql(["match_id", "map_partition"])).fetchall()

    columns = [d[0] for d in con.execute(pipeline._clan_vote_rows_sql(["match_id", "map_partition"])).description]
    by_player = {(r[columns.index("vote_player")], r[columns.index("clan_norm")]): r[columns.index("n")]
                 for r in votes}
    assert by_player == {("killerA", "clana"): 2, ("killerB", "clanb"): 2}


def test_a_commented_condition_means_what_the_uncommented_one_means():
    assert spark_filter_to_sql(KILL_FILTER_WITH_COMMENTS) == spark_filter_to_sql(KILL_FILTER_WITHOUT_COMMENTS)


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("a = 1 -- trailing\nAND b = 2", "a = 1 \nAND b = 2"),
        ("name = 'x -- not a comment' -- real comment", "name = 'x -- not a comment' "),
        ("name = 'it''s' -- c\n", "name = 'it''s' "),
        ("a = 1", "a = 1"),
    ],
)
def test_line_comments_are_stripped_outside_string_literals(sql, expected):
    assert strip_sql_line_comments(sql).rstrip("\n") == expected.rstrip("\n")
