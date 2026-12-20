"""Determinism tests for the dedup content-hash tiebreak mechanism.

These cover the ``dedup_tiebreak: ["__deterministic_content_hash__"]`` feature
wired onto the high-frequency event entities (kill_events / damage_events /
weapon_fire_events). Those entities partition on a key that includes ``tick`` and
order ties by ``tick DESC`` alone; for physical-duplicate rows that share the
partition key AND the same ``tick`` that ORDER BY is a pure tie, so the surviving
representative used to depend on (nondeterministic) input row order. The
content-hash tiebreak appends an ``md5(...)`` term so the representative is a
total, input-order-independent function of the row content.

The tests are hermetic: they build a tiny in-memory DuckDB table and apply the
QUALIFY clause produced by ``_build_dedup_qualify``. No MinIO / Delta / Spark.
"""

from __future__ import annotations

import logging

import duckdb

from silver.pipeline.config_loader import (
    BronzeConfig,
    DataQualityConfig,
    DeltaConfig,
    EntityConfig,
    PipelineConfig,
    PostgresConfig,
)
from silver.pipeline.duckdb_base_pipeline import (
    DuckDBBaseEntityPipeline,
)


# Columns of the toy event table, in physical/insert order. Mirrors the shape of a
# real event row: the dedup partition key columns plus differing payload columns.
COLS = [
    "match_id",
    "map_partition",
    "round_num",
    "tick",
    "killer_steam_id",
    "victim_steam_id",
    "is_headshot",
    "distance",
]

# Two physical-duplicate rows: identical dedup partition key AND identical ``tick``
# (a real tie under ``tick DESC``), differing only in payload columns.
ROW_TIE_A = (7, 1, 1, 1000, 111, 222, True, 42.5)
ROW_TIE_B = (7, 1, 1, 1000, 111, 222, False, 17.0)
# A row with a distinct partition key (different ``tick``) -> always survives,
# acts as a control so we can assert "row count == number of distinct keys".
ROW_OTHER = (7, 1, 1, 2000, 111, 222, True, 5.0)

DEDUP_KEYS = [
    "match_id",
    "map_partition",
    "round_num",
    "tick",
    "killer_steam_id",
    "victim_steam_id",
]


def _make_pipeline(con: duckdb.DuckDBPyConnection, *, dedup_tiebreak):
    """Build a minimal hermetic pipeline whose only configured entity is the toy one."""
    entity = EntityConfig(
        enabled=True,
        deduplication_keys=list(DEDUP_KEYS),
        merge_sequence_by="tick",
        dedup_tiebreak=list(dedup_tiebreak),
    )
    config = PipelineConfig(
        name="test",
        version="1.0.0",
        environment="test",
        delta=DeltaConfig(silver_schema="silver"),
        bronze=BronzeConfig(schema="bronze"),
        postgres=PostgresConfig(enabled=False),
        data_quality=DataQualityConfig(enable_framework=False),
        entities={"kill_events": entity},
    )
    return DuckDBBaseEntityPipeline(con, config, "kill_events")


def _load_table(con: duckdb.DuckDBPyConnection, rows) -> None:
    con.execute("DROP TABLE IF EXISTS events")
    con.execute(
        "CREATE TABLE events ("
        "match_id BIGINT, map_partition BIGINT, round_num INTEGER, tick BIGINT, "
        "killer_steam_id BIGINT, victim_steam_id BIGINT, "
        "is_headshot BOOLEAN, distance DOUBLE)"
    )
    con.executemany(
        "INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?)", list(rows)
    )


def _deduped_rows(con: duckdb.DuckDBPyConnection, qualify: str):
    select_cols = ", ".join(COLS)
    # ORDER BY tick to make the surviving-set comparison independent of scan order.
    sql = f"SELECT {select_cols} FROM events QUALIFY {qualify} ORDER BY tick"
    return con.execute(sql).fetchall()


# ---------------------------------------------------------------------------
# Core determinism test (the important one)
# ---------------------------------------------------------------------------

def test_content_hash_tiebreak_picks_same_representative_across_input_orders():
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])
    qualify = pipeline._build_dedup_qualify(COLS)

    # Sanity: the content-hash term was actually expanded into the ORDER BY.
    assert "md5(concat_ws(" in qualify

    order_a = [ROW_TIE_A, ROW_TIE_B, ROW_OTHER]
    order_b = list(reversed(order_a))  # different physical input order

    _load_table(con, order_a)
    kept_a = _deduped_rows(con, qualify)

    _load_table(con, order_b)
    kept_b = _deduped_rows(con, qualify)

    # Row COUNT collapses to the number of distinct partition keys (the tie pair
    # collapses to one row; ROW_OTHER survives on its own).
    assert len(kept_a) == 2
    assert len(kept_b) == 2

    # The kept representative is IDENTICAL across the two input orders, including
    # the differing payload columns (is_headshot / distance) -- not just the key.
    assert kept_a == kept_b

    # And concretely: the survivor of the tied pair is one specific row, the same
    # one regardless of order (md5 of the row content is the total order).
    tie_survivor = [r for r in kept_a if r[3] == 1000]
    assert len(tie_survivor) == 1
    assert tie_survivor[0] in (ROW_TIE_A, ROW_TIE_B)


def test_without_tiebreak_representative_can_depend_on_input_order():
    """Control: plain ``tick DESC`` alone is a pure tie, so the survivor is input-
    order dependent. This proves the content-hash tiebreak is what fixes it."""
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=[])
    qualify = pipeline._build_dedup_qualify(COLS)

    # No content hash here -- only the merge_sequence_by term.
    assert "md5(" not in qualify

    order_a = [ROW_TIE_A, ROW_TIE_B, ROW_OTHER]
    order_b = list(reversed(order_a))

    _load_table(con, order_a)
    kept_a = _deduped_rows(con, qualify)
    _load_table(con, order_b)
    kept_b = _deduped_rows(con, qualify)

    # Still collapses to the right count...
    assert len(kept_a) == 2
    assert len(kept_b) == 2
    # ...but the surviving tied-pair representative differs across input orders.
    survivor_a = next(r for r in kept_a if r[3] == 1000)
    survivor_b = next(r for r in kept_b if r[3] == 1000)
    assert survivor_a != survivor_b


# ---------------------------------------------------------------------------
# Helper-level tests
# ---------------------------------------------------------------------------

def test_content_hash_term_is_independent_of_column_set_ordering():
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])

    term_forward = pipeline._build_dedup_content_hash_term(COLS)
    term_reversed = pipeline._build_dedup_content_hash_term(list(reversed(COLS)))
    term_shuffled = pipeline._build_dedup_content_hash_term(
        ["distance", "match_id", "tick", "is_headshot",
         "victim_steam_id", "round_num", "killer_steam_id", "map_partition"]
    )

    assert term_forward == term_reversed == term_shuffled
    assert term_forward.startswith("md5(concat_ws('||',")
    assert term_forward.endswith(")) DESC")


def test_content_hash_term_excludes_volatile_ignore_columns():
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])

    with_volatile = pipeline._build_dedup_content_hash_term(COLS + ["ingest_date"])
    without_volatile = pipeline._build_dedup_content_hash_term(COLS)

    # The volatile column must not leak into the fingerprint, otherwise a
    # run-varying value would re-break dedup determinism.
    assert "ingest_date" not in with_volatile
    assert with_volatile == without_volatile


def test_content_hash_term_empty_columns_returns_blank_and_warns(caplog):
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])

    with caplog.at_level(logging.WARNING):
        result = pipeline._build_dedup_content_hash_term([])

    assert result == ""
    assert any(
        "content-hash tiebreak" in rec.getMessage() for rec in caplog.records
    )


def test_content_hash_term_only_ignored_columns_returns_blank():
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])

    # If the only available column is the volatile ignore-listed one, there is
    # nothing left to hash -> empty term (the dedup falls back to tick DESC alone).
    assert pipeline._build_dedup_content_hash_term(["ingest_date"]) == ""


def test_build_dedup_qualify_appends_hash_after_merge_sequence_by():
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])

    qualify = pipeline._build_dedup_qualify(COLS)

    # tick DESC must come first; the content hash is appended *after* it.
    assert "ORDER BY tick DESC, md5(concat_ws(" in qualify
    assert qualify.startswith(
        "ROW_NUMBER() OVER (PARTITION BY "
        "match_id, map_partition, round_num, tick, killer_steam_id, victim_steam_id "
        "ORDER BY tick DESC,"
    )


# ===========================================================================
# Every silver entity that removes duplicates has a TOTAL order
# ===========================================================================
#
# The tests below drive the REAL entity configuration (config.yaml and
# config_local.yaml, which the container runner uses) through the real pipeline
# classes. Spec (silver-data-integrity-spec.md, story 8): duplicate removal must
# give the same surviving row on every run. Observable form: tied rows (same
# dedup key, same merge_sequence_by value, different payload) must yield the same
# survivor for any input order and any DuckDB thread count.

import random
from pathlib import Path

import pytest

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"
CONFIG_FILES = ("config.yaml", "config_local.yaml")

# dq_rejected_maps writes DISTINCT rows of exactly its dedup-key columns, so two
# rows sharing the key are identical and no tie can exist.
KEY_ONLY_ENTITIES = {"dq_rejected_maps"}
# match_metadata builds its own SELECT (own QUALIFY); covered by its own test.
CUSTOM_SQL_ENTITIES = {"match_metadata"}
# Extra columns the bespoke event_index ordering refers to.
EXTRA_ORDER_COLUMNS = {
    "event_index": ["source_table", "event_type", "event_subtype", "event_key", "event_name"],
    "round_events": ["ct_score", "t_score", "start_tick"],
}


def _entity_names(config_file: str) -> list[str]:
    config = load_config(str(PIPELINE_DIR / config_file))
    return sorted(
        name
        for name, entity in config.entities.items()
        if entity.enabled
        and (entity.deduplication_keys or entity.merge_keys)
        and name not in KEY_ONLY_ENTITIES
        and name not in CUSTOM_SQL_ENTITIES
        and name in DUCKDB_PIPELINE_REGISTRY
    )


ENTITY_CASES = [(f, e) for f in CONFIG_FILES for e in _entity_names(f)]


def _real_pipeline(config_file: str, entity: str, con):
    config = load_config(str(PIPELINE_DIR / config_file))
    return DUCKDB_PIPELINE_REGISTRY[entity](con, config)


def _survivors(con, qualify: str, columns: list[str]) -> list[tuple]:
    cols = ", ".join(columns)
    return con.execute(
        f"SELECT {cols} FROM tied QUALIFY {qualify} ORDER BY {cols}"
    ).fetchall()


def _load_tied(con, columns: list[str], rows: list[tuple]) -> None:
    con.execute("DROP TABLE IF EXISTS tied")
    con.execute(
        "CREATE TABLE tied ("
        + ", ".join(
            f"{c} VARCHAR" if c.startswith("payload_") else f"{c} BIGINT" for c in columns
        )
        + ")"
    )
    placeholders = ", ".join("?" for _ in columns)
    con.executemany(f"INSERT INTO tied VALUES ({placeholders})", rows)


# Payload pairs of six physical duplicates that tie on every ordering column;
# includes NULL-vs-value swaps between the two columns.
PAYLOAD_VARIANTS = [
    ("a0", "b0"),
    (None, "x1"),
    ("x2", None),
    ("a3", None),
    (None, None),
    ("b5", "a5"),
]


@pytest.mark.parametrize("config_file,entity", ENTITY_CASES)
def test_every_dedup_entity_survivor_is_independent_of_input_order_and_threads(
    config_file, entity
):
    con = duckdb.connect(":memory:")
    pipeline = _real_pipeline(config_file, entity, con)
    ec = pipeline.entity_config
    keys = list(ec.deduplication_keys or ec.merge_keys)
    seq = ec.merge_sequence_by or "tick"
    key_cols = list(dict.fromkeys([*keys, seq, *EXTRA_ORDER_COLUMNS.get(entity, [])]))
    columns = key_cols + ["payload_a", "payload_b"]

    # 40 key groups x 6 physical duplicates differing only in payload.
    base_rows = [
        (*[group for _ in key_cols], pa_, pb_)
        for group in range(40)
        for pa_, pb_ in PAYLOAD_VARIANTS
    ]

    qualify = pipeline._build_dedup_qualify(columns)
    results = []
    for threads, seed in [(1, 0), (4, 1), (4, 2), (2, 3)]:
        con.execute(f"SET threads={threads}")
        rows = list(base_rows)
        if seed == 0:
            rows.reverse()
        else:
            random.Random(seed).shuffle(rows)
        _load_tied(con, columns, rows)
        survivors = _survivors(con, qualify, columns)
        assert len(survivors) == 40
        results.append(survivors)

    assert all(r == results[0] for r in results[1:])


def test_content_hash_distinguishes_null_in_different_columns():
    """concat_ws skips NULLs, so (NULL,'x') and ('x',NULL) must not hash alike."""
    con = duckdb.connect(":memory:")
    pipeline = _make_pipeline(con, dedup_tiebreak=["__deterministic_content_hash__"])
    term = pipeline._build_dedup_content_hash_term(["match_id", "payload_a", "payload_b"])
    assert term.endswith(" DESC")
    expression = term[: -len(" DESC")]
    con.execute("CREATE TABLE h (match_id BIGINT, payload_a VARCHAR, payload_b VARCHAR)")
    con.execute("INSERT INTO h VALUES (1, NULL, 'x'), (1, 'x', NULL)")
    distinct_hashes = con.execute(f"SELECT count(DISTINCT {expression}) FROM h").fetchone()[0]
    assert distinct_hashes == 2


# ---------------------------------------------------------------------------
# round_events: conflicting round rows (audit A10 / S8: 157 keys, 21 maps)
# ---------------------------------------------------------------------------
#
# Spec rule: the survivor is the row whose score sum equals the round number
# (ct_score and t_score are the scores AFTER the round, so a consistent row has
# ct_score + t_score == round_num), then the row with the latest start.

ROUND_COLS = [
    "match_id", "map_partition", "round_num", "start_tick", "end_tick",
    "ct_score", "t_score", "winner_team", "ingest_date",
]


def _round_pipeline(config_file: str):
    return _real_pipeline(config_file, "round_events", duckdb.connect(":memory:"))


def _round_survivors(pipeline, rows):
    con = pipeline.con
    con.execute("DROP TABLE IF EXISTS tied")
    con.execute(
        "CREATE TABLE tied (match_id BIGINT, map_partition BIGINT, round_num INTEGER, "
        "start_tick BIGINT, end_tick BIGINT, ct_score INTEGER, t_score INTEGER, "
        "winner_team INTEGER, ingest_date VARCHAR)"
    )
    con.executemany("INSERT INTO tied VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    qualify = pipeline._build_dedup_qualify(ROUND_COLS)
    return con.execute(
        f"SELECT * FROM tied QUALIFY {qualify} ORDER BY match_id, map_partition, round_num"
    ).fetchall()


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_round_events_score_consistent_row_beats_later_inconsistent_row(config_file):
    pipeline = _round_pipeline(config_file)
    consistent = (7, 1, 5, 1000, 2000, 3, 2, 3, "d1")  # 3 + 2 == 5
    inconsistent_later = (7, 1, 5, 9000, 9500, 3, 1, 3, "d1")  # 3 + 1 != 5, later start
    for order in ([consistent, inconsistent_later], [inconsistent_later, consistent]):
        assert _round_survivors(pipeline, order) == [consistent]


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_round_events_among_consistent_rows_latest_start_wins(config_file):
    pipeline = _round_pipeline(config_file)
    early = (7, 1, 5, 1000, 2000, 3, 2, 3, "d1")
    late = (7, 1, 5, 4000, 5000, 2, 3, 2, "d1")  # also 2 + 3 == 5
    for order in ([early, late], [late, early]):
        assert _round_survivors(pipeline, order) == [late]


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_round_events_no_consistent_row_latest_start_wins_then_content(config_file):
    pipeline = _round_pipeline(config_file)
    early = (7, 1, 5, 1000, 2000, 1, 1, 3, "d1")
    late = (7, 1, 5, 4000, 5000, 4, 4, 2, "d1")
    for order in ([early, late], [late, early]):
        assert _round_survivors(pipeline, order) == [late]

    # Identical start: content decides, independent of input order.
    twin_a = (7, 1, 5, 4000, 5000, 4, 4, 2, "d1")
    twin_b = (7, 1, 5, 4000, 5001, 4, 4, 3, "d1")
    first = _round_survivors(pipeline, [twin_a, twin_b])
    second = _round_survivors(pipeline, [twin_b, twin_a])
    assert first == second and len(first) == 1


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_round_events_null_start_does_not_beat_a_real_start(config_file):
    pipeline = _round_pipeline(config_file)
    with_start = (7, 1, 5, 1000, 2000, 3, 2, 3, "d1")
    null_start = (7, 1, 5, None, 2000, 2, 3, 2, "d1")  # both consistent
    for order in ([with_start, null_start], [null_start, with_start]):
        assert _round_survivors(pipeline, order) == [with_start]


@pytest.mark.parametrize("config_file", CONFIG_FILES)
def test_round_events_157_conflicting_keys_resolve_to_the_consistent_row(config_file):
    """Scale case mirroring the audit: 157 round keys, each with one consistent and
    one conflicting copy; the conflicting copy starts later on half of them."""
    pipeline = _round_pipeline(config_file)
    rows, expected = [], []
    for i in range(157):
        match_id = 1000 + i // 8
        round_num = 5 + i % 8
        ct = round_num // 2
        good = (match_id, 1, round_num, 10_000 + i, 20_000 + i, ct, round_num - ct, 3, "d1")
        bad_start = good[3] + (500 if i % 2 else -500)
        bad = (match_id, 1, round_num, bad_start, bad_start + 1000, ct + 1, round_num - ct, 2, "d1")
        rows += [good, bad]
        expected.append(good)
    random.Random(8).shuffle(rows)
    survivors = _round_survivors(pipeline, rows)
    assert survivors == sorted(expected, key=lambda r: (r[0], r[1], r[2]))


# ---------------------------------------------------------------------------
# match_metadata: own SELECT with own QUALIFY
# ---------------------------------------------------------------------------

def test_match_metadata_tied_candidates_survive_independent_of_input_order_and_threads():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.map_name_repair.enabled = False
    con = duckdb.connect(":memory:")
    pipeline = DUCKDB_PIPELINE_REGISTRY["match_metadata"](con, config)
    metadata_columns = list(pipeline._MATCH_METADATA_COLUMNS)
    columns = metadata_columns + ["round_num"]
    # Candidate rows for one map that tie on completeness, match_datetime and
    # round_num but differ in payload (team names / event name / hltv id).
    base = {
        "match_id": 7, "map_partition": 1, "match_date": "2026-05-01", "map_name": "de_mirage",
        "match_key": 9, "match_date_key": 20260501, "match_datetime": "2026-05-01 10:00:00",
        "event_key": 3, "event_name": "Cup", "team1_key": 1, "team2_key": 2,
        "team1_name": "Alpha", "team2_name": "Beta", "team1_hltv_id": 11, "team2_hltv_id": 12,
        "ingest_date": "2026-05-02", "round_num": 30,
    }
    variants = [
        {},
        {"team1_name": "Alpha 2"},
        {"team2_name": "Beta 2"},
        {"event_name": "Cup 2"},
        {"team1_name": "Zed", "team2_name": "Yak"},
        {"team1_hltv_id": 99},
    ]
    rows = [tuple({**base, **v}[c] for c in columns) for v in variants]

    results = []
    for threads, seed in [(1, 0), (4, 1), (4, 2)]:
        con.execute(f"SET threads={threads}")
        ordered = list(rows)
        if seed == 0:
            ordered.reverse()
        else:
            random.Random(seed).shuffle(ordered)
        con.execute("DROP TABLE IF EXISTS mm_src")
        con.execute(
            "CREATE TABLE mm_src ("
            "match_id BIGINT, map_partition BIGINT, match_date DATE, map_name VARCHAR, "
            "match_key BIGINT, match_date_key INTEGER, match_datetime TIMESTAMP, "
            "event_key BIGINT, event_name VARCHAR, team1_key BIGINT, team2_key BIGINT, "
            "team1_name VARCHAR, team2_name VARCHAR, team1_hltv_id INTEGER, "
            "team2_hltv_id INTEGER, ingest_date DATE, round_num INTEGER)"
        )
        con.executemany(
            "INSERT INTO mm_src VALUES (" + ", ".join("?" * len(columns)) + ")", ordered
        )
        sql = pipeline._build_transform_sql("mm_src")
        out = con.execute(
            "SELECT " + ", ".join(metadata_columns) + f" FROM ({sql}) ORDER BY match_id"
        ).fetchall()
        assert len(out) == 1
        results.append(out)
    assert all(r == results[0] for r in results[1:])


@pytest.mark.parametrize("entity", ["player_states", "round_events"])
def test_dedup_survivor_is_identical_for_one_and_many_threads_on_a_parallel_sized_table(entity):
    """300k rows span several DuckDB row groups, so 8 threads really scan in parallel."""
    con = duckdb.connect(":memory:")
    pipeline = _real_pipeline("config.yaml", entity, con)
    ec = pipeline.entity_config
    keys = list(ec.deduplication_keys)
    seq = ec.merge_sequence_by
    key_cols = list(dict.fromkeys([*keys, seq, *EXTRA_ORDER_COLUMNS.get(entity, [])]))
    columns = key_cols + ["payload_a"]
    qualify = pipeline._build_dedup_qualify(columns)
    select_keys = ", ".join(f"(g // 7) AS {c}" for c in key_cols)
    con.execute(
        f"CREATE TABLE tied AS SELECT {select_keys}, CAST(hash(g) AS VARCHAR) AS payload_a "
        "FROM range(300000) t(g)"
    )
    outputs = []
    for threads in (1, 8):
        con.execute(f"SET threads={threads}")
        outputs.append(
            con.execute(
                f"SELECT md5(string_agg(payload_a, ',' ORDER BY {keys[-1]})), count(*) "
                f"FROM (SELECT * FROM tied QUALIFY {qualify})"
            ).fetchall()
        )
    assert outputs[0] == outputs[1]
    assert outputs[0][0][1] == 300000 // 7 + 1
