# Shared platform primitives — plan

Spec: `shared_platform_primitives_spec.md`. Status: draft for refinement (2026-11-03).
Base: integration branch created from `origin/main` after the duel rating epic is merged, because the duel module is the first consumer.

## Approach
- New distribution `common/` (`cs-platform-common`, import `cs_platform_common`) with two capability modules:
  `weapon_prices` and `lake_access`. No file name carries a version or a circumstance.
- `lake_access` is built from the best parts that exist, not written from scratch:
  credential validation and redaction from `gold/gold_pipeline/ovh_s3_credentials.py` (and its tests as the starting
  suite; OVH is the only target, MinIO code is deleted, not ported); DuckDB secret/bootstrap from the agent
  (`query_engine.py:739-790`, the only one with configurable SSL, URL style, region and SQL escaping); resilience
  settings from `silver/pipeline/duckdb_runner.py:136-156`; reachability preflight from the map loader
  (`player_second_half_kills_duckdb_loader.py:90-110`).
- Reused, not copied: `WEAPON_TYPE_MAP` stays in `silver/enum_mappings.py` (the names are the shared vocabulary; the
  common package does not import silver). Each migrated consumer deletes its own copy in the same task.
- Consumers move one group per task; each task keeps its component's CI green and deletes the old code it replaces.
- Waves: 1 investigations; 2 package skeleton and lake settings; 3 prices, DuckDB builder, adapters, docs; 4 first
  consumers; 5 core consumers; 6 silver prices. Waves 4-6 can be cut or postponed without breaking waves 1-3.

## Waves and tasks

### Wave 1 — investigations (no product code)
**T1 — Verify weapon prices (investigation)**
- Objective: a verified price table with sources.
- Scope: find a primary source for CS2 buy prices (Valve game data such as `items_game` `in_game_price`, or official
  patch notes; a community wiki only as a cross-check) and record URL/file, version/date. Cover every priced item in
  `WEAPON_TYPE_MAP` (pistols, SMGs, heavy, rifles, Zeus, armour, defuse kit, health shot, grenades) and state for each
  unpriced item why. Compare with the three copies and list every difference with a recommendation (also whether
  M4A1 in silver means M4A1-S and whether the Molotov/Incendiary 850 has any source). List which weapon names occur in
  silver `kill_events`/`economy` data on a real sample, to catch names missing from the table.
- Output: `<epic dir>/research/weapon-prices.md` with the table in machine-readable form (CSV block).
- Acceptance: every row has a source and a date; every difference against the existing copies has a decision proposal;
  no code in the repository changes.
- How to test: **Implementer tests:** none (research). **Review focus:** that each number traces to a primary source
  and that the source is for CS2, not CS:GO.

**T2 — Packaging and import mechanism (investigation)**
- Objective: decide how every consumer installs and imports `cs-platform-common`.
- Scope: for ml (CI install lines, cwd `ml/`), gold (`gold-tests.yml`, py3.11), silver (`silver-pipeline-tests.yml`),
  pipeline (Airflow image `_PIP_ADDITIONAL_REQUIREMENTS`, compose files), commentary (`-e .`), dashboards scripts and
  agent (four-distribution release pipeline, `generate_release.py`, exact pins, PEP 503 index): the exact install line
  or file change; what the agent release needs to ship the package (fifth distribution vs vendoring); CI path
  triggers that must include `common/**`.
- Output: `<epic dir>/research/packaging.md` with a per-consumer change list and the recommended mechanism.
- Acceptance: every consumer has a concrete, tested-on-paper change; risks to the agent release are listed.
- How to test: **Implementer tests:** a throwaway venv per install line proving `import cs_platform_common` works and
  that an unrelated import path does not shadow it. **Review focus:** the agent release gate and pins.

### Wave 2 — package skeleton and lake settings (depends on wave 1)
**T3 — `common/` package skeleton, CI, and lake settings (scope of T5 below)**
- Scope: `common/pyproject.toml`, `cs_platform_common/__init__.py`, own CI workflow (path filters `common/**`), lint
  and type configuration matching the repo; install mechanism chosen in T2 for the package's own tests; and the
  `lake_access` settings, target selection and credentials described under T5.
- Acceptance: the package installs in a clean venv on py3.11 and py3.12; CI job runs; T5's acceptance holds.
- How to test: **Implementer tests:** install-and-import test plus T5's tests. **Review focus:** CI triggers, python
  versions, secret leakage.

### Wave 3 — prices, DuckDB builder, adapters, docs (depends on wave 2)
**T4 — `weapon_prices` module**
- Scope: the verified table from T1 as a constant keyed by canonical weapon name; `price_of(name)` case-insensitive
  returning a price, an explicit "unpriced" result, or raising for unknown names (decision from T1); a `names()`
  accessor; the source and date in the module docstring. Docs: a short section in the game-constants documentation stating the table is the single copy.
- Acceptance: all purchasable names in `WEAPON_TYPE_MAP` resolve; values equal the T1 CSV.
- How to test: **Implementer tests:** the expected values come from the T1 CSV stored as a test fixture
  (captured from a real external source), a test that every purchasable name in `silver.enum_mappings.WEAPON_TYPE_MAP`
  is covered (the test may import silver; the package does not), case-insensitivity, unknown vs unpriced. No TDD needed.
  **Review focus:** unknown-versus-free semantics, no hidden zero defaults.

**T5 — Lake settings and credentials (delivered inside T3; scope kept here)**
- Scope: the settings dataclass with validation, `from_environment(environ=None)`, redaction, endpoint normalisation,
  the `OVH_S3_*` contract. Starting point: the gold resolver and its tests, moved into the package; the gold file and
  its importers (gold, `silver/maintenance/delta_backend.py`) are updated in the migration tasks (T13, T14).
- Acceptance: every validation rule of the gold resolver still holds; missing and malformed values name the variable
  only; no default credentials and no http endpoint are accepted anywhere in the module.
- How to test: **Implementer tests:** port the gold tests first (red-green: they pin the behaviour), add redaction
  tests and a scheme normalisation table. TDD warranted: security-relevant validation.
  **Review focus:** secret leakage in exceptions/reprs, fail-closed behaviour.

**T6 — DuckDB connection builder**
- Depends on T3 (T5). Scope: `connect(settings, extensions=..., threads=..., memory_limit=...)`, secret DDL builder with
  escaping, httpfs resilience settings, optional bounded reachability preflight, `scan_path(prefix)` helper for
  `s3://bucket/prefix`. Uses an injectable DuckDB module for tests.
- Acceptance: the generated DDL matches the agent's for the same settings (agent tests are the reference).
- How to test: **Implementer tests:** fake-connection tests recording statements (pattern: agent
  `FakeDuckDbConnection`), escaping tests with quotes in secrets, preflight on a closed local port within the bound.
  One opt-in test against real OVH with read-only credentials from the environment. **Review focus:** SQL escaping,
  no secret in logs.

**T7 — delta-rs storage options and boto3 adapters**
- Depends on T3 (T5). Scope: `storage_options()` (upper-case `AWS_*` keys as gold, plus the unsafe-rename flag where OVH
  requires it), lower-case variant for the silver base pipeline if T2 shows it is needed, and boto3 client kwargs
  (`signature_version=s3v4`, path addressing). Redacted representation of options.
- Acceptance: options for the OVH profile equal gold's current `get_ovh_storage_options` output on a fixed fake env.
- How to test: **Implementer tests:** golden comparison with the current gold function (captured output stored with
  the command that regenerates it), redaction. **Review focus:** key names and flags delta-rs actually needs.

**T8 — Convention page in the docs**
- Scope: `docs/development.md#configuration-and-secrets` (env contract table, targets, rules: no defaults, import
  `lake_access`, how Evidence/Rill/dbt map to the names), note on stale MinIO-only
  statements in module agent-instruction files (listed, not rewritten here).
- Acceptance: page under 200 lines; every variable name in it exists in `lake_access`.
- How to test: **Implementer tests:** a test that parses the page's variable table and checks each name against the
  module's contract constants. **Review focus:** accuracy against T5.

### Wave 4 — first consumers (depends on wave 3)
**T9 — Duel rating module**
- Scope: `ml/player_duel_rating` uses `weapon_prices` and `lake_access`; remove `WEAPON_PRICES`, `LakeCredentials`,
  `_lake_connection`, own env reads; endpoint and bucket come from the contract, so `data.endpoint` (shipped as
  `http://127.0.0.1:9000`) and `data.bucket` leave the configuration (the silver prefix stays there). If a verified price differs from the old value, bump `EXTRACTION_RULES_VERSION` and record the effect on
  the duel table. Update CI install line and `GATE_TESTS`.
- Acceptance: duel tests green; a `run` on one month produces the same ranking as before except for documented price
  effects.
- How to test: **Implementer tests:** existing tests keep passing with the injected sources; add a test that no
  `os.environ` read remains in the module outside `lake_access`. **Review focus:** configuration hash, cache key.

**T10 — ml strength rating and map prediction loader**
- Scope: replace `duckdb_access.py` secret code and the loader's `_connect` with `lake_access`, remove MinIO defaults;
  keep the table/view construction. Keep the loader's S3 preflight behaviour through T6.
- How to test: **Implementer tests:** existing loader tests and the S3 preflight test pass against the new builder.
  **Review focus:** the `GOLD_LAYER_REPO` sys.path hack interplay.

**T11 — commentary**
- Scope: `duckdb_gold.py` uses `lake_access`; import-time env reads removed (construct settings in `connect()`);
  `pyproject` depends on `cs-platform-common`; CI install line.
- How to test: **Implementer tests:** import test plus a fake-connection test of the new `connect()`. **Review
  focus:** OVH reachability that this module never had.

**T12 — dashboards scripts and contract**
- Scope: `bootstrap_evidence_views_duckdb.py` uses `lake_access`; `build-duckdb-main.mjs` and Rill connector read
  the documented names (mapping table in T8's page), keeping the VPS TLS-proxy workaround documented.
- How to test: **Implementer tests:** existing `test_build_duckdb_main_ovh.py` stays green; a Python test for the
  bootstrap script with a fake environment. **Review focus:** the Node script is unchanged in behaviour for OVH.

### Wave 5 — core consumers (depends on wave 4)
**T13 — gold**: `delta_writer.get_storage_options`, dbt `on-run-start` env names, `ovh_s3_credentials` replaced by
`lake_access` (the gold file is deleted, no re-export). **T14 — silver connections** (`duckdb_runner.py`,
`duckdb_base_pipeline.py`, `delta_ops.py`, `delta_backend.py`): replace the connection and options code, delete the
`minio` delta target and the `CS2_MINIO_*` reads, fix the hard-coded `USE_SSL false`; keep resilience settings. **T15 — pipeline** (`minio_client.py`, DAG task helpers):
remove the `minioadmin`/`minio123` defaults, `secure` derived from the target. **T16 — agent**: `settings.py` builds
`lake_access` settings from `CS2_AGENT_QUERY_ENGINE__*` names or the contract (decision from T2), `query_engine.py`
uses the shared builder, release pipeline ships/pins the package.
- How to test (each): **Implementer tests:** the component's existing S3-config tests stay green (silver
  `test_s3_connection_config.py`, gold `test_gold_s3_env_derivation.py`, agent `test_query_engine.py`, pipeline
  client-config tests); golden comparison of the options/DDL against the pre-change output. **Review focus:** a
  production environment file still works unchanged (names), release gates for the agent.

### Wave 6 — silver prices (depends on wave 5 and T1)
**T17 — silver uses `weapon_prices`**: `_WEAPON_PRICE_MAP` by id becomes a lookup through `WEAPON_TYPE_MAP` names;
the legacy Spark `economy_events.py` is either switched or marked as legacy with a comment (decision at the time);
golden tests updated; a report listing the changed columns (`item_value` and what derives from it in gold/ml) and a
rebuild plan with the affected `match_date` range. The rebuild itself is not a task of this epic.
- Acceptance: silver tests green with the new golden values; the report names every changed value.
- How to test: **Implementer tests:** the characterization goldens (`test_duckdb_run_characterization_goldens.py`) are
  regenerated with the command that regenerates them and each change is reviewed against T1's table.
  **Review focus:** which downstream tables change; no silent change to unrelated columns.

## Smoke scenarios (run once on the integration branch before the epic review)
1. **Prices import.** In a clean venv created with the install line chosen in T2, import `cs_platform_common` and
   look up every purchasable weapon in `WEAPON_TYPE_MAP`. Expected: each equals the verified CSV; an unknown name is
   reported as unknown. Performance: import under 1 s.
2. **Real lake read, OVH.** With the production-style `OVH_S3_*` variables in the environment, open a connection via
   `lake_access` and count `kill_events` rows for one `match_date` from silver. Expected: non-zero count equal to the
   count from the pre-change silver connection code on the same day. Performance: connection setup under 3 s.
3. **Old names are gone.** With only the legacy variables set (`MINIO_*`, `CS2_MINIO_*`, `S3_*`) and none of the
   contract, a migrated consumer stops at its first call with an error naming the missing contract variable.
4. **Duel run.** `run` of the duel rating for one recent month on `cuda` through the migrated module.
   Expected: ranking equals the previous run except for documented price effects; no `os.environ` access outside
   `lake_access`. Performance: cache hit overhead and fit within the existing duel budgets.
5. **Each migrated consumer starts and reads once**: ml strength rating `connect()` returns gold rows; commentary
   `connect()` reads one gold table; agent query engine answers one gold query; dashboards bootstrap builds its views
   for one source; gold `get_storage_options` output equals the golden; silver runner reads one day of `kill_events`;
   pipeline client lists a prefix. Expected: each succeeds with only contract variables set. Performance: no consumer
   is slower than before by more than 10% on this read.
6. **Fail closed.** With one required variable removed, a consumer's first call raises an error naming that variable
   before any network access and prints no secret. (One valid-flow-only exception to the smoke rule: this is the
   epic's core promise.)
7. **Silver prices (if wave 6 ships).** Run the silver economy transform on one day; changed `item_value` rows are
   exactly the ones the report lists.

## Dependencies
T1, T2 -> T3 (includes T5) -> T4, T6, T7, T8 (T4 also needs T1; T8 documents the contract fixed in T3);
T4, T6, T7 -> T9..T12; T9..T12 -> T13..T16; T4, T14 -> T17. Run tasks: none (the silver rebuild after T17 is a separate run task created when its plan is approved).
