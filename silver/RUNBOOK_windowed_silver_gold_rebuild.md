# Runbook — Windowed full rebuild of Silver (DuckDB) + Gold (dbt)

**Goal:** Fully rebuild **silver** (from existing bronze, *no demo re-parse*) and then **gold**, over
`2026-01-24 → 2026-06-10`, processed in **1-month windows**, with a documented fallback to **2–3 week**
(or weekly) windows on OOM / failure.

**Code:** this monorepo: `silver/` (DuckDB engine only) and `gold/` (dbt on DuckDB, gold_v2).
**Run environment:** the batch host, through `lake_runs`. Setup and delivery of a commit are in `docs/deployment.md`; secrets, write targets, run status and memory sizing are
set by your host configuration and secret files; `python -m lake_runs --help` lists the commands. Below, `lr` stands for
`python3 -m lake_runs --config deploy/hosts/<host>.json`, and `secrets/` under the host's base directory holds
`ovh-s3.env`, `identity-resolution.env` and `gold-platform-pg.env`.
**Engine fact:** This reads **bronze** Delta from the OVH lake and rewrites **silver** Delta to the OVH lake. Bronze is
untouched — this is a *rebuild from bronze*, NOT a `.dem` re-parse.

---

## 1. Do we need to change the silver runner? → **No.**

See `pipeline/run_outputs.py`:

- the entities keep their rows on local disk (the DuckDB temp directory) until the last one has finished;
- each output table then gets one commit, `mode="overwrite"` **with `predicate=(match_date within the window)`**
  (**replaceWhere, the window's partitions only**), also when the commit creates the table.

**Consequence:** writes are **scoped to the window's `match_date` partitions**. Windows of any size are safe,
idempotent, and composable — a window only replaces *its own* days; a run that dies before its commits leaves
the output tables as they were, and re-running a window after an OOM replaces those days (no duplicates). A run
records its days in `unfinished_window_dates` first and removes them when it has finished, so the next incremental
selection picks the days of a run that did not ([which runs are not recorded](README.md#windowed-idempotent-writes)).
Windowing is orchestration, not a code change.

---

### Update: which dates, and dates that now yield nothing

- Choosing the dates is not manual: `lr start select --silver live --mode incremental|backfill [--window FROM:TO]` runs `pipeline.window_selection`, whose log prints `SILVER_SELECTION_JSON={"dates": [...], "ranges": [[from, to], ...]}` from bronze `round_events` (`ingest_date`) and silver `match_metadata` (`transformation_timestamp`), and adds the dates of silver `unfinished_window_dates` (window runs that did not finish; a window that never started, or a run that died before writing its record, is not there). With deferral on it also reads silver `deferred_match_maps`, judges those maps again against the identity database (`identity-resolution.env`; the run fails without it) and adds the dates of released matches, listed as `released_matches` in the line ([deferred matches](README.md#deferred-matches)). Pass each range as a `--window`. The selection lists the files of the two Delta logs and reads rows only for the dates that could be selected (a date silver built from files that have not changed since is left out); with a window only that match_date range is considered. `--full-read` (a flag of `pipeline.window_selection`) reads both tables whole, and is the check for a bronze file removed without a replacement, which the logs cannot show. Rules: an unpublished wiki page, section "Coverage".
- A window run also deletes the dates of its window that its entities no longer produce (log line "Clearing ... match_date partition(s) not produced by this run"). Re-running a window after bronze lost or moved a map therefore removes the stale rows; it is still safe to re-run any window.

---

## 2. Preconditions (check before starting)

- [ ] The commit to run is delivered to the server and `secrets/` holds the three files. `start` refuses a missing or readable secret file and an image that is not built.
- [ ] `df -h / /srv/cs-platform` on the server shows room for images (on `/`) and DuckDB spill (on `/srv/cs-platform`).
- [ ] **Identity database**, the platform Postgres database (HLTV metadata and identity tables), is running and
      populated. Silver finds it only through the DSN in `IDENTITY_RESOLUTION_POSTGRES_DSN`, set in
      `secrets/identity-resolution.env`. A silver run writes to it (schema `identity_resolution`), scratch runs
      included.
- [ ] The replay gate has judged the current silver (`lr start replay --silver live`).
- [ ] (Confirm once) `EconomyEventsDuckDBPipeline` does not self-repair from `silver.economy_events`
      (would be circular). `economy_events` is therefore built with authority `bronze`.

**Resource knobs** come from the host configuration (`--config` or `CS_PLATFORM_HOST_CONFIG`; keys as in
`deploy/hosts/home_server.example.json`): DuckDB threads and memory limit, container memory cap, gold dbt threads. Spill goes to `/srv/cs-platform`.

---

## 3. Windows

| # | Window | Notes |
|---|--------|-------|
| W1 | `2026-01-24` → `2026-01-31` | partial first month (light) |
| W2 | `2026-02-01` → `2026-02-28` | position samples now carry rows (silver fills `round_time` from `team_states`) |
| W3 | `2026-03-01` → `2026-03-31` | event-states fallback until 2026-03-17 (by design) |
| W4 | `2026-04-01` → `2026-04-30` | |
| W5 | `2026-05-01` → `2026-05-31` | |
| W6 | `2026-06-01` → `2026-06-10` | partial last |

**Fallback early windows are expected**, not failures: event-state tables are fallback before `2026-03-17`.

**OOM / failure fallback:** split the offending month in half (~2 weeks), e.g. `2026-03-01→2026-03-15` then
`2026-03-16→2026-03-31`; if still OOM, go weekly. Because writes are per-day idempotent, re-running a
shrunk sub-window is always safe (it re-overwrites those days).

---

## 4. Phase A — Silver (per window: economy first, then the rest)

On the server, from `/srv/cs-platform/current`:

```bash
lr start silver --scratch NAME --window 2026-01-24:2026-01-31 --window 2026-02-01:2026-02-28
lr start silver --write-live silver --window 2026-01-24:2026-01-31      # deliberate: rewrites live silver
```

For each window the container (`silver/docker/run_silver_window.sh`) runs one build process, retrying the whole
process up to 8 times (a run is idempotent), and writes under the one target of the run. A process killed by the
memory limit (exit 137) is retried once; a second such kill fails the window. Each attempt spills into a directory
of its own, which is removed when the attempt ends. Windows run in the order given; the first failed window
ends the run.

**Several runs at once.** The host configuration's `max_concurrent_runs` allows that many runs of one kind to run
beside each other, each under its own memory cap. Give each run its own dates: a start that shares a date with a
running run writing the same prefix is refused. A match of an unmapped player is judged against the identity data
as it is when its window starts, so a window does not see what a window running beside it adds.

### One process: `economy_events` first (the SteamID authority), then everything else
`--entities economy_events kill_events damage_events flash_events grenade_events weapon_fire_events player_states
player_event_states event_state_availability team_states team_event_states event_index bomb_events round_events
freeze_events dq_rejected_maps --steam-id-authority-source economy_events --steam-id-authority-layer silver
--steam-id-authority-layer-for economy_events=bronze`
> `economy_events` has its authority pinned to `bronze` so economy is **not** contaminated by `player_states`; it is
> the source of truth. Every other entity repairs from the `silver.economy_events` rows the run holds **for the same
> days** (committed to the run's target at the end of the run): the runner builds the authority source entity before
> the entities that read it, and skips them if it failed. `match_metadata` auto-prepends and `dq_rejected_maps` is
> forced last;
> it rewrites the rejected-maps rows of every date in the window (even when none are rejected), so a window run
> without it leaves stale verdicts.

**Smoke test first (strongly recommended):** one day (`--window 2026-04-11`) into a scratch prefix, confirm silver
looks right and that the SteamID repair fired (authority line shows registered rows; spot-check a known mislabeled
player), *then* start W1.

**Per-window success check:** `lr status RUN_ID` shows the window `succeeded`; its log prints
`OK <entity>: success` per entity plus bronze/silver row counts, and `Registered maps: N player rows` (not
`Skipped`) under `Identity resolution:`. Any `ERROR <entity>: FAILED` → that entity for that window failed (others
still ran); fix and re-run just that window (idempotent).

---

## 5. Phase B — Gold V2 (after the matching silver windows are done)

**Silver and gold of a window in one run.** The daily DAG builds both with one command, and a rebuild can too
instead of Phase A followed by Phase B:

```bash
lr start silver-gold --scratch NAME --window 2026-04-01:2026-04-30
lr start silver-gold --write-live silver --write-live-gold warehouse/gold_v2 --window 2026-04-01:2026-04-30
```

Each window is a silver step and then a gold step; the gold step reads the silver window from a copy the silver
step wrote on the host's disk (removed after the gold step), not from the lake. The container gets the larger of
the silver and gold memory caps, each step its own DuckDB limits; `--test` runs the dbt tests of each window. When
gold fails, the run fails with that window's silver already written: start the window again, which rebuilds both.

**Gold only** (silver already built, or after a change of the gold code):

```bash
lr start gold --scratch NAME --silver scratch:NAME --window 2026-04-01:2026-04-30
lr start gold --write-live warehouse/gold_v2 --silver live --window 2026-04-01:2026-04-30 --test
```

For each `--window` the container runs `gold/scripts/rebuild_gold_v2_dbt_weekly.py`, which splits it into weekly
build windows (one dbt process per window, selector `+tag:gold_v2`, dbt threads from the host configuration's
`gold_dbt_threads`). Marts partition-overwrite by `match_date`, so re-running a
window is idempotent. Legacy gold (`tag:gold`) is frozen and is not built. A change of a gold table schema needs the
driver's `--schema-evolution`, which `lake_runs` does not pass.

---

## 6. Validation (after all windows)

- Replay gate: `lr start replay --silver scratch:NAME` (or `live`); report in the run directory.
- Gold DQ gates: `dbt build` runs the selected tests per window; `--test` adds a separate `dbt test` per window.
  `WARN` results do not fail the build.
- Identity diagnostics, with read-only DuckDB over the lake tables (`delta_scan`): team flicker (`team_hltv_id`s
  with more than one canonical name, about 0, allowlist only), team fracture (share of stints with NULL or synthetic
  `team_hltv_id`, materially below 30%), and a known mislabeled player whose `steam_id_64` is consistent across
  kill, damage and other events.

---

## 7. Troubleshooting

| Symptom | Action |
|--------|--------|
| Status `failed`, **out of memory** | Split that window into about 2 weeks, then weekly; start a new run (idempotent). |
| Run fails with **`identity_resolution_failed`** | The identity database is down, unreachable or not populated, or `identity-resolution.env` lacks the DSN or is stale (rerun the host provisioning's `secrets` step). Fix before continuing. |
| Lake reads/writes hang, 403, or exit 2 | Check the five `OVH_S3_*` values (`secrets/ovh-s3.env` from the host provisioning's `secrets` step; exit 2 names a missing one), the https OVH endpoint and that the key may write the bucket. |
| One entity fails, others ok | Per-entity isolation — re-run just that window; only the failed entity's days need redoing (idempotent). The next incremental selection picks the window's days too. |
| A window partially wrote then died | Start the same (or a smaller) window again — every table's commit replaces the window's dates; no dedup needed. The next incremental selection picks its days too. |
| `start` says other runs are running | `lr status`; wait, or `docker stop cs-lake-run-<run_id>`. The host takes `max_concurrent_runs` runs of one kind, never two writing the same dates. |

---

## 8. Why this is safe to restart anywhere

Silver writes are **one `replaceWhere` commit per table over the window's days**,
and gold marts are **incremental partition-overwrite by `match_date`**. So at both layers, *the unit of
idempotency is one `match_date`*. Any window (or sub-window) can be re-run at will; it replaces exactly its
days and leaves every other day intact. That is what makes the OOM-shrink fallback free.
