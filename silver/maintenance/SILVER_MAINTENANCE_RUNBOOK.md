# Silver Delta maintenance runbook

Recurring compaction + vacuum for every silver Delta table. Generalises the
proven bronze job (`pipeline/dags/cs2_bronze_v2_delta_maintenance.py`) to
silver, on a schedule, with a config-driven storage backend.

Code: `silver/maintenance/silver_delta_maintenance.py` (the job logic,
runnable standalone) + `silver/maintenance/delta_backend.py` (backend
selection) + `pipeline/dags/cs2_silver_delta_maintenance.py` (the Airflow
DAG wrapper) + `pipeline/dags/tasks/silver_delta_maintenance_tasks.py`.

> **Current state.** The `minio` target, `MinioConfig`, `MinioDeltaTarget`,
> `CS2_MINIO_*` and the trusted-host allowlist described in the historical sections below
> were removed: the only target is `ovh`, built from the five required `OVH_S3_*`
> variables through `cs_platform_common.lake_access` (`docs/development.md#configuration-and-secrets`).
> `silver.maintenance.delta_ops.build_s3_client` / `build_duckdb_connection` and
> `delta_backend.OvhDeltaTarget` delegate to `boto3_client_kwargs`, `connect` and
> `storage_options(..., allow_unsafe_rename=True)` (this job is the single writer). The
> fail-closed `CS2_DELTA_TARGET` selector remains and accepts only `ovh`. The sections
> below are the historical record and keep their MinIO-era wording; where they conflict with
> this note, this note wins.

## Observable Outcome: the SCHEDULED path, green

The task's Observable Outcome is "a scheduled silver maintenance job runs
green". Until round 3 that had never happened -- every green run was a
`dags trigger` manual run, and the one and only scheduled run had FAILED.

**Achieved 2026-07-25.** `dag_run` row, from the Airflow metadata DB:

| field | value |
| --- | --- |
| `run_id` | `scheduled__2026-07-25T02:30:00+00:00` |
| `run_type` | **`scheduled`** |
| `state` | **`success`** |
| `logical_date` | `2026-07-25 02:30:00+00` (= 04:30 Europe/Warsaw) |
| start / end | `12:34:56.476156+00` / `12:35:51.503707+00` (55s) |

All three task instances `success`: `build_silver_maintenance_plan`,
`run_silver_maintenance`, `publish_silver_maintenance_report`. Task log:
`SILVER_DELTA_MAINTENANCE_SUMMARY target=minio table_count=19 succeeded=19
failed=[] retention_hours=168 dry_run=False`.

The report that run returned is checked in verbatim at
`manifests/maintenance_scheduled_run_result.json` (pulled from its XCom -- the
DAG itself cannot write it, because `pipeline/docker-compose.yaml` mounts
`../silver` **read-only** into the worker by design, so the job never writes
into its own source tree). From that artifact: `target=minio`,
`retention_hours=168`, `retention_floor_hours=168`,
`writer_quiet_period_minutes=30` (the default, un-narrowed), 19/19 tables
`ok`, `failed_tables: []`, every table's vacuum `full=true` and
`retention_hours=168`, and the newest `_delta_log` commit at run start was
`11:46:45Z` -- 48 minutes before the run, so AC4's window was satisfied on
merit, not by narrowing it.

**Why the earlier scheduled run failed, and why that was stale rather than a
live defect** (diagnosed from the task log, not assumed): try 1 of
`run_silver_maintenance` at `10:20:38Z` died with

```
EndpointConnectionError: Could not connect to the endpoint URL:
"http://127.0.0.1:9000/example-legacy-lake-bucket?list-type=2&prefix=silver%2F&..."
  -> NewConnectionError -> ConnectionRefusedError: [Errno 111] Connection refused
```

raised from `silver/maintenance/delta_ops.py::list_silver_tables`. Inside a
container `127.0.0.1:9000` is the container itself, not MinIO --
`MinioConfig.from_env()`'s host-correct default is meaningless there. The M1
fix that adds `CS2_MINIO_ENDPOINT: ${MINIO_ENDPOINT_INTERNAL:-http://minio:9000}`
to `pipeline/docker-compose.yaml` had not yet been applied when that run
executed; the worker container carrying it was created at `11:02:10Z`, i.e.
**after** the failure. The current worker has
`CS2_MINIO_ENDPOINT=http://minio:9000`. Note the traceback reaches
`delta_ops.py` at all, so the `../silver` mount was already present -- the
failure was endpoint resolution specifically, not the mount.

**How the green scheduled run was obtained** (stated plainly, because a
manual trigger would NOT be evidence for the scheduled path): the failed
scheduled run's three task instances were cleared via
`POST /api/v2/dags/cs2_silver_delta_maintenance/clearTaskInstances` with
`{"dag_run_id": "scheduled__2026-07-25T02:30:00+00:00", "reset_dag_runs":
true}` (dry-run first, to confirm it targeted only that run's 3 TIs). The
scheduler then re-queued and re-executed them itself. The `run_id` and
`run_type=scheduled` are unchanged -- this is the same scheduled DAG run,
re-run by the scheduler, not a new `dags trigger`. The `airflow tasks clear`
CLI could not be used: it fails with `ModuleNotFoundError: No module named
'tasks'` / `KeyError: 'cs2_silver_delta_maintenance'` because the CLI's
DagBag import does not put `/opt/airflow/dags` on `sys.path` the way the
dag-processor does (setting `PYTHONPATH` does not help).

**Not yet proven by this:** that the DAG fires unattended at its own 02:30Z
slot with no operator action. The next natural slot is
`2026-07-26T02:30:00+00:00`. Everything about the execution path is proven;
only the timer firing on its own is not.

## M1 (round 2): the scheduled DAG could not execute in ANY container --
fixed at the deployment layer, not just the code layer

Round-1's evidence ("DAG imports fine", `airflow dags list-import-errors`
clean) could not have detected this: every heavy import
(`silver.maintenance.*`, `gold.gold_pipeline.*`) is function-local inside
the `@task`-decorated functions, so DAG *parsing* never touches them.
Reproduced live pre-fix: `docker exec esports-airflow-worker-1 python -c
"import silver.maintenance.delta_backend"` -> `ModuleNotFoundError: No
module named 'silver'`. Root cause: `pipeline/docker-compose.yaml` only
ever mounted `.:/opt/airflow/CS_data_pipeline` (i.e. `pipeline/` itself) --
`silver/` and `gold/` (siblings of `pipeline/` in the monorepo) were never
on the container's filesystem at all, let alone on `PYTHONPATH`, despite
this module's own docstring claiming otherwise.

Fixed: `pipeline/docker-compose.yaml` now additionally mounts
`../silver:/opt/airflow/CS_data_pipeline/silver:ro` and
`../gold:/opt/airflow/CS_data_pipeline/gold:ro` on the shared
`x-airflow-common` anchor AND on `airflow-worker`/`airflow-worker-upload`
(which declare their own explicit `volumes:` list, overriding the anchor's).
Both land under `/opt/airflow/CS_data_pipeline`, already the first entry on
`PYTHONPATH`, so `import silver.maintenance...` / `import
gold.gold_pipeline...` resolve with no other change. Also discovered and
fixed: the scheduler/dag-processor and the two Celery workers were bound to
DIFFERENT host paths (`C:\path\to\cs-platform\pipeline\dags` for the
workers vs this worktree's `pipeline/dags` for the scheduler) -- an
artifact of `docker compose up` having been run from different working
directories at different points in the session, not something this task's
code caused, but something this task's proof requires be corrected so the
DAG under test is actually the one running. All affected containers were
recreated from this worktree's `pipeline/` directory (`docker compose up -d`)
so every container -- scheduler, dag-processor, both workers, apiserver,
triggerer -- binds the same worktree consistently.

### M1, second half: PySpark is not (and must not be) in the Airflow image

Mounting `silver/` is necessary but sufficient. `silver/__init__.py` is
now lazy (PEP 562): it registers the package's public exports in `__all__`
and `_EXPORTS` but only imports the PySpark transform modules when one of
those exported names is actually accessed. Importing
`silver.maintenance.delta_backend` in the PySpark-free Airflow container
therefore no longer triggers a `ModuleNotFoundError: No module named 'pyspark'`.

The earlier stand-in shim (`_ensure_silver_maintenance_importable()` in
`pipeline/dags/tasks/silver_delta_maintenance_tasks.py`, and the matching
`_install_pyspark_free_silver_import_shim()` in `silver/tests/conftest.py`)
was removed once the package itself was made lazy. The shim is no
longer needed because `silver/__init__.py` simply does not import PySpark
until a PySpark-backed transform name is referenced.

Rejected alternative at the time: wrapping `silver/__init__.py`'s ~30
transform imports in `try/except ImportError`. That would have risked
silently masking a genuine broken import. The PEP-562 lazy-loader approach
keeps precise tracebacks for broken transform modules while letting
maintenance submodules import cleanly in PySpark-free sessions.

## AC3: schedule's relation to the rebuild cadence

`cs2_silver_duckdb` (the silver rebuild DAG) is `@daily`. Vacuum retention
is fixed at 168h (7 days) -- `delta.deletedFileRetentionDuration` in
`silver/pipeline/delta_table_properties.yaml`, the single source of truth
this job's `retention_hours_from_manifest()` reads instead of a fourth
hardcoded "168" literal.

**A vacuum run only reclaims orphans older than `retention_hours`.** Running
maintenance shortly after a rebuild reclaims ~nothing -- that day's
compaction/rebuild byproducts are still inside the 168h tombstone window.
Two schedule choices were on the table:

1. **Schedule >= 168h after the last rebuild** (i.e. run maintenance once a
   week, timed so at least 7 days of daily-rebuild orphans have aged past
   the retention floor). Maximises reclaim per run, but the orphan set
   grows for up to 7 days between cycles before being reclaimed -- 7 daily
   rebuilds' worth of transient compaction byproducts sit as orphans at
   the high-water mark just before each weekly run.
2. **Run daily** (accept partial reclaim each cycle). Every run only
   reclaims the *one* day's worth of orphans that has just crossed the
   168h line (i.e. exactly the orphans created by the rebuild 8 days ago),
   since everything more recent is still inside the retention window. The
   orphan set never grows unbounded -- it reaches a STEADY STATE of
   roughly one week's worth of not-yet-reclaimable tombstones (bounded by
   168h x daily accumulation rate), and every day's newly-eligible orphans
   get reclaimed the day after they age out, instead of accumulating
   silently.

**Decision: option 2 (daily, `BRONZE_V2_MAINTENANCE_SCHEDULE`-style pattern,
default `30 4 * * *` = 04:30 Europe/Warsaw).** m7 correction (this is the
SECOND fix to this arithmetic; verified against the live metadata DB, not
re-derived from memory): `cs2_silver_duckdb` is `@daily` with
`start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Warsaw")`
(`pipeline/dags/cs2_silver_duckdb.py:82`), so Airflow anchors its schedule
to 00:00 Europe/Warsaw WALL-CLOCK time, not 00:00 UTC. Every scheduled
`logical_date` in the metadata DB confirms this (e.g.
`2026-07-25 22:00:00+00` = `2026-07-26 00:00` CEST). Because both the
rebuild's 00:00 Warsaw anchor and the maintenance job's 04:30 Warsaw slot
are expressed in the SAME timezone, the WALL-CLOCK gap between them is
**4h30m** on almost every day of the year -- several hours clear of the
rebuild's own ~2.5-minute typical runtime and 9x the 30-minute
writer-quiet-period window.

**DST correction: "it does NOT vary with DST" above is FALSE and
withdrawn.** Warsaw's DST transition happens at 02:00/03:00 local time,
which sits strictly BETWEEN the 00:00 rebuild anchor and the 04:30
maintenance slot on the two days a year it occurs -- so only the LATER
timestamp's UTC offset changes, and the real elapsed gap is not invariant.
Measured with `zoneinfo` (UTC duration between the two wall-clock instants,
not a naive wall-clock subtraction): on the **2026-10-25** fall-back
transition the gap widens to **5h30m (11x** the 30-minute window**)**; on
the **2027-03-28** spring-forward transition it narrows to **3h30m (7x)**.
Both remain far above the 30-minute margin this gap exists to clear, so
there is no safety consequence -- but the "constant 4h30m" claim was wrong
on those two days, and the corrected figures are these two measured values,
not an assumption.

Rationale for daily over weekly: option 2 bounds the orphan set to a
STEADY-STATE ceiling (quantified below, m8) rather than letting it grow
unchecked for up to 6 days between weekly runs. Neither option makes
same-session orphan bytes go to zero -- see the honest AC3/AC5 result below.

<a id="ac5b-ceiling"></a>
## AC3 / AC5b(i): the steady-state orphan ceiling C, as a NUMBER

**C = 5.50 GiB.** Expected steady state **1.30 GiB**.

This is the record AC5b(i) requires ("both C and the measurement it came
from must be recorded in `silver/maintenance/SILVER_MAINTENANCE_RUNBOOK.md`").
It SUPERSEDES the earlier m8 answer, which quoted `7 x 15 MB ~= 0.10 GiB`
extrapolated from a single 179-row demo day; a round-1 reviewer correctly
called that only a formal answer to AC3, and AC5b(i) explicitly forbids
deriving C from a single low-volume day.

### Derivation

A scheduled `cs2_silver_duckdb` run rebuilds exactly ONE `match_date`
(`resolve_windows` -> yesterday), so one rebuild supersedes one `match_date`
partition across the silver tables. The 168h floor retains 7 such cycles:

```
C        = 7 cycles x largest single-match_date partition = 7 x 0.7745 = 5.4215 -> 5.50 GiB (stated)
expected = 7 cycles x mean    single-match_date partition = 7 x 0.1860 = 1.302  -> 1.30 GiB
```

`C` uses the lake's LARGEST partition rather than the mean, so it sits well
above the typical cycle.

### What C is, and what it is NOT (MIN-7, round 4)

**C = 5.50 GiB is a HIGH bound for a (table, `match_date`) partition where no
PAIR of its own files, within that same table, sums under
`delta.targetFileSize` -- the regime `player_states`' own (table,
`match_date`) slice of `C`'s input date (`match_date=2026-02-26`) is actually
in (not the 23-file lake-wide sum across all 19 tables at that date, which is
a different quantity -- see below). It is NOT an unconditional worst case,
and the earlier "worst-case ceiling" label is withdrawn.** The number
itself has not moved -- it is the value AC5b(i) settled and it stays
5.50 GiB. Only the claim about it is corrected. (The determinant is file
SIZE, not rebuild count -- see below.)

Why the stronger label was wrong. The derivation above assumes "~0
contribution from the maintenance job's own compaction stage", but AC5b(ii)
itself allows **2x** the partition per cycle -- explicitly "to allow for the
maintenance compaction rewriting the freshly written partition on top of the
rebuild superseding the previous one". A bound consistent with that
allowance is

```
C_2x = 7 cycles x 2 x largest partition = 7 x 2 x 0.7745 = 10.84 GiB
```

which **exceeds** the stated C. So C and AC5b(ii)'s own per-cycle allowance
are not derived from the same assumption, and calling C worst-case papered
over that.

Why C nevertheless holds in the regime it describes -- stated as **three
separate bounds**, because collapsing them is how the "worst-case" label went
wrong in the first place. Let `P = 0.7745` GiB be the largest partition and
`k` the per-cycle multiple of a partition that a rebuild+maintenance cycle
adds to orphan bytes:

| regime | measured `k` | bound `= 7 x k x P` |
| --- | --- | --- |
| **one rebuild/day** (the scheduled regime C is measured in) | **~1.0x** -- no PAIR of `player_states`' own (table, `match_date`) file set sums under `targetFileSize`, so compaction contributes **~0** regardless of rebuild count | **5.42 -> C = 5.50 GiB (stated)** |
| **one rebuild/day of a partition whose files DO pair under target** (not [the lake-wide partition C is built from](#two-grain-distinction)), sustained a week | **~1.34x** (rebuild ~1.0x + compaction **0.34x** on EVERY rebuild of such a partition, not just "two-rebuild days") | **7.26 GiB** |
| AC5b(ii)'s own allowance, sustained a week | 2x (allowed, never observed) | **`C_2x` = 10.84 GiB** |

**The paragraph that used to sit here explained `k ~=
1.0` by REBUILD COUNT ("a day that rebuilds one partition once leaves a
single new file... compaction finds nothing to merge"; "the 0.34x figure
comes from a day with two rebuilds"). That explanation is REFUTED by this
branch's own `_delta_log` and is withdrawn. C's value (5.50 GiB) is
unchanged; only the mechanism explanation and the diagnostic
instruction below are corrected.**

Refuting evidence, from `player_states`'s own `_delta_log/`: **one** rebuild
of `player_states` writes THREE separate single-file commits into the SAME
`match_date` partition, and the very next maintenance OPTIMIZE merges exactly
that one rebuild's three files -- observed three separate times, not once:

| rebuild commits | file sizes (B) | following OPTIMIZE | `filesRemoved.totalSize` |
| --- | --- | --- | --- |
| v11645/46/47, 08:45:25-26 | 1,940,628 / 910,614 / 1,769,828 | v11648, 08:46:34 | 4,621,070 |
| v11649/50/51, 11:33:27-30 | 1,947,856 / 912,743 / 1,770,804 | v11652, 11:39:40 | 4,631,403 |
| v11653/54/55, 11:46:19-23 | 1,940,953 / 910,157 / 1,759,198 | v11656, 12:35:45 (the green scheduled run) | 4,610,308 |

Each is `maxBinSpanFiles=3`, `numFilesRemoved=3` -- so **every single
rebuild** of this partition tripped a 3-file OPTIMIZE, not just "two-rebuild
days" (4,621,070 is exactly the runbook's own AC5b(ii) t4->t5 checkpoint
delta, 34,186,037 - 29,564,967, below). Read literally, `k ~= 1.34` is the
measured per-cycle number for THIS partition on every rebuild, and
`7 x 1.34 x P = 7.26 GiB` would exceed C if this were the partition C is
built from.

**It is not, and this is the real mechanism, stated once and used
consistently: the determinant is file SIZE, not rebuild COUNT.** delta-rs
bin-packs only files below `delta.targetFileSize` (134,217,728 B) and drops
single-file bins (not version-pin-anchored in the spec
sense -- `deltalake` is unpinned here, host 1.6.0 / worker 1.6.2
-- but consistent with the on-lake evidence: the green scheduled run's
OPTIMIZE at v11656 shows `totalFilesSkipped: 240/243`, and 18 of 19 tables
committed nothing at all, matching a greedy size-sorted bin-pack that drops
every single-file bin on both observed versions).

<a id="two-grain-distinction"></a>
**The two-grain distinction (canonical; every other reference to "the
partition C is built from" below points here instead of restating it):**
`C`'s input partition, `match_date=2026-02-26`, is two DIFFERENT quantities
that must not be conflated: LAKE-WIDE, summed
across all 19 tables
(23 files), it is `P = 0.7745` GiB (831,619,231 B) -- this is the quantity
`C = 7 x P` is actually built from, because a rebuild supersedes the whole
`match_date` across every table, not one. WITHIN that same date,
`player_states`' own slice -- the lake's only multi-file table -- is **5
files of 119.1 / 133.2 / 133.2 / 133.3 / 133.4 MB**, summing to **0.6074 GiB
(652,211,934 B)**, not `P` (the remaining 0.1671 GiB is the other 18 tables'
one file each for that date). Every one of the 5 `player_states` files is
individually below `targetFileSize` -- but so is **every active file in the
lake** (re-derived read-only, `get_add_actions`, no data scan,
2735 active files across all 19 tables: the largest anywhere is
133,443,011 B, still under the 134,217,728 B target). "Individually below
target" is therefore true of the whole lake and cannot be the diagnostic --
it does not distinguish C's partition from anything else.

**The predicate that actually discriminates (MAJOR-1), evaluated
PER DELTA TABLE, PER `match_date` (a rebuild touches
all 19 (table, `match_date`) partitions and bin-packing is per-table, so the
grain is not "the rebuilt date" but each table's own file set for that
date): does the rebuilt (table, `match_date`) partition hold >=2 active
files, AND does some PAIR of them sum to <= `targetFileSize`?** Re-derived
lake-wide: **0 of 75 multi-file (table, `match_date`) partitions lake-wide
satisfy it** -- the minimum pair sum anywhere is **136,103,863 B**
(`player_states` `match_date=2026-05-20`, files 3,275,292 + 132,828,571 B),
which is **1.014x** the target, a 1.4% margin, not a structural
impossibility. On `player_states`' 5-file slice of `C`'s input date the
smallest pair sums to 252,294,796 B (119,107,409 + 133,187,387), nearly 2x
target -- nowhere close.
That is why `k ~= 1.0` holds for `player_states`' own (table, `match_date`)
slice of `C`'s input date (not [the lake-wide partition C is built
from](#two-grain-distinction)): not because its files are "individually
small enough" (they are, but so is every file in the lake), but because
**no pair of them is small enough together**.

<a id="why-c-partition-holds"></a>
Why 18 of 19 tables committed nothing at all (`version_before ==
version_after`) in the green scheduled run: **all 18 non-`player_states`
tables hold exactly ONE active file per partition** (measured lake-wide,
files as small as 1,254 B in `dq_rejected_maps`), and delta-rs drops
single-file bins -- there is nothing to pair, regardless of file size. That
explanation (rebuild leaves one file, so there is nothing to merge) is
correct for those 18 tables; it does NOT extend to `player_states`, the
lake's only multi-file table (154 partitions / 241 files,
`{1 file: 79, 2: 65, 3: 9, 5: 1}`), where the pairing predicate above is what
actually governs whether a given rebuilt partition compacts.

The honest consequence, stated without hedging: **C bounds the lake-wide
`match_date` partition it is measured from (all 19 tables' combined slice of
`match_date=2026-02-26` -- see [the two-grain
distinction](#two-grain-distinction) above) for the two-part reason given
[above](#why-c-partition-holds): (i) `player_states`' own 5 files do not pair
with each other, and (ii) the other 18 tables hold exactly ONE file per
partition each, so they contribute no bin candidates at all -- cross-table
pairs are never bin-pack candidates because compaction runs per table. Not
because rebuilds are rare and not merely because the files are "individually
small".** A
*small* partition, like the one in the table above, can trip `k ~= 1.34` on
every single rebuild -- but that partition is far smaller than `P`, so its
own 7x1.34x(its own size) bound is well under C. **This matters concretely
because the AC5c follow-up is measured against C**: if a run breaches it, the
correct diagnostic is NOT "count that week's rebuilds and compare against a
regime row" -- it is, evaluated PER DELTA TABLE, PER `match_date`: **"does the
rebuilt (table, `match_date`) partition hold >=2 active files, AND does some
pair of them sum to <= `delta.targetFileSize` (134,217,728 B)"**. A
partition whose files pair under target can accumulate `k ~= 1.34` on every
rebuild regardless of count; a partition where no pair fits one bin (like
[the lake-wide partition C is built from](#two-grain-distinction)) stays at
`k ~= 1.0` regardless of rebuild count. All
three bounds in the table above are still written down precisely so the
ceiling can never be quietly "adjusted to match observed output" -- they
describe what a breach WOULD cost if the file-pairing condition changed, not
a schedule to count against.

**Scope of the "0 of 75" snapshot (distinct from the DST correction above):** it was measured on a
lake already compacted by the green scheduled run's own OPTIMIZE (`v11656`,
12:35:45 UTC), and the only rebuild on record in this task's session
(2026-06-30, ~4.6 MB net) DID bin-pack (see the three-rebuild table above).
The snapshot is consistent with, but does not by itself establish, that a
freshly rebuilt LARGE partition (of `C`'s size) cannot bin-pack -- that
conclusion instead rests on the direct pairwise measurement of
`player_states`' 5-file slice of `C`'s input date above (252,294,796 B
minimum pair, ~2x target).

Current standing (measured round 4, read-only, all 19 tables): silver-wide
orphan **0.0653 GiB** -- **1.19%** of C, and 0.60% of `C_2x`. Active 28.6459
GiB across 28.7112 GiB physical.

<a id="per-partition-measurement"></a>
### Per-partition measurement of record (round 4, independent)

Measured read-only in round 4 (S3 `list_objects_v2` + Delta add-actions, no
data scan, nothing written), and it is what makes the AC5b(ii) ratios below
checkable rather than inherited:

| quantity | measured |
| --- | --- |
| partitions with active data | **154** |
| total active | **28.6459 GiB** |
| total physical | 28.7112 GiB |
| total orphan | **0.0653 GiB** (70,125,570 B) |
| partitions holding ANY orphan bytes | **1** -- `match_date=2026-06-30` |
| `match_date=2026-06-30` active bytes | **0.0125 GiB** (the AC5b(ii) denominator) |
| largest active partition | `match_date=2026-02-26` = **0.7745 GiB** (the C input) |

Two things this pins down that were previously taken on trust: the 0.0125 GiB
denominator every AC5b(ii) ratio below divides by, and the 0.7745 GiB largest
partition C is built from. Both reproduce exactly. The orphan bytes being
confined to a **single** partition is itself the non-compounding property
AC5b(ii) asks for, measured directly rather than argued.

### AC5b(ii): the four-checkpoint non-compounding series, as numbers

These figures previously lived ONLY in gitignored `tmp/orphan-t*.json`, so no
reviewer could see them (MIN-3/MIN-4, round 4). They are transcribed here
from those files -- the measurement is read-only physical-vs-Delta-active
bytes per table, summed across all 19 silver tables:

| checkpoint | source file | orphan bytes | GiB | increase over previous |
| --- | --- | --- | --- | --- |
| t0 -- before rebuild A | `orphan-t0-pre-ac5-demo.json` | 0 | 0.0000 | -- |
| t2 -- after real rebuild A | `orphan-t2-after-real-rebuild1.json` | 11,589,085 | 0.0108 | +0.0108 (rebuild) |
| t3 -- after maintenance cycle 1 | `orphan-t3-after-maint1.json` | 16,204,522 | 0.0151 | +0.0043 (compaction) |
| t4 -- after real rebuild B | `orphan-t4-after-real-rebuild2.json` | 29,564,967 | 0.0275 | +0.0124 (rebuild) |
| t5 -- after maintenance cycle 2 | `orphan-t5-final-after-maint2.json` | 34,186,037 | 0.0318 | +0.0043 (compaction) |

Against the rebuilt `match_date`'s own partition bytes (**0.0125 GiB**, the
denominator measured independently in round 4 -- see the per-partition table
above), that is **0.86x and 0.99x for the two rebuilds** and **0.34x for each
maintenance compaction** -- **~1.34x combined per rebuild+maintenance cycle,
inside AC5b(ii)'s 2x allowance**, and strictly attributable to that cycle's
own superseded files. The strongest form of the non-compounding evidence is
the round-4 measurement rather than this series: **all** of the lake's orphan
bytes sit in **exactly one** partition (`match_date=2026-06-30`, the rebuilt
one), so nothing has spread. Independently reconstructed from the Delta
tombstones by the round-3 reviewer, who measured the rebuild cycles at
0.0108 / 0.0121 / 0.0124 / 0.0125 GiB (~0.9-1.0x) and the compaction at
0.0043 GiB (0.34x) -- same conclusion from a third source.

Reclaim across all five checkpoints was **0** and is read from
`physically_removed_count`, never `removed_count` (AC5b(ii)'s explicit
requirement). That zero is the 168h floor working, not a defect -- see AC5c.

### Measurement of record

Read-only, from Delta add-actions (no data scan), 2026-07-25, across all 19
silver tables:

| quantity | value |
| --- | --- |
| `match_date` partitions | 154 |
| active bytes | 28.6458 GiB |
| per-partition GiB, min | 0.0110 |
| per-partition GiB, p50 | 0.1828 |
| per-partition GiB, mean | 0.1860 |
| per-partition GiB, p90 | 0.2966 |
| per-partition GiB, p95 | 0.3429 |
| per-partition GiB, max | 0.7745 (`match_date=2026-02-26`) |

**Independently re-derived 2026-07-25T12:30Z** (round 3, fresh script, same
method): 19 tables, 154 partitions, **28.6465 GiB** active, min 0.0110 /
p50 **0.1828** / mean 0.1860 / p90 0.2966 / p95 0.3429 / max 0.7745
(`match_date=2026-02-26`). Every figure reproduces. Two notes, so a later
reader does not mistake either for a discrepancy:

* Active bytes differ by 0.0007 GiB (28.6458 -> 28.6465). Two silver
  rebuilds ran between the two measurements (`_delta_log` WRITE commits at
  2026-07-25T11:34 and T11:46), each replacing one partition's files with
  slightly larger ones. Nothing drifted; the lake changed.
* p50 0.1828 is the **lower-median / nearest-rank** convention
  (`sorted[76]` of 154). Linear-interpolated median of the same data is
  0.1846. Neither figure feeds C or the expected value (which use max and
  mean), so the convention is immaterial to the gate -- but it is stated
  here so the number can be reproduced exactly.

**Re-derived a THIRD time in round 4**, by running the reproduction script
below verbatim out of this file: 19 tables, 154 partitions, **28.6459 GiB**
active, min 0.0110 / p50 0.1828 / mean 0.1860 / max 0.7745, `C = 7 x max =
5.4215` GiB, `expected = 7 x mean = 1.3021` GiB. Every figure that feeds the
gate is identical across all three measurements. Active bytes moved
28.6465 -> 28.6459 (-0.0006 GiB), and that is fully accounted for rather than
waved at: the green scheduled run's single `player_states` OPTIMIZE removed
4,610,308 B of files and added 3,889,209 B, a net **-721,099 B = -0.00067
GiB** of active bytes. Compaction reducing active bytes slightly while adding
the same magnitude to orphan bytes is exactly what an OPTIMIZE does.

Reproduce with the script below (n10, round 4: the previous version of this
block was a single `python -c` line that abused a list comprehension for
`dict.update` side effects and constructed each table's `DeltaTable` **twice**
-- once per zipped column -- doubling the metadata reads for no reason. Same
output, written as readable code):

```python
# repro_ac5b_partitions.py -- read-only. Run from the repo root with
#   set PYTHONUTF8=1 & set PYTHONIOENCODING=utf-8
#   python repro_ac5b_partitions.py
import boto3
import pyarrow as pa
from deltalake import DeltaTable

import os

ENDPOINT, BUCKET, GIB = "http://127.0.0.1:9000", "example-legacy-lake-bucket", 1024.0**3
MINIO_ACCESS_KEY, MINIO_SECRET_KEY = os.environ["MINIO_ACCESS_KEY"], os.environ["MINIO_SECRET_KEY"]
STORAGE = {
    "AWS_ENDPOINT_URL": ENDPOINT, "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY, "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
}
s3 = boto3.client(
    "s3", endpoint_url=ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY, aws_secret_access_key=MINIO_SECRET_KEY,
)
listing = s3.list_objects_v2(Bucket=BUCKET, Prefix="silver/", Delimiter="/")
tables = sorted(p["Prefix"].split("/")[1] for p in listing.get("CommonPrefixes", []))

per_partition: dict[str, int] = {}
for table in tables:
    dt = DeltaTable(f"s3://{BUCKET}/silver/{table}", storage_options=STORAGE)
    actions = pa.table(dt.get_add_actions(flatten=True))   # built ONCE per table
    for match_date, size in zip(
        actions.column("partition.match_date").to_pylist(),
        actions.column("size_bytes").to_pylist(),
    ):
        key = str(match_date)
        per_partition[key] = per_partition.get(key, 0) + size

gib = sorted(v / GIB for v in per_partition.values())
p50 = gib[round(0.5 * (len(gib) - 1))]          # lower-median / nearest-rank
print(f"tables      {len(tables)}")
print(f"partitions  {len(gib)}")
print(f"active GiB  {sum(gib):.4f}")
print(f"min/p50/mean/max  {gib[0]:.4f} / {p50:.4f} / {sum(gib)/len(gib):.4f} / {gib[-1]:.4f}")
print(f"C = 7 x max = {7 * gib[-1]:.4f} GiB   expected = 7 x mean = {7 * sum(gib)/len(gib):.4f} GiB")
```

For the per-partition ORPHAN figures (which partition holds the orphan bytes,
and the 0.0125 GiB AC5b(ii) denominator), extend the same loop with an
`s3.get_paginator("list_objects_v2")` pass per table and subtract the active
key set -- exactly what a scratch `orphan_baseline.py` script
does at whole-table granularity.

### Why C is a real gate, not a rubber stamp

C is **14.7%** of the **37.53 GiB** of orphans this epic exists to eliminate
(5.50 / 37.53 = 14.65%, stated to 1 d.p.). An *unmaintained* lake therefore
breaches C after about two weeks of daily rebuilds -- so the ceiling
discriminates a working job from a broken one within a fortnight, rather
than being a bound so loose that any behaviour passes.

### The maintenance job's own compaction contribution: measured, ~0 but NOT zero

AC5b(i) allows a "measured ~0 contribution from the maintenance job's own
compaction stage". The honest number, from the **green scheduled run**
(`scheduled__2026-07-25T02:30:00+00:00`, see
`manifests/maintenance_scheduled_run_result.json`): **18 of 19 tables committed
nothing at all** (`version_before == version_after`), and `player_states`
committed exactly one OPTIMIZE, `11655 -> 11656`, removing 3 files
(4,610,308 bytes) and adding 1 (3,889,209 bytes), `partitionsOptimized: 1`,
`totalConsideredFiles: 243`, `totalFilesSkipped: 240`, row count
560,120,078 -> 560,120,078 unchanged.

So the job's own per-cycle contribution to orphan bytes was **4,610,308 B =
0.0043 GiB**, i.e. **0.078% of C**. That is "~0" in the sense AC5b(i)
means, but it is **not identically zero**, and an earlier claim that a full
19-table run "committed ZERO compactions" was true only of the specific
11:23 run it described. Two corrections a reviewer should not have to
discover:

* Whether compaction commits depends on what the *rebuilds* left behind,
  and on FILE SIZE, not rebuild count (corrected here
  from an earlier version that misattributed this to "two rebuilds"). The
  rebuild at **11:46:19-23** alone wrote THREE separate single-file commits
  (`v11653/54/55`, 1,940,953 / 910,157 / 1,759,198 bytes) into the SAME
  `match_date` partition -- one rebuild, three small files, because that is
  how this table's rebuild writes that partition, not because a second
  rebuild contributed a file. All three, PAIRED, summed well under one
  `delta.targetFileSize` (134,217,728 B) bin, so the 12:35:45 OPTIMIZE
  (`v11656`, the green scheduled run) merged exactly those three (MAJOR-1:
  "individually below target" is true of every active file in the
  lake and cannot be the diagnostic -- see below). On `player_states`' own
  5-file slice of `C`'s input date (`match_date=2026-02-26`, 5 files of
  119.1 / 133.2 / 133.2 / 133.3 / 133.4 MB -- NOT `C`'s lake-wide input
  partition, which is 23 files across all 19 tables) no such merge is
  possible at any rebuild count, because no PAIR of those 5 files sums to
  <= `targetFileSize` -- the smallest pair on that slice is 252,294,796 B,
  nearly 2x target, even though every file in it is individually under
  target too. See the corrected AC5b(i) section above for the full
  mechanism and the lake-wide re-derivation (0 of 75 multi-file (table,
  `match_date`) partitions anywhere, all `player_states`', have a pair
  summing under `targetFileSize`; the lake-wide minimum pair sum is
  136,103,863 B, 1.014x target). This is precisely the behaviour
  AC5b(ii)'s `2x` allowance exists for.
* That commit is itself what tripped AC4 on the next attempt -- see the AC4
  section's live refusal at 12:37:45Z.

### What remains structurally bounded regardless of volume

At ANY steady-state daily orphan-creation rate `R`, the ceiling is `7R`, not
unbounded growth. That is the property distinguishing this from the
earlier failure mode, where 37.53 GiB accumulated with ZERO maintenance
over an unbounded period.

## AC5 (amended): the AC3/AC5 tension, and where 5a / 5b / 5c stand

AC5 was **amended in the task definition on 2026-07-25 under explicit owner delegation**
into three parts, all REQUIRED, none waived: **5a** mechanism (proven on a
throwaway table), **5b** bounded steady state (the ceiling recorded above),
and **5c** literal flatness (**DEFERRED WITH A DATE** to a separate issue,
earliest 2026-08-01, because the zstd compaction rewrote every silver
parquet file on 2026-07-24 and so nothing in this lake is vacuum-eligible
before 2026-07-31). Closing this task does not discharge 5c. 5c may not be
satisfied by assertion, by lowering `RETENTION_FLOOR_HOURS`, or by setting
`enforce_retention_duration=False`. The numbered AC list in the issue's
DESCRIPTION field still carries the ORIGINAL AC5 wording and is superseded by
the AMENDED block in `acceptance_criteria`.

**Real reclaim has never been observed on a real silver table in this task.**
Every vacuum in every round reported `physically_removed_count: 0`. That is
the 168h floor working, not a defect -- and it is why 5c exists as a dated
obligation rather than a claim.

**AC3/AC5 tension, stated plainly (this is real, not a hypothetical the docs
paper over, and it was independently re-derived and UPHELD by a fresh
reviewer in round 2):** `RETENTION_FLOOR_HOURS=168` (AC4, no override) means
a vacuum run can NEVER reclaim a file younger than 7 days, no matter how
tight the maintenance schedule is. The two-rebuild demo (see AC5 below)
therefore cannot show literal zero-orphan-growth across a same-session pair
of rebuilds -- every rebuild's superseded files are, by construction, far
younger than 168h when the very next maintenance cycle runs, so they are not
vacuum-eligible yet. **"Flat" cannot mean "orphan bytes stay at the
pre-rebuild value" WITHIN A SAME-SESSION DEMO under the mandated floor.**
Round-2 correction (the round-1 wording overstated the scope of this
tension): this is a same-session-demo limitation only, not a general claim
about the system's steady-state behaviour. Over a realistic operating
window -- e.g. >=8 days with daily maintenance -- the orphan level between
any two rebuilds genuinely IS flat/bounded, because by then a full 168h
retention cycle has completed and the job has reclaimed everything eligible.
What option 2 (daily) DOES achieve, and what was measured (see AC5 below):
(a) orphan growth per rebuild+maintenance cycle is small and strictly
bounded to that cycle's own superseded files -- not compounding, not the
runaway ~37.53 GiB the epic exists to prevent; (b) once any given day's
orphans cross the 168h line, the very next scheduled run reclaims them
(proven structurally by the code-level retention floor + the bronze job's
identical, already-proven pattern); (c) row counts and live/manifest
configuration stay correct through every cycle (AC6, verified).

**M2 correction (round 2): reclaim was NEVER OBSERVED in this task, and the
round-1 packet's claim to the contrary was false.** Round 1 claimed a full
19-table `run` earlier in its session "DID reclaim real orphans from
compaction-era files that had aged past 168h (hundreds of files across 17
tables)". This was refuted: round-1's own `tmp/orphan-baseline-round1-start.json`
and `tmp/orphan-t0-pre-ac5-demo.json` record IDENTICAL `physical_bytes`
(30,756,466,348 = 28.6442 GiB), `active_bytes` (30,756,466,348) and
`orphan_bytes` (**0**) -- nothing was deleted,
because orphan bytes were already 0 BEFORE that run.

**Round-3 correction to this paragraph's own wording:** round 2 described
those two files as "byte-identical". They are not -- md5 `ea2f1511...` vs
`669d8245...`, 6,115 vs 6,120 bytes -- differing in `log_bytes`
(70,289,342 vs 74,135,582), because `_delta_log` grew between the two
checkpoints. The M2 conclusion is unchanged, since it rests only on
`orphan_bytes = 0` at both points, but the overstated phrasing is withdrawn.
(Round 2 was right that several `tmp/*.log` files ARE genuinely
byte-identical pairs -- a later check found four
such pairs, not two. It just applied the label to the wrong artifact here.)

Every parquet file in
this lake is younger than 24h (the compaction rewrote the entire lake), so nothing
has EVER been vacuum-eligible in this environment across either round. The
"hundreds of files across 17 tables" the round-1 `removed_count` reported
were **phantom re-deletes**: delta-rs's full-mode vacuum candidate list is
expired tombstones UNION untracked-but-listed files, and paths already
physically deleted by the earlier orphan vacuum and compaction get re-issued as DELETE calls (S3
returns 204 on a missing key, and delta-rs counts that as "removed" too).
This is exactly what M2's `physically_removed_count` /
`phantom_redelete_count` split (see `run_vacuum_stage()`) now makes visible
instead of hidden inside one undifferentiated `removed_count`. Operationally
this matters beyond honesty: on OVH, vacuum becomes real DELETE API calls,
so an undifferentiated `removed_count` would report "reclaim" for what is
actually ~thousands of billable no-op requests per run.

`AC4`'s in-flight-rebuild guard (`assert_no_rebuild_in_flight`, a 30-minute
writer-quiet-period check against every table's `_delta_log`) refuses when a
table was committed to recently; the maintenance DAG run is then retried by
Airflow. It does not see a silver window build before the build's commits,
which come at its end. What makes the scheduled run safe beside a build
started by Airflow is the pool `lake_runs` (see "Real mutual exclusion"
below). The refusal was proven LIVE,
not just in unit tests, during the AC5 demo: `guard-check`
correctly refused twice in a row, once immediately after each of the two
real rebuilds, naming every table's real (just-committed) `_delta_log`
timestamp.

## AC4: guards (code-level, not comments)

- `assert_no_rebuild_in_flight()` -- refuses if any table's Delta log
  committed within the last 30 minutes. **A start-of-run check, not a lease**
  -- see the SCOPE paragraph in its own docstring and the AC11 section below
  for exactly what that does and does not cover (m6, round 4). Proven live
  (both directions), against a REAL silver rebuild, not a synthetic write:
  `guard-check` correctly raised `RebuildInFlightError` naming every table's
  real just-committed `_delta_log` timestamp immediately after each of the two
  `cs2_silver_duckdb` rebuilds in the round-1 AC5 demo, and PASSED once the
  demo deliberately narrowed `--quiet-minutes` to proceed with maintenance in
  the same session.
  - **n6 (round 4): `--quiet-minutes` is a BOUNDED knob, not a
    "non-weakening" one -- that phrasing is withdrawn.** An earlier version of
    this bullet called it "a documented, non-weakening operational knob" three
    bullets above the m5 entry that says exactly that claim was wrong (at
    `--quiet-minutes 0` it disabled the guard outright). What is true after
    m5: narrowing the window *does* weaken the guard, and the weakening is
    **bounded in code** by `MIN_QUIET_MINUTES = 5` on MinIO and forbidden
    entirely on OVH, with the effective window recorded in every report so a
    narrowed run is visible as one.
  - **MIN-5 (round 4): the round-1 transcript this bullet used to cite no
    longer exists.** The text previously pointed at a task report
    for the exact commands and raw output; the round-3 rewrite of that file
    replaced the round-1 report wholesale and contains **no** rebuild
    transcript and **no** `--quiet-minutes` command log, so the pointer
    dangled. Compounding it, the underlying raw logs were only ever in
    gitignored `tmp/`, and two of them
    (`ac4_negative_control_LIVE_real_rebuild.log` and
    `ac4_negctrl_after_realrebuild1.log`) are byte-identical, i.e. one
    experiment presented as two. The reference is removed rather than
    repaired. The evidence that *does* survive for AC4 is inlined below --
    the round-3 unforced live refusal at the full default window, and the
    unit tests -- and the round-1 narrowed-window demo is treated as
    superseded by it, not as cited proof.
  - **Round 3: refused again LIVE at the FULL default 30-minute window,
    unforced.** This is the strongest form of the evidence, because nothing
    was arranged to produce it: at `2026-07-25T12:37:45Z` a plain
    `python -m silver.maintenance.silver_delta_maintenance run` (no
    `--quiet-minutes`, so `quiet_minutes = 30`) refused with

    ```
    RebuildInFlightError: Refusing to run: 1 table(s) committed within the
    last 30 minutes -- treated as an in-flight silver rebuild: player_states
    (last commit 2026-07-25T12:35:45.411000+00:00)
    ```

    The writer it detected was the *green scheduled run's own* `player_states`
    OPTIMIZE commit two minutes earlier (see the compaction-contribution
    subsection under AC5b). Two things this proves that a narrowed-window
    demo cannot: the guard fires at the shipped default, and it correctly
    treats the maintenance job's own commits as writer activity rather than
    exempting itself. The run was retried successfully once the window had
    genuinely elapsed.
  - **Round 3 honesty fix in the report, not the guard:** `run_maintenance()`
    used to write `"writer_quiet_period_minutes": WRITER_QUIET_PERIOD_MINUTES`
    (the module constant) into its manifest, so a run narrowed with
    `--quiet-minutes 5` still recorded `30` -- a report claiming a safety
    margin it never applied. Caught by arithmetic on a real artifact: the
    superseded `2026-07-25T11:39:41Z` manifest recorded `30` while its own
    `last_delta_log_commits_at_start` showed a commit at `11:34:12`, which a
    30-minute window could not have admitted. The report now records the
    EFFECTIVE window plus `writer_quiet_period_default_minutes` and
    `writer_quiet_period_min_minutes` alongside it, so a narrowed run is
    visible as a narrowed run. Regression test:
    `silver/tests/test_silver_delta_maintenance_guards.py::test_run_maintenance_report_records_the_effective_quiet_period_not_the_default`
    (verified non-vacuous -- it fails with `assert 30 == 5` against the
    pre-fix source).
  - **m5 (round 2): `--quiet-minutes` now has a hard, unclamped floor**
    (`MIN_QUIET_MINUTES = 5` in `silver_delta_maintenance.py`) --
    `--quiet-minutes 0` previously disabled the guard entirely (cutoff
    collapses to "now", so nothing counts as recent), which contradicted
    this runbook's since-withdrawn claim that it was "a documented,
    non-weakening operational knob" (see n6 above).
    Reproduced live pre-fix: `guard-check --quiet-minutes
    0` PASSED against a `_delta_log` commit 8 minutes old. Fixed:
    `assert_no_rebuild_in_flight()` raises `QuietPeriodGuardError` below the
    floor, unconditionally.
  - **m5 (round 2): on `--target ovh`, no override of `quiet_minutes` is
    permitted at all**, not even a widening one -- `_assert_quiet_minutes_allowed_for_target()`
    raises `QuietPeriodGuardError` for any value other than the default
    30 minutes. AC11 makes this guard load-bearing protection against a
    concurrent second writer on OVH -- and note (m6, round 4) that it is a
    start-of-run check rather than a lease, so holding it at the full 30
    minutes maximises that one check's margin. A separate follow-up adds
    DAG-scheduled mutual exclusion at the Airflow layer (see the AC11
    section below) -- an ad-hoc CLI invocation bypasses that mechanism
    entirely and has only this guard, which does not see a running build
    before its commits. The MinIO-only
    "controlled demo" convenience must not be reachable there.
  - **m6 (round 2): the DAG's retry budget now comfortably outlasts the
    30-minute guard window.** `retries: 1, retry_delay: 10 min` (1 retry,
    10 minutes) could exhaust before a late/slow `cs2_silver_duckdb` run
    went quiet -- observed live: scheduled `cs2_silver_duckdb` runs have
    started well after their nominal 00:00 Warsaw slot on a backlogged
    scheduler. `pipeline/dags/cs2_silver_delta_maintenance.py` now sets
    `retries: 6` (60 minutes of retry budget, 2x the guard window), so a
    same-day collision is retried through instead of losing that day's
    maintenance entirely.
- `assert_retention_guard()` -- hard floor `RETENTION_FLOOR_HOURS = 168`;
  raises `RetentionGuardError` for any `retention_hours < 168` and for
  `full=False`. There is no override flag and no code path that can pass
  `retention_hours=0` -- proven live: `retention_hours=0`, `=24`, and
  `full=False` were all rejected.
- `assert_endpoint_matches_target()` (AC9) -- re-checked immediately before
  every destructive call, comparing the OPERATOR-requested target (derived
  independently, not read back off the resolved config object) against the
  resolved config's own target label, BUCKET, and host.
  - **m3 (round 2): now genuinely re-run at EVERY destructive call site**
    (`run_compaction_stage()` and `run_vacuum_stage()` each call it
    directly, immediately before their own delta-rs call), not just once
    before the per-table loop in `run_maintenance()`. The docstring
    previously claimed this but the code didn't do it -- a config object
    threaded into the wrong destructive call would not have been caught.
  - **m4 (round 2): the Airflow task path no longer passes a tautological
    `expected_target`.** `pipeline/dags/tasks/silver_delta_maintenance_tasks.py::run_silver_maintenance`
    previously passed `config.target` (read back off the very config object
    being checked) as `expected_target` -- the check could never fail. It
    now derives the requested target independently via
    `delta_backend.resolve_requested_target_label()`, the same function
    `main()`'s CLI path already used, so both callers share one
    non-tautological derivation instead of drifting.
  - **m2 (round 2): the check now compares BUCKET and HOST, not just URL
    scheme.** A scheme-only check let `CS2_MINIO_ENDPOINT=http://prod-lake.example.com`
    + a different `CS2_DELTA_BUCKET` through as a valid "minio" target
    (reproduced live pre-fix) -- exactly the misconfiguration AC9 exists to
    catch. Bucket is the primary, unambiguous discriminator this project
    already documents (`example-legacy-lake-bucket` vs `example-lake-bucket`, named with a
    deliberate suffix "so the two are never confused"). Host is checked against an
    allowlist (`CS2_MINIO_TRUSTED_HOSTS`, env-overridable, default
    `127.0.0.1,localhost,minio`) rather than a hardcoded scheme, so a
    legitimate https-fronted MinIO deployment (e.g. behind a VPS reverse
    proxy) is not falsely rejected the way the old
    scheme-only check would have.

## Carry-forward: the one-time `retention_hours=0` deviation

During the compaction work, `retention_hours=0` was used **once**, by
manual operator action outside the committed code, as a diagnostic
short-circuit to force-inspect vacuum's dry-run file list without waiting
for the 168h tombstone window. It was never committed -- the
`RETENTION_HOURS = 168` constant in `compact_silver_zstd.py` and
`vacuum_silver_orphans.py` was untouched throughout, and this task's own
`RETENTION_FLOOR_HOURS = 168` in `silver_delta_maintenance.py` is a hard
floor precisely so that deviation cannot recur even by accident: no
parameter, env var, or CLI flag in the committed code can push
`retention_hours` below 168. This record exists so a future contributor
who sees `retention_hours=0` mentioned in review history understands it was
a one-time manual diagnostic, not a supported code path.

## Carry-forward: standing live-config-vs-manifest check

`set_silver_table_properties.py::cmd_verify` only checks configuration
drift when explicitly invoked. `silver_delta_maintenance.py`'s
`assert_live_configuration_matches_manifest()` runs this check on **every**
table on **every** recurring run (both `run` and `verify` stages), so a
drift between the live Delta table configuration and
`silver/pipeline/delta_table_properties.yaml` surfaces automatically on the
next scheduled run instead of requiring someone to remember to run the
static test.

## Carry-forward: pre-commit row-count guards

- **Vacuum**: `run_vacuum_stage()` computes the dry-run removal list and
  intersects it with the table's currently-ACTIVE file paths *before*
  calling the real (non-dry-run) vacuum. A non-empty intersection aborts
  with no files deleted -- this is prevention, not post-hoc detection.
- **Compaction**: `run_compaction_stage()` uses delta-rs's own
  `optimize.compact()` (generalising bronze's `_run_compaction`, not
  the earlier one-shot hand-rolled reader+writer rewrite -- see Non-Goals).
  Because each commit is atomic there is no partially-written state for a
  retry bug to land in (the defect class that emptied
  `player_event_states`). A row-count check immediately
  after `compact()` returns calls `DeltaTable.restore()` back to the
  pre-compaction version on any mismatch, rather than leaving a silently
  corrupted table for a later `verify` stage to discover. A call that fails
  midway keeps the bins it had committed and does not reach this check (see
  "Compaction memory and commits").
- **M3 (round 2): both guards above are now unit-tested, closing a gap
  carried across every prior round.** `grep -rn PreCommitGuardError
  silver/tests/` previously returned zero hits -- neither the vacuum
  disjointness abort nor the compaction restore-on-mismatch was exercised
  by any test, meaning a guard never observed to fire is indistinguishable
  from no guard. `silver/tests/test_silver_delta_maintenance_guards.py`
  now has `test_vacuum_precommit_disjointness_guard_fires_and_deletes_nothing`
  and `test_compaction_rowcount_mismatch_restores_and_raises`, both pure
  fakes (no MinIO, no network, no real Delta table -- there was never a
  need to "deliberately corrupt a real Delta table" to test this). Both
  proven non-vacuous by temporarily disabling the guarded `if` and
  confirming each test fails for the expected reason.
- **m9 (round 2): a config-drift failure on ANY ONE table used to abort
  the ENTIRE run, including `player_states`.** `open_delta_table()` +
  `assert_live_configuration_matches_manifest()` ran OUTSIDE the per-table
  `try` in `run_maintenance()`'s loop, which only caught
  `(PreCommitGuardError, DeltaError)`. Since `player_states` (18.8 GiB) is
  deliberately sorted LAST, a drift on any of the other 18 tables meant it
  was never maintained that cycle. Fixed: both calls moved inside the
  `try`, and the guard's own exception
  (`ConfigurationDriftError` -- see n3 below) is now caught alongside the
  others, so one table's failure is isolated to its own result and the
  loop continues.

## Compaction memory and commits

`run_compaction_stage()` passes `max_concurrent_tasks=2` and
`min_commit_interval=0` to `optimize.compact()`
(`COMPACTION_MAX_CONCURRENT_TASKS`, `COMPACTION_MIN_COMMIT_INTERVAL_SECONDS`).

**Memory.** Without a limit delta-rs runs one task per CPU. Each task holds the
output file it is building, so peak memory grows with the number of concurrent
tasks, not with the table size. `max_spill_size` does not bound it: compaction
has no operator that spills. Measured with `deltalake` 1.6.2 on a local copy of
24 `player_states` partitions (392 files, 5.3 GiB), peak resident memory of the
process:

| concurrent tasks | peak MiB | seconds |
|---|---|---|
| 16 | 5277 | 46 |
| 16, `max_spill_size` 512 MiB | 5743 | 39 |
| 8 | 4030 | 51 |
| 4 | 2957 | 65 |
| 2 | 2018 | 102 |
| 1 | 1377 | 169 |

With three times the data (1176 files, about 16 GiB) 2 tasks peaked at 2085 MiB,
and at 2095 MiB with a commit per bin. The same 2 tasks against a local S3 server
peaked at 1642 MiB (16 tasks: 6188 MiB). The process that runs the maintenance
needs about 2 GiB for compaction, on top of whatever else shares its memory limit.

**Commits.** An interval of 0 commits each finished bin, so a killed or failed run
keeps the bins it committed and the next run compacts only what is left. It does
not lower memory. Consequences:

- One compaction of a fragmented table makes many versions, not one.
- The row-count check runs only when `compact()` returns. Bins committed by a
  call that failed midway are not checked by it.
- A run started within the quiet period after an interrupted one is refused by
  the in-flight guard, which counts these commits. The DAG's retries span longer
  than the quiet period.
- Output files of bins that were not committed stay on storage until a full
  vacuum removes them after the retention period.

## AC7-AC9: backend selection (fail-closed)

`CS2_DELTA_TARGET=ovh` is REQUIRED -- no default. Unset/unrecognised
values (including the removed `minio`) raise `DeltaTargetError` before any
table is listed or any S3 call is made. The one target resolves the lake
settings through `LakeSettings.from_environment` (`silver.maintenance.delta_backend.OvhDeltaTarget`):
https only, no credential or region default, `AWS_ALLOW_HTTP` always `false`.
(History: originally there were two branches, `MinioConfig` and gold's
OVH credentials class; both are gone.)

### The bucket maintenance may delete from (`CS2_DELTA_EXPECTED_BUCKET`)

`CS2_DELTA_EXPECTED_BUCKET` is REQUIRED -- no default. It names the one bucket
the destructive stages may run against, and is set separately from
`OVH_S3_BUCKET`: `resolve_delta_config` refuses to start without it, and
`assert_endpoint_matches_target` refuses any destructive stage when the resolved
lake bucket differs. The Airflow stack sets it in
its compose file; a command run by hand (`guard-check`,
`run`, `set_silver_table_properties`, `vacuum_silver_orphans`,
`compact_silver_zstd`, `measure_orphans`) needs it in its environment too.

### Required `.env` entries

`pipeline/.env` **MUST** contain exactly one of:

```
CS2_DELTA_TARGET=ovh       # the only accepted value
```

There is **no default**. `pipeline/.env` is gitignored, so this requirement
is stated here and in the tracked `pipeline/docker-compose.yaml` comment
rather than in `.env` itself -- a fresh clone/host has no `.env` to inherit
it from. If the entry is missing, `docker compose` still works project-wide
but `cs2_silver_delta_maintenance` refuses to start (`REFUSING TO START:
CS2_DELTA_TARGET must be one of ('minio', 'ovh'); got <unset>`), which is
the intended behaviour: the job vacuums, and guessing the lake is the one
failure mode that is unrecoverable.

### MAJ-1 (round 4): the compose default was a silent default, and is now `${VAR:-}`

**What shipped through round 3, and why it was wrong.** The compose entry was
`CS2_DELTA_TARGET: ${CS2_DELTA_TARGET:-minio}`, justified on the grounds that
the only alternative (`${VAR:?...}`) breaks compose project-wide. That
dichotomy was **false** -- a third form exists. And the `:-minio` default is
not merely a cosmetic AC7 deviation, because **AC9 provably cannot backstop
it**: `assert_endpoint_matches_target` accepts `bucket == "example-legacy-lake-bucket"`
with host in `{127.0.0.1, localhost, minio}`. On the VPS after the OVH retarget
-- the task this one blocks, where the target genuinely becomes `ovh` -- a
`.env` omitting the variable yields `target=minio`, `bucket=example-legacy-lake-bucket`,
`host=minio`: every AC9 check passes, the job vacuums the **old MinIO lake**,
the OVH lake accumulates orphans unmaintained, and the run reports green.
That is the DESIGN section's forbidden scenario reached through the shipped
compose file.

**All three forms, measured** (round 4). Against THIS `docker-compose.yaml`
and a copy of the live `pipeline/.env` with the `CS2_DELTA_TARGET` line
stripped out (64 -> 63 lines), `CS2_DELTA_TARGET` unset in the invoking
shell:

```
docker compose --project-directory pipeline -f pipeline/docker-compose.yaml \
               --env-file <stripped .env> config
```

| form | `docker compose config` | value the job receives | verdict |
| --- | --- | --- | --- |
| `${VAR:?...}` | **rc=1** -- `error while interpolating x-airflow-common.environment.CS2_DELTA_TARGET: required variable CS2_DELTA_TARGET is missing a value` | job never runs; `ps\|logs\|down\|up` broken for the **7** services carrying the key | rejected |
| `${VAR:-minio}` | rc=0 | `minio` -- **silent default**, violates AC7 | rejected |
| **`${VAR:-}`** | **rc=0** | `""` -> `resolve_delta_config()` raises; CLI **exit 2**, task `RuntimeError` | **CHOSEN** |

**NIT-4: the previous "all 8 services" wording above was off by
one, and is corrected.** `CS2_DELTA_TARGET` is declared exactly once, on the
`x-airflow-common` YAML anchor's `environment` block
(`pipeline/docker-compose.yaml:76`). The RESOLVED `docker compose config`
output carries the key on the **7** service-level entries that extend that
anchor; an 8th grep match is the emitted `x-airflow-common` anchor
definition itself, not a service. (The `${VAR:?...}` failure mode does still
break `docker compose config` for the whole project -- interpolation fails
before any service is resolved, regardless of how many carry the key --
that part of the finding was already stated correctly elsewhere and is
unaffected by this count correction.)

Fail-closed confirmed at BOTH layers, not inferred:

```
$ CS2_DELTA_TARGET= python -m silver.maintenance.silver_delta_maintenance guard-check
REFUSING TO START: CS2_DELTA_TARGET must be one of ('minio', 'ovh'); got <unset>. ...
$ echo $?
2
$ docker exec -e CS2_DELTA_TARGET= esports-airflow-worker-1 python -c "...run_silver_maintenance..."
RuntimeError RAISED: REFUSING TO START: CS2_DELTA_TARGET must be one of ('minio', 'ovh'); got <unset>...
```

(The second command runs the REAL Airflow task body inside the live worker,
i.e. the production path on `deltalake 1.6.2`, not a host-side stand-in.)

Regression-checked in the same round, so the fix cannot be a silent
functional change: with the real `.env` (which does set
`CS2_DELTA_TARGET=minio`) the shipped form resolves to `minio`, and with
`CS2_DELTA_TARGET=ovh` exported it resolves to `ovh`. The empty fallback
applies only when nothing set it.

**MIN-1 (round 4): the round-3 justification was refuted by the file it
named.** Both this runbook and the compose comment previously claimed the
`:?` experiment was verified "against the live deployment's own
`pipeline/.env`, **which does not set the var**". `pipeline/.env:64` **does**
set `CS2_DELTA_TARGET=minio` -- the line was added at **12:47:32 CEST
(10:47:32.544151 UTC)** in that same round. **NIT-2:** an earlier version
of this sentence carried the uncorrected value with a `Z` (UTC) suffix on the
CEST wall-clock number -- `12:47:32Z` -- in the very section correcting
round 2's own confusion between the two. Re-measured against the live `.env` bound to the live Airflow stack
(64 lines / 1,862 bytes, `CS2_DELTA_TARGET=minio` at line 64 -- not the
worktree path that copy happens to live at today, which is scheduled for
removal and not load-bearing for this claim): mtime is
`2026-07-25T10:47:32.544151+00:00` UTC, which is `12:47:32` in
Europe/Warsaw (CEST, UTC+2) -- confirming the CEST reading and correcting
the stray `Z`.
Against the real `.env`, all three forms return rc=0, so that experiment as
described could not have produced the quoted rc=1. The experiment that DID
produce it was a throwaway two-file compose pair against a synthetic `.env`
lacking the variable -- true, but not the experiment the text described. Both
artifacts now describe the round-4 experiment above, which was run against
the real compose file and a real stripped `.env`, and which reproduces the
rc=1 result honestly.

AC7's fail-closed requirement is a property of the JOB, and
`resolve_delta_config()` enforces it in code with tests
(`silver/tests/test_delta_backend.py`). What round 4 changes is that the
deployment layer no longer *pre-empts* that branch: it propagates "unset" as
an empty string instead of substituting a lake name.

**m10 (round 2): the `DeltaLakeConfig` Protocol now actually typechecks,
closing a regression this task itself introduced.** `mypy
silver/maintenance/delta_backend.py` alone had 2 errors (the Protocol
declared plain attributes, which mypy requires to be SETTABLE for
structural conformance -- but both `MinioDeltaTarget`/`OvhDeltaTarget` are
frozen dataclasses exposing read-only `@property` accessors, so neither
implementation could ever satisfy it); adding
`silver_delta_maintenance.py` surfaced more from passing a
`DeltaLakeConfig` into `delta_ops.py` helpers typed narrowly for
`MinioConfig`. Fixed structurally, but SCOPED: every Protocol member is now
a `@property` (readable, matching what a frozen dataclass can actually
provide) and the whole Protocol is declared in
`silver/maintenance/delta_backend.py` -- this task's own file.

A round-2 attempt also split the shared half of that Protocol into
`silver/maintenance/delta_ops.py` and re-annotated eight of its function
signatures from `MinioConfig` to it. That was REVERTED: `delta_ops.py` is
pre-existing code inherited from the orphan-vacuum task and shared with
`vacuum_silver_orphans.py`, `compact_silver_zstd.py` and
`set_silver_table_properties.py`, and a maintenance-schedule task should not
be re-typing a module three sibling scripts depend on for a mypy-only
benefit. `MinioConfig` needed zero changes either way (both
`MinioDeltaTarget`/`OvhDeltaTarget` satisfy the Protocol by duck typing at
runtime, which is what actually matters here), and the
sibling scripts keep passing raw `MinioConfig` instances unmodified.
Measured cost of that revert, stated plainly rather than glossed:
`mypy silver/maintenance/delta_backend.py silver/maintenance/silver_delta_maintenance.py
--ignore-missing-imports` reports **13 `arg-type` errors**, all of the form
`Argument 1 to "open_delta_table"/"build_s3_client"/"build_duckdb_connection"/"list_silver_tables"/"row_count_via_duckdb"
has incompatible type "DeltaLakeConfig"; expected "MinioConfig"`, all inside
`silver_delta_maintenance.py` (this task's own file), and all annotation-only
-- the runtime path is duck-typed and was exercised live in-container against
MinIO. `delta_backend.py` itself is mypy-clean. mypy is NOT a CI gate for
`silver/` or `pipeline/` (`.github/workflows` runs it only for `agent/` and
`common/`), so this is a typing debt, not a broken build. Hoisting a
shared config Protocol into `delta_ops.py` -- which clears all 13 -- is
**filed as a separate follow-up**, carrying the exact 13 line numbers, the 158-error
package baseline, and a requirement that the three sibling maintenance
scripts be re-checked in the same change. The fact that mypy is not a CI gate
here is itself part of a larger gap: **no workflow runs `silver/tests` or
`pipeline/tests` at all**, so every test this task adds (44 at last count:
35 silver + 9 pipeline) is invisible to CI -- filed as a follow-up to add a CI job for these tests.

Same reasoning for the M2 telemetry helper: `list_physical_parquet_paths()`
lives in `silver/maintenance/silver_delta_maintenance.py` (this task's own
module), not in shared `delta_ops.py`. Promote it if a second caller ever
appears.

### `assert_endpoint_matches_target` now fails closed on an unrecognised label

Its two per-target branches only cover `{"minio", "ovh"}`. Previously, any
`expected_target` outside that set fell through both `if` blocks and
returned without raising -- a fail-closed precondition with a silent no-op on
unknown labels. Unreachable today (argparse `choices=["minio", "ovh"]` plus
`resolve_delta_config()`'s own `_TARGETS` check), but this function is a
standalone safety assertion re-run at every destructive call site and must
not rely on an upstream caller having already validated the label. Fixed
with an explicit else-raise; proven non-vacuous by a revert probe (reverting
the guard makes the added test fail for the stated reason).

## AC10: relocation demonstrated

- **MinIO**: the full job body (`guard-check`, `run`, `verify`) ran for real
  against the live MinIO-backed lake. **MIN-5 (round 4): the pointer here used
  to cite a task report for the transcript, and there was no
  transcript in that file** -- the round-3 rewrite replaced the round-1 report
  wholesale. The reference is corrected to the artifacts that actually exist
  and are **tracked**, so a reviewer can check them from the branch alone:
  - `manifests/maintenance_scheduled_run_result.json` -- the report the green
    **scheduled** DAG run returned (19/19 tables, `failed_tables: []`, every
    vacuum `retention_hours: 168` / `full: true`, all three reclaim counters
    0), with a `_provenance` block.
  - `manifests/maintenance_run_result.json` -- a host CLI `run` at the true
    default 30-minute quiet window.
  - `manifests/maintenance_verify_result.json` -- AC6 row-count + config parity,
    19/19 clean against `manifests/vacuum_orphans_baseline.json`.
- **OVH**: no writable OVH bucket exists yet (per an earlier scope note:
  "no OVH Public Cloud project exists yet"). What WAS exercised for real,
  against well-formed synthetic `OVH_S3_*` env vars pointed at OVH's REAL
  `s3.gra.io.cloud.ovh.net` endpoint: `resolve_delta_config("ovh")`
  resolving a real `OvhDeltaTarget`, `storage_options()` correctly setting
  `AWS_ALLOW_HTTP=false` and `AWS_S3_ALLOW_UNSAFE_RENAME=true`,
  `assert_endpoint_matches_target()` passing for `ovh` and correctly
  rejecting a same-config check against `minio`, and `guard-check --target
  ovh` going all the way to a REAL network call against the REAL OVH
  endpoint via `silver.maintenance.delta_ops.build_s3_client()` (an
  EXISTING, unmodified helper, accepting the `OvhDeltaTarget` adapter via
  duck typing with zero code changes to `delta_ops.py`) -- OVH's own server
  rejected the fake credentials (`InvalidAccessKeyId` / `SignatureDoesNotMatch`,
  both real `botocore.exceptions.ClientError` responses from OVH, not a
  local stub), proving the OVH branch reaches a real remote boundary rather
  than silently no-op'ing. The actual destructive write path (a real
  vacuum/compact commit against an OVH bucket) was NOT exercised -- there is
  nothing to write to and no real credentials exist. This is the stated,
  expected boundary of this task's proof, not a gap introduced by it.
- **Reverse direction (OVH -> MinIO rollback)**: the exact same
  `resolve_delta_config("minio")` / `assert_endpoint_matches_target(...,
  "minio")` path used for the primary MinIO runs above IS the rollback
  path -- there is only one MinIO branch, used both as "today's backend"
  and as "the rollback target", so no separate code exists that could
  diverge between the two directions.

## AC11: `AWS_S3_ALLOW_UNSAFE_RENAME` on the OVH branch

Set unconditionally inside `OvhDeltaTarget.storage_options()` (see
`silver/maintenance/delta_backend.py`), for every OVH write (vacuum's
tombstone commit, a `set_table_properties` commit, an `optimize.compact()`
commit) -- not only compaction -- because every Delta commit on S3 needs an
atomic rename/put-if-absent, and delta-rs refuses that on S3 without a
DynamoDB `LockClient`, which OVH has none configured for. This is a
single-writer-only escape hatch: there is no lock client, and this job does not
count on a concurrent second writer being refused. Two things keep another
silver writer away from the maintenance, and neither covers every case:

* **AC4's `assert_no_rebuild_in_flight()` guard**, in the job itself, so it
  applies however the writer and the maintenance were started. It refuses the
  run when a table in scope was committed to within the last 30 minutes. It
  does not detect a build that is still running and has not committed yet, or
  a writer that starts after the check. It is correctness-critical on the OVH
  branch, not hygiene.
* **The Airflow pool `lake_runs`**, for the DAG runs. The maintenance task takes
  all its slots, so it and a silver window task never run at the same time
  (see "Real mutual exclusion" below). It does not cover a lake run started by
  hand, maintenance started from the CLI, or a run still going on the host
  after its Airflow task gave up waiting for it. For these the guard is the
  only check.

### m6 (round 4): what the guard alone covers, and the residual it does not

**Correction to this section's own wording.** It previously said the guard
"plus `max_active_runs=1` on the DAG" is "the ONLY thing preventing two
writers from racing on OVH". "The only thing" was accurate then, before the
pool described below; "preventing" was not, and the sentence read as a claim of
full protection. What is true of the guard, stated so a reader of the OVH
branch is not misled:

* `assert_no_rebuild_in_flight()` is called **once**, at the top of
  `run_maintenance()` (`silver_delta_maintenance.py`). The per-table loop then
  commits for **~55s across 19 tables** (measured: the green scheduled run,
  `12:34:56Z` -> `12:35:51Z`) with **no re-check and no lease held**.
* So a `cs2_silver_duckdb` run that **starts after** the guard has passed is
  not detected **by this guard alone**, and on OVH -- where
  `AWS_S3_ALLOW_UNSAFE_RENAME=true` removes delta-rs's own last-resort
  rejection -- it would race the compaction commit. On MinIO delta-rs still
  refuses the unsafe rename, so there is a check of last resort there.
* A silver window build that **started before** the guard is not detected
  either until it commits: the guard reads committed writes only, and the
  build commits its output tables at its end.
* Late rebuild starts are **not hypothetical**: the `m6` comment in
  `pipeline/dags/cs2_silver_delta_maintenance.py` records scheduled
  `cs2_silver_duckdb` runs starting well after their nominal 00:00-Warsaw slot
  on a backlogged scheduler -- which is why the retry budget is 6 x 10 min.
* `max_active_runs=1` only prevents the **maintenance DAG overlapping
  itself**. At the time this section was first written there was also **no**
  Airflow pool and **no** dataset/asset edge between `cs2_silver_duckdb` and
  `cs2_silver_delta_maintenance` -- true as far as it went, but it omitted
  that the REBUILD side was already pooled: `cs2_silver_duckdb`'s
  `run_window` task has declared `pool="silver_pool"` (1 slot, "Serialize
  silver DuckDB windows") since before this work began
  (`pipeline/dags/cs2_silver_duckdb.py:435`). The gap was never "no pool
  anywhere" -- it was "no SHARED pool between the two DAGs", i.e. the
  maintenance side declared none. A follow-up (below) closes that gap by
  joining the existing pool rather than building a new one.

AC4 and AC11 as literally worded were satisfied even before that follow-up (the
guard exists, refuses in flight, is proven live, and this file plus
`OvhDeltaTarget`'s docstring both declare it correctness-critical on OVH).
What was corrected here was the strength of the "preventing" claim.

### Real mutual exclusion, landed

**Today:** the pool is `lake_runs`, with as many slots as the host
configuration's `max_concurrent_runs`. A silver window task takes one slot and
the maintenance task takes all of them, so the two tasks never run at once. The
pool does not cover a lake run started by hand, maintenance started from the
CLI, or a run still going on the host after its Airflow task gave up waiting
for it; for these only the guard is left, and it does not see a build before
the build's commits. The text below records the decision as it was made, with
the earlier pool.

**Mechanism chosen: option (a), join the existing `silver_pool`.** The
maintenance DAG's `run_silver_maintenance` task
(`pipeline/dags/tasks/silver_delta_maintenance_tasks.py`) now declares
`pool="silver_pool"` -- the SAME 1-slot pool `cs2_silver_duckdb`'s
`run_window` task already held. Airflow enforces pool membership globally,
not per-DAG, so the two DAGs' writer tasks now serialise: whichever task
acquires the single slot runs to completion before the other can start.
This closes the DAG-scheduled instance of the race described above.

Why option (a) over the other proposals, decided rather than
defaulted to:

* **Not a new dedicated pool** (the original task text suggested creating
  `silver_delta_writer`). A 1-slot `silver_pool` already existed --
  verified against the live Airflow metadata DB (`slot_pool` table) before
  this task started -- so a second pool would have been redundant
  infrastructure for the same purpose.
* **Not a lease/DynamoDB-compatible LockClient** (options (b)/(c)). Both
  would additionally cover an ad-hoc CLI invocation, which the pool does
  not (see residual below) -- but both are more infrastructure to build and
  operate, and in production both writers already run exclusively through
  Airflow, so the CLI-bypass gap is judged an acceptable residual rather
  than a reason to build a lease. Revisit if the CLI path is ever used for
  anything beyond a controlled, single-operator demo.

**Trade-off accepted, not hidden:** `silver_pool` is scoped to DuckDB
rebuild windows. Joining it means the maintenance job now QUEUES behind an
in-progress rebuild rather than running concurrently guarded only by
`assert_no_rebuild_in_flight()`. That is the correct trade for a job that
vacuums: a queued wait is safe, a race is not. In the normal case this costs
nothing observable -- the maintenance slot (04:30 Europe/Warsaw) already
runs hours clear of the rebuild anchor (00:00 Europe/Warsaw); see the
schedule-gap analysis earlier in this file.

**Residual, stated so it is not overclaimed:** the pool only
binds tasks that declare it. An ad-hoc CLI invocation
(`python -m silver.maintenance.silver_delta_maintenance run`) never goes
through Airflow's scheduler/executor, so it bypasses `silver_pool` entirely
and still relies solely on `assert_no_rebuild_in_flight()` -- unchanged from
before this task. `assert_no_rebuild_in_flight()` itself is unmodified and
still additive-only; nothing about it was weakened.

**CLI ordering, observed round 4 while exercising this** (so nobody
re-discovers it as a defect): `main()` performs S3 table discovery
(`list_silver_tables`) *before* calling `cmd_guard_check`, so on the CLI the
OVH `quiet_minutes` override refusal is only reached once discovery succeeds
-- against a bucket with no valid credentials, `guard-check --target ovh
--quiet-minutes 5` dies at botocore instead. Passing `--tables` explicitly
skips discovery and reaches the refusal:

```
$ ... guard-check --target ovh --tables player_states --quiet-minutes 5
QuietPeriodGuardError: quiet_minutes override (5) is not permitted for target=ovh ...
$ ... guard-check --target ovh --tables player_states            # default 30
botocore ClientError: SignatureDoesNotMatch ...   # override guard passed, then the real OVH boundary
```

This is ordering, not a hole: discovery is READ-ONLY, and the refusal still
precedes every guard evaluation and every destructive stage. On the Airflow
path the ordering is the same, and the worker has real credentials, so the
refusal is reached normally. The unit test
(`test_quiet_minutes_override_forbidden_on_ovh_allowed_on_minio`) covers the
function directly and does not depend on this ordering.

**Why a per-destructive-stage re-check was NOT added instead** (rejected with
reasons, so it is not re-litigated blindly):

1. It **self-trips on this job's own commits**. Not theoretical -- observed
   live at `2026-07-25T12:37:45Z`, where a plain `run` refused because of the
   green scheduled run's own `player_states` OPTIMIZE two minutes earlier. A
   naive re-check before each stage would abort partway through the 19 tables
   on every run that compacts anything.
2. It **narrows the race window, it does not close it**. A writer starting 1 ms
   after the re-check still races. Shipping a narrower TOCTOU window as if it
   were a fix is worse than documenting the residual and fixing it properly.
3. It **adds a mid-run abort mode** the current shape does not have (partial
   maintenance across 19 tables, with `player_states` sorted last and
   therefore first to be skipped) -- the exact failure mode `m9` was fixed to
   eliminate.

## m1 (round 2): the DAG's `dry_run=True` mode previously always crashed

`silver_delta_maintenance_tasks.py::run_silver_maintenance`'s dry_run branch
returns `cmd_guard_check()`'s report, whose `"tables"` key is a plain
`list[str]` (the discovered table names) -- NOT the `dict[str, dict]`
per-table-result shape `run_maintenance()`'s report uses. The downstream
`publish_silver_maintenance_report()` unconditionally called `.values()` on
`report["tables"]`, so every dry_run DAG run crashed with `AttributeError:
'list' object has no attribute 'values'`. The existing test stopped one
task short of catching this (it asserted `run_silver_maintenance()`'s
return value but never fed it into `publish_silver_maintenance_report()`).
Fixed: `publish_silver_maintenance_report()` now branches on
`report.get("dry_run")` instead of assuming a shape from `tables`; the test
was extended to call both tasks in sequence, proven to fail pre-fix.

**MINOR-4: "(always present)" above is WITHDRAWN.** Round-2 NIT
n2 already corrected this in the code's own docstring
(`publish_silver_maintenance_report`, `pipeline/dags/tasks/silver_delta_maintenance_tasks.py`)
and declared that wording FALSE, but this runbook copy was never updated
until now. The `dry_run` key is present ONLY on the dry_run branch's report
(`{"dry_run": True, **cmd_guard_check(...)}`); `run_maintenance()`'s report
has no `dry_run` key at all -- confirmed against both committed manifests and
the live XCom of the green scheduled run. `report.get("dry_run")` is
therefore load-bearing, not defensive decoration: a missing key is the
NORMAL real-run shape and correctly falls through to the per-table `dict`
branch.

## n6 (round 2): deltalake version drift, host vs. in-container

Host: `deltalake==1.6.0`. `esports-airflow-worker-1` (after the
`_PIP_ADDITIONAL_REQUIREMENTS: deltalake>=0.17.0` runtime install):
`deltalake==1.6.2`. All of round 1's vacuum/optimize behaviour was verified
only on the host (1.6.0); now that M1 makes the DAG actually runnable
in-container, the real production code path runs on 1.6.2, unverified until
this round's in-container DAG proof. The
version spread is a minor patch bump (1.6.0 -> 1.6.2); no behaviour change
relevant to this job's usage (`optimize.compact()`, `vacuum(dry_run=,
full=)`, `get_add_actions()`) is documented between them, and the
in-container DAG run this round exercises 1.6.2 directly, closing the gap.

**Round 3 answer to "does it matter now that the DAG runs in-container":
no, on the evidence, and the evidence is now a like-for-like comparison.**
Re-confirmed 2026-07-25: host `deltalake 1.6.0`, `esports-airflow-worker-1`
`deltalake 1.6.2`. The green scheduled run executed the production path on
**1.6.2** and produced semantics identical to the host's 1.6.0 runs on the
same lake: same 19 tables discovered, same `retention_hours=168` /
`full=true` on every vacuum, `physically_removed_count`,
`phantom_redelete_count` and `removed_count` all 0 on both, and the same
bin-packing decision (`totalConsideredFiles: 243`, `totalFilesSkipped: 240`
on `player_states`). So the drift is real but currently behaviour-neutral
for this job.

**MIN-9 (round 4): it is a latent risk, and it now has a tracked follow-up.**
`pipeline/docker-compose.yaml`'s
`_PIP_ADDITIONAL_REQUIREMENTS` carries `deltalake>=0.17.0`, an open lower
bound resolved at container start, and spanning a major version (0.x -> 1.x).
Why that is worse here than ordinary version hygiene: **the entire AC5
amendment rests on one specific delta-rs behaviour** -- full-mode vacuum
deciding a superseded file's eligibility from that file's own tombstone
`deletionTimestamp` (physical mtime only for never-tracked files). That
mechanism is what makes same-session orphan flatness unsatisfiable under a
168h floor, and it is what the AC5c follow-up's whole demonstration is built on. This
job VACUUMS on a schedule, so an unpinned delta-rs means a worker-image
rebuild can change reclamation semantics under a destructive scheduled job
with **no diff anywhere in the repo**.

Not pinned in this task, deliberately: `_PIP_ADDITIONAL_REQUIREMENTS` is a
single shared string on the `x-airflow-common` anchor, consumed by every
service in the `esports` stack and therefore by every DAG family in the
project (demo, bronze, silver, gold, ml). Pinning it changes the runtime
dependency set for all of them and needs a rebuild plus a per-family smoke
test -- a shared-infra change with a blast radius well beyond a silver
maintenance schedule. That follow-up requires pinning to the versions **already
running** (not a bump), and requires the pin to carry a comment naming the
delta-rs behaviour it protects.

## Operational notes and known gaps (round 4)

### The DAG runs no `verify` stage (n4)

`cs2_silver_delta_maintenance_pipeline()` is three tasks --
`build_silver_maintenance_plan` -> `run_silver_maintenance` ->
`publish_silver_maintenance_report`. There is **no** `verify` task, and this
module has no `verify_silver_maintenance` Airflow task at all (an earlier
comment in `silver_delta_maintenance_tasks.py` referenced one; corrected in
round 4). So the row-count/config parity check against
`manifests/vacuum_orphans_baseline.json` -- `verify_maintenance()` /
`python -m silver.maintenance.silver_delta_maintenance verify` -- runs **only
when an operator runs it by hand**. Cumulative drift across many scheduled
cycles is therefore not caught automatically.

Why it is not wired in as a fourth task today: `verify` reads every table's
row count via DuckDB, i.e. a full scan of 28.6 GiB per invocation -- daily is
disproportionate for a check whose purpose is to catch cumulative drift, and
the per-run integrity properties are already enforced *inline* by the
`run` stage itself (`assert_live_configuration_matches_manifest()` on every
table on every cycle, plus the post-commit row-count guards in
`run_compaction_stage()`/`run_vacuum_stage()`, which restore or raise). What
`verify` adds over those is the comparison to the **baseline oracle**
across the whole history. Run it after any manual maintenance, after any
rebuild backfill, and as part of discharging the AC5c follow-up. If it should become a
scheduled weekly task, that is a small follow-up -- not silently assumed to be
happening.

### Docker creates empty `pipeline/silver` and `pipeline/gold` in the host tree (n12)

Both exist in this worktree as **empty, untracked** directories (verified;
they are invisible to `git status` because git does not track empty
directories). They are harmless **today**: the compose mounts are
`../silver` and `../gold` -- verified on the live worker as
`<worktree>/silver -> /opt/airflow/CS_data_pipeline/silver` -- and
`pipeline/` itself mounts at `/opt/airflow/CS_data_pipeline`, so the real
sibling directories mount **over** the empty ones.

The hazard to be aware of for the VPS Airflow stack, where
`pipeline/` may be deployed without its `silver`/`gold` siblings: Docker
creates a missing bind-mount source rather than failing, so `docker compose
up` would succeed and `/opt/airflow/CS_data_pipeline/silver` would be an
**empty directory** instead of absent. Python 3 then treats it as an implicit
namespace package -- `import silver` **succeeds** and only
`import silver.maintenance...` fails, at task run time, with a
`ModuleNotFoundError` that points at the submodule rather than at the missing
mount. Verified in round 4 rather than assumed, against an empty directory
named `silver/` on `sys.path`:

```
import silver          -> <module 'silver' (namespace) from [...]>, __file__ is None
import silver.maintenance.silver_delta_maintenance
                       -> ModuleNotFoundError: No module named 'silver.maintenance'
```

That is a materially worse diagnostic than the `No module named 'silver'`
that M1 originally produced, and it is not rescued by the package's lazy
loader: `find_spec("silver")` returns a namespace spec for an empty
directory, so `silver/__init__.py` is never found and the submodule import
fails identically. When deploying to the VPS, assert the mount source exists
and is non-empty **before** `up`, rather than trusting `up` to fail.

### The bare CLI silently dropped its own logging

`main()` (the `python -m silver.maintenance.silver_delta_maintenance ...`
entry point) never called `logging.basicConfig()`, and nothing else on that
path did either -- so every `logger.info()`/`error()` call in this module and
in `delta_backend.assert_endpoint_matches_target()` (including the
target/bucket/endpoint confirmation AC9 relies on -- the
`"CONFIRMED destructive-stage precondition: target=%s bucket=%s
endpoint=%s"` record in `delta_backend.py`, and `guard-check`'s own
`"GUARD CHECK PASSED: target=%s tables=%s retention_hours=%s (floor=%s)"`
record in `silver_delta_maintenance.py`) was silently dropped by
Python's `logging.lastResort` handler, which only surfaces WARNING+ with no
formatting. Measured pre-fix: `guard-check --target minio` emitted **0
bytes** on stdout and stderr, rc=0. Fixed by adding one
`logging.basicConfig(level=logging.INFO, ..., stream=sys.stderr)` call in
`main()`; measured post-fix: **194 bytes** on stderr. Scoped to this CLI
entry point only -- `pipeline/dags/tasks/silver_delta_maintenance_tasks.py`
calls `run_maintenance()`/`cmd_guard_check()` as a library and relies on
Airflow's own root-logging configuration, which this change does not touch.

## Manual operation

```
python -m silver.maintenance.silver_delta_maintenance guard-check --target minio
python -m silver.maintenance.silver_delta_maintenance run          --target minio
python -m silver.maintenance.silver_delta_maintenance verify       --target minio
```

`--target ovh` (or `CS2_DELTA_TARGET=ovh`) selects the OVH resolver instead;
see AC10 above for what has and has not been proven against it.

Sample `guard-check` stderr on a passing run (re-run verbatim, not
composed by hand):

```
INFO CONFIRMED destructive-stage precondition: target=minio bucket=example-legacy-lake-bucket endpoint=http://127.0.0.1:9000
INFO GUARD CHECK PASSED: target=minio tables=19 retention_hours=168 (floor=168)
```


## Expired Delta log files

No writer commit deletes expired log files (`writer_post_commit_properties()` of
`cs_platform_common.lake_access`): on a slow object store the delete failed a write that had already
landed. The `run` stage, and so the maintenance DAG, deletes them first for every table in scope and
reports each table under `log_cleanup`; a failed table is retried by the next run and fails nothing.
For tables no maintenance run covers, or a backlog after a long pause:

```bash
python -m cs_platform_common.lake_access.cleanup_delta_logs s3://<bucket>/<prefix>
```
