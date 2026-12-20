# Audit Retention Decision

Status: DECIDED. Non-goal: this doc does not implement the new audit
fields, and does not implement durable audit storage (option (b) below) --
it records the retention mechanism and the accepted decision so the audit-field
change lands with eyes open about how long its records actually survive.

## Why this matters

New audit-attribution fields are being added so incidents can be scoped back to
the request that caused them. That is worthless if the audit record has
already been evicted before anyone notices the dirty data -- and on this
project dirty data is typically found weeks to months after ingestion, not
minutes. This doc establishes the actual retention window and makes an
explicit call on what to do about it.

## 1. `log_retention_days` is inert (confirmed)

`ObservabilitySettings.log_retention_days` (`agent/src/cs2_analytics_agent/settings.py`,
default `14`, bounded `0..90`) has exactly ONE consumer in the codebase:
`operations._storage_health` passes it straight through to
`operations._path_health(..., retention_days=settings.observability.log_retention_days)`,
which packages it unchanged into a `StorageHealth` report row (`operations.py`,
class `StorageHealth`) returned on the `/health` surface. `_path_health` never
reads the clock, never lists directory contents by age, and never deletes
anything -- it only probes `path.exists()` / writability. Grepping the whole
`agent/` tree for `retention_days` turns up exactly three hits: the settings
field, its one `_storage_health`/`_path_health` consumer, and one assertion
in `agent/tests/test_settings_and_entrypoints.py` that checks the default
value round-trips through `Settings`. There is no deletion job, no cron, no
timed rotation anywhere that reads this field. Raising the default would
change a number reported on `/health` and nothing else -- confirmed as a
non-goal for this task, and the `settings.py` field description was updated
in this change to say so explicitly (in place, not as new behavior).

## 2. The file sink is size-based, not time-based (verified)

When `audit_sink="file"`, `logging_config._build_audit_handler`
(`agent/src/cs2_analytics_agent/logging_config.py`) constructs a
`logging.handlers.RotatingFileHandler` with `maxBytes=settings.log_max_file_mb
* 1024 * 1024` and `backupCount=3`. `ObservabilitySettings.log_max_file_mb`
defaults to `25` (MB). `RotatingFileHandler` keeps the active file plus
`backupCount` rotated backups, i.e. `backupCount + 1 = 4` files on disk at
the default settings, each capped at `log_max_file_mb`. Default total budget:
`4 * 25MB = 100MB`, purely size-triggered -- there is no age-based eviction
in `RotatingFileHandler`, so the true retention window is "however long it
takes audit-line volume to fill 100MB," not 14 days.

`file` is not the production sink, though -- see below.

## 3. What actually collects audit events in production (confirmed against `deploy/docker-compose.yml`)

`ObservabilitySettings.audit_sink` defaults to `"stdout"`
(`agent/src/cs2_analytics_agent/settings.py`), and both compose services that
ship the agent set `CS2_AGENT_OBSERVABILITY__AUDIT_SINK:
${CS2_AGENT_AUDIT_SINK:-stdout}` in their `environment:` blocks
(`agent/deploy/docker-compose.yml`, services `agent` and `agent-duckdb` --
`agent-duckdb` is the compose DEFAULT profile). `agent/deploy/.env.example`
confirms the same default (`CS2_AGENT_AUDIT_SINK=stdout`). With `audit_sink=stdout`,
`logging_config._build_audit_handler` attaches a plain `logging.StreamHandler`
(no rotation logic of its own) -- so audit-line survival is entirely
delegated to whatever collects the container's stdout.

All three services (`agent`, `trino`, `agent-duckdb`) apply
`logging: *json-file-logging`, an anchor defined once in
`deploy/docker-compose.yml` as:

```yaml
x-json-file-logging: &json-file-logging
  driver: json-file
  options:
    max-size: ${DOCKER_LOG_MAX_SIZE:-50m}   # was 25m before this change
    max-file: "${DOCKER_LOG_MAX_FILES:-4}"  # was 3 before this change
```

Docker's `json-file` driver rotates a container's ENTIRE stdout/stderr stream
(not a per-logger split) once the active file hits `max-size`, keeping up to
`max-file` files total -- so the retained budget is `max-size * max-file`.
Before this change that was `25m * 3 = 75MB`; that 75MB is shared with EVERY
line the container writes to stdout, not just audit events (uvicorn access
logs, health-check chatter, warnings, tracebacks, etc.), and it is
purely size-based -- there is no `max-age`/time component to the `json-file`
driver at all. This is confirmed directly from the compose file, matching
the notes of the earlier investigation.

## 4. Accepted cost of the new audit fields (recorded, not re-measured here)

The investigation measured a blended **+44.4%** audit line size
increase from the new attribution fields, approximately **+224 bytes/line**
flat overhead. Under a size-based sink (both the `file` RotatingFileHandler
and the production `stdout` -> Docker `json-file` path are size-based), a
flat per-line size increase directly reduces the number of retained events
by roughly the same fraction: **~30% fewer audit events retained** in the
same byte budget once the new fields land. This task re-states that figure rather
than re-measuring it, per the task brief's explicit allowance ("re-measure
only if you have reason to think the field set changed") -- the field set
has not changed as of this task.

## 5. Truncation mitigation decision: ADOPT

The investigation identified a truncation mitigation -- an 8-char
checksum prefix plus a 12-char SHA instead of full-length hashes -- that
recovers 84 bytes/line, i.e. **38% of the +224 byte overhead**, at no
functional cost (audit hashes only need to be locally distinguishable for
incident correlation, not globally collision-proof over the retention
window). Decision: **adopt it as part of the new fields' implementation.** It is
a free win that stacks with the retention-budget change in section 6 below,
and there is no other mitigation on the table that recovers meaningful
budget without adding infrastructure. This decision does not change any code
in this task (the fields have not been implemented yet) -- it is recorded here
so the implementer of the new fields does not have to re-litigate it.

## 6. Final retention decision: (a), with (b) recorded as a future recommendation

Weighing the three options from the task brief:

- **(a) Raise `DOCKER_LOG_MAX_SIZE`/`DOCKER_LOG_MAX_FILES` defaults.**
  Mechanical, in-scope, and cheap: this is a disk-cost change only (the VPS's
  documented resource constraint is RAM, not disk -- see the Trino-retirement
  capacity notes; freeing Trino's ~8.2 GiB RAM footprint is the actual RAM
  fix, unrelated to Docker log disk usage). Does not require new
  infrastructure, a new service, or ongoing operational burden.
- **(b) Ship audit events to durable storage** (e.g. a log-shipping sidecar
  to object storage, a dedicated log database). This is the durable, correct
  long-term answer -- a size-based rotating buffer is fundamentally the
  wrong shape for "find the request that caused dirty data three months
  ago." But it is real new infrastructure (a shipping process or sidecar,
  a destination store, monitoring for that pipeline) on a VPS that is
  already RAM-constrained and mid-migration (Trino retirement, Evidence to
  DuckDB). Building it now, unscoped, risks scope creep into a task
  explicitly marked as decision-only.
- **(c) Accept the window as-is.** Rejected: per the investigation notes, this
  "largely defeats the purpose" -- a budget shared with all stdout,
  size-based, with no time floor, means incident scoping only works for
  very recent incidents, while this project's own dirty-data findings are
  characteristically weeks-to-months delayed. Accepting the status quo
  silently ships the new audit fields with a retention window that undermines the
  reason they exist.

**Decision: (a) now, (b) recommended as a separate follow-up infra epic.**
As of this task, ship the compose-default increase (section 3,
`deploy/docker-compose.yml` + `deploy/.env.example`, `25m x 3 -> 50m x 4`,
`75MB -> 200MB` per-container stdout budget) as the immediate, low-risk
mitigation. Combined with the truncation mitigation in section 5 (recovers
38% of the new fields' overhead), the effective retention loss from the new fields is
more than offset by the larger budget (200MB is ~2.7x the old 75MB budget).
This does **not** solve the underlying problem that production audit
retention is still bounded by container stdout size with no time floor --
it only buys more headroom. **Recommendation for the owner:** file a
follow-up infrastructure change for option (b) (durable audit-event storage) before
treating the new fields' incident-scoping value as reliable for old incidents;
until that change lands, this doc (and the deployment's
operations notes) should be treated as the source of truth that "recent" is the operative
word for incident scoping, not "any time in the retention-days setting."

## Verification performed

- Confirmed the single `log_retention_days` consumer by grepping `agent/`
  for `retention_days` (three hits: field definition, `_storage_health` /
  `_path_health` consumer, one settings-roundtrip test assertion) and
  reading `operations._path_health` end-to-end -- no filesystem listing,
  no deletion, no clock read.
- Read `logging_config._build_audit_handler` to confirm the
  `RotatingFileHandler(maxBytes=..., backupCount=3)` construction and the
  plain `StreamHandler` branch for `audit_sink="stdout"`.
- Read `deploy/docker-compose.yml` in full: confirmed the
  `x-json-file-logging` anchor, its application via `logging:
  *json-file-logging` on all three services (`agent`, `trino`,
  `agent-duckdb`), and the `CS2_AGENT_OBSERVABILITY__AUDIT_SINK` env default
  of `stdout` on both agent services.
- Cross-checked defaults against `deploy/.env.example` (updated in this
  change for consistency).
- Ran the agent test suite after the settings/compose changes; this is a
  docs + config-default change, so no new test was required by the
  acceptance criteria, but the run confirms nothing regressed.
