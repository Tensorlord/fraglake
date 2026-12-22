# Identity Mapping Review UI

Local Streamlit admin UI for reviewing identity-resolution mappings, writing manual overrides and
releasing matches that wait for a player mapping.

## Setup

Run from `pipeline/`:

```powershell
python -m pip install -r tools/identity_mapping_ui/requirements.txt
python -m pip install -e ../common
$env:IDENTITY_RESOLUTION_POSTGRES_DSN="postgresql://<user>:<password>@localhost:5432/<db>?sslmode=disable"
python -m streamlit run tools/identity_mapping_ui/app.py
```

On startup the app looks for a database connection in this order:

1. `IDENTITY_RESOLUTION_POSTGRES_DSN`
2. `IDENTITY_RESOLUTION_POSTGRES_DSN` inside `scripts/.env`
3. `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DATABASE`, `POSTGRES_USER`, and
   `POSTGRES_PASSWORD` inside `scripts/.env`

Use `IDENTITY_RESOLUTION_ENV_FILE` to point at a different env file. The app
then runs `PostgresIdentityRepository.ensure_schema()` so the audit views and
override tables exist.

The UI reads audit views in `identity_resolution` and writes only to:

- `identity_resolution.player_identity_overrides`
- `identity_resolution.team_identity_overrides`
- `identity_resolution.player_do_not_map`

Use the player/team audit tabs to inspect compact mapping rows and open the
detail panels for raw aliases, candidates, full evidence, dominant-clan
evidence, and override evidence. The needs-review tab defaults to `needs_review`
and `unresolved`. Its "Dictionary conflicts" sub-tab reads
`v_player_identity_conflicts` and hides conflicts that come from a manual
override unless "Show manual-override conflicts" is ticked.

After saving an override, rebuild or reprocess affected silver/gold data to materialize the corrected IDs.

## Deferred matches

A silver run holds a match while one of its players has no HLTV identity. A held match stays
published in silver and gold, marked so that a consumer can filter it
([deferred matches](../../../silver/README.md#deferred-matches)). The "Deferred matches" tab shows:

- one row per blocking Steam ID with its names, reason and waiting matches, most matches first. For
  the selected ID, assign an HLTV player (the override form, prefilled; for one match or global) or
  declare it not a player (entity type, reason, author). The entity types offered are those
  `player_do_not_map` holds; while the table is empty the type is typed in;
- every held match with its date, rejection reasons, maps, blocking IDs, `held_since` and
  `released_at`, waiting matches first. A match held more than once shows its latest holding period;
- the active do-not-map entries, each of which can be deactivated.

A release happens in the next select run; the lists change after that date is rebuilt. The tables
are read once per browser session and again on "Reload from the lake".

The tab reads the Delta tables `deferred_match_maps` and `deferred_match_history` from the lake, so
it also needs the shared lake settings `OVH_S3_ENDPOINT_URL`, `OVH_S3_ACCESS_KEY_ID`,
`OVH_S3_SECRET_ACCESS_KEY`, `OVH_S3_BUCKET` and `OVH_S3_REGION` in the environment
(`docs/development.md#configuration-and-secrets`). Without them the tab names the missing variables
and the other tabs work. The tables are expected under `s3://<bucket>/silver/`; set `SILVER_PREFIX`
to review a scratch copy.
