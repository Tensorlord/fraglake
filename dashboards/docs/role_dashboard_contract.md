# Role Dashboard Data Contract

The six role dashboards share `evidence_views.v_role_player_filter_contract` and the Evidence sources prefixed with `role_` under `sources/duckdb_main`.

The serving layer is DuckDB-native (Trino serving retired). The 22 `evidence_views` (+ their `gold` delta_scan backing views over the OVH gold Delta tables) live as catalog objects in a generated persistent DuckDB file, `sources/duckdb_main/duckdb_main.db`, built by `scripts/build-duckdb-main.mjs` from the SSOT DDL in `sql/evidence_views_duckdb/` (replayed in `bootstrap_manifest.json` topological order, so base views like `v_team_round_combat` / `v_player_round_combat` / `v_role_player_filter_contract` are always created before their dependents). `npm run sources` / `npm run build` / `npm run dev` all run the bootstrap first. Per-connection init (extensions + OVH secret) is the generated, gitignored `sources/duckdb_main/initialize.sql`; see `sources/duckdb_main/README.md` for the full design, env vars, and the DATE/TIMESTAMP-as-VARCHAR serving contract.

Rebuild the source from any context that can reach OVH Object Storage, with the five `OVH_S3_*` contract variables in the environment (see the README):

```powershell
cd C:\path\to\cs-platform\dashboards
npm install
npm run sources   # rebuilds duckdb_main.db + initialize.sql, then refreshes Evidence sources
npm run build
```

The shared dashboard grain is:

- `match_date`
- `event_name`
- `map_name`
- `team_hltv_id`
- `player_hltv_id`
- `player_side`
- `half_number`
- `buy_type`

`team_hltv_id` is the dashboard team filter key. It uses the source HLTV team id when present. If a row has no stable HLTV team id but does have a transient `team_id`, the contract uses `-abs(team_id)` as a fallback key and sets `team_identity_source = 'transient_team_id'`. This keeps dashboard rows filterable while avoiding collisions with positive HLTV team ids.

Role pages should use `role_filter_contract` as the shared base for player/date/event/map/side/half/buy filtering. Team dropdowns should be derived from `role_filter_contract` after applying the selected player/date/event/map filters, so a selected player's options only include teams observed for that player under the active filters.

Reusable Evidence dimensions:

- `role_player_dim`
- `role_team_dim`

Silver-only gaps for v1 raw role metrics:

- Entrying: true pathing/site-entry behavior requires silver player position or state data and is unavailable in the v1 gold-backed contract.
- Trading: strict saved-teammate reconstruction requires silver kill/damage sequence detail and is unavailable in the v1 gold-backed contract.
- Opening: attacks-per-round and movement-based aggression require silver player state data and are unavailable in the v1 gold-backed contract.
- Clutching: exact time-alive and true save detection require silver event/state detail and are unavailable in the v1 gold-backed contract.
- Sniping: misses/scoped behavior beyond available weapon fire aggregates is unavailable in the v1 gold-backed contract.
- Utility: lineup locations, smoke quality, and detailed team-flash quality require silver event/location detail and are unavailable in the v1 gold-backed contract.
