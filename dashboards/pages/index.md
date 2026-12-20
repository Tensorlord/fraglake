---
title: CS Esports Dashboards
---

```sql duckdb_status
select *
from duckdb_main.health_check
```

# CS Esports Dashboards

## Player Dashboards

- [Risers & Fallers](/risers-fallers) — who is trending up vs down
- [Player Form & Trajectory](/player-form) — single-player form over time
- [Consistency & Floor/Ceiling](/player-consistency) — variance, floor and ceiling
- [Player Economy](/player-economy) — own-buy × opp-buy performance matrix
- [Player vs Opponent](/player-matchup) — opponent & event-tier splits
- [Clutch & Late-Round](/clutch) — clutch win% by situation
- [Role Fingerprint](/player-role-fingerprint) — percentile radar across roles
- [Weapon & Loadout](/player-weapon) — weapon usage and lethality

## Team Dashboards

- [Team Form & Trajectory](/team-form) — round/side/economy form over time
- [Team Economy](/team-economy) — buy distribution, win%-by-buy, ROI
- [Side & Map Pool](/team-map-pool) — map-pool strength and side balance
- [Pistol & Following Rounds](/team-pistol) — pistol win% and conversion
- [Opening Duels](/team-opening) — opening win% and map control
- [Head-to-Head](/team-head-to-head) — two-team matchup comparison
- [Combat & Trade](/team-combat-trade) — trade speed and coordination

## Role Dashboards

- [Combat Round Dashboard](/combat)
- [Player Combat Dashboard](/player-combat)
- [Player Entrying Dashboard](/player-entrying)
- [Player Clutching Dashboard](/player-clutching)
- [Player Opening Dashboard](/player-opening)
- [Player Sniping Dashboard](/player-sniping)
- [Player Trading Dashboard](/player-trading)
- [Player Utility Dashboard](/player-utility)

## DuckDB Connector

<DataTable data={duckdb_status} />
