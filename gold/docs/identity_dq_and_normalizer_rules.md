# Identity DQ Guards + Normalizer Rules — data-grounded findings

Source: Opus distribution investigation 2026-06-12 over live Trino (`main` Delta + the platform Postgres). Every rule below is backed by a query result. Covers BOTH teams and players. Paste these directly into the alias tables, stoplists, and DQ tests.

## Existing infra (already wired through postgres.py — reuse, don't rebuild)
- `platform_pg.identity_resolution.team_aliases` (674 rows: 555 auto_confident + 119 confirmed; `alias_normalized = normalize_alias(alias)`). **The resolver writes this but `_score_team_candidate` (resolver.py:449-492) never READS it for scoring** — wiring confirmed `team_aliases` into team scoring is the single highest-leverage P2.2 change (covers most abbreviations for free).
- `team_identity_overrides` (112 active, keyed `alias_normalized`; consumed postgres.py:192-215, applied resolver.py:110-117).
- `player_identity_overrides` (899 active, keyed `steam_id_64`; postgres.py:147-170, applied resolver.py:174-181).
- HLTV authority: `platform_pg.hltv_metadata_bronze.dim_teams(hltv_team_id, team_name)`, `dim_players(hltv_player_id, nickname)`, rosters `bridge_team_players(hltv_player_id, player_nickname, hltv_team_id, is_active)`.
- Current normalizer (normalization.py:11-16): lowercase, `$`→`s`, strip non-`[a-z0-9]`. Team affixes only: prefix `team`, suffix `esports`/`gaming` (resolver.py:45-46, 784-792). Team confident threshold 0.90 + 0.05 margin.

---

## TEAMS

Baseline: 48,140 stints; 413 confident ids / 647 raw clans; 167 multi-variant ids (generic norm collapses 65, affix +34, **68 still need a rule**). NULL hltv_id 30.6%. Player path is healthier because of steam-id; teams have no stable in-demo id.

### DQ guards (P3.2)
1. **One canonical name per id** — canonical comes from `dim_teams`, so already 1:1; the real artifact is the **rebrand ALLOWLIST** (legit semantically-different raw clans that must NOT be flagged): `13355 Nemesis`(ex-GUN5), `13573 ex-Zero Tenacity`(EX-Z10), `13664 ex-KRÜ`(DESPEDIDOS/c0kistas), `13675 ex-FUT Academy`, `13665 FarmVille`(Straight2Killin), `13624 ELITES`(Zetta Games), `10997 Procyon`(XABI ALONSO), `11581 HOTU`(team_dukefissura), `13719 Chaos`(Chaos Growth Gamming), `13586 ex-GANK`, `13617 ex-RUBY`. Encode `allowlist: dict[hltv_team_id, list[normalized_alias]]`.
2. **alias→id is a function** — only **1 real collision**: normalized `metanoia` → 13634 (METANOIA) and 13726 (METANOIA Wolves). Test: `team_aliases` GROUP BY alias_normalized HAVING count(distinct hltv_team_id)>1 must be empty outside an explicit exception set.
3. **Exactly-2-resolved-teams-per-map** — among maps with any confident team: 5,450 have 2, 61 have 1, 4,832 have 0. Assert =2 where any confirmed/auto_confident team is present; the 61 single-team maps are complement-inference misses (alert, not hard fail).
4. **Bounded NULL/reconstructed rate** — assert confident-status rows have non-null id (true today); track map-level reconstructed-only rate ≤ ~4,832/10,343.
5. **No raw-clan leak** — `team_canonical_name` must equal a `dim_teams.team_name` (all 413 join).

### Normalizer extensions (P2.2)
- **Sponsor/affix stoplist** (`_TEAM_SPONSOR_TOKENS`, stripped as leading/trailing whole tokens): add suffix `esport`,`cs`,`cs2`,`club`; sponsor tokens `1xbet`(10333,10459),`roobet`(8474),`globant`(9996),`pusulabet`(10278),`itemsatis`(13528),`apogee`(12916),`w7m`(11837),`sb`(13551),`esc`(12707,12943),`yb`/`young blud`(12366),`vivo`(6033). DO NOT strip `prodigy` (part-of-name).
- **Abbreviation→full map** (initialisms — load `team_aliases` confirmed rows OR add a dict read by `_score_team_candidate`): `nip→4411`,`lb→13433`,`cw→12646`,`bp→12948`,`mos→13602`,`ctg→13175`,`lp→13304`,`inox→13814`,`lag→11955`,`am→13237`,`ww→12967`,`fut→13286`,`qube→12825`,`tnc→13403`,`donstu→13714`.
- **Typo pairs**: gaiming↔gaimin(11571), loskogutas↔loskogutos(10854), m1kks↔m1xks(12846), nemnemesis↔nemesis(13355), innerircle↔innercircle(13681, Cyrillic homoglyph), chaosgrowthgamming↔chaosgaming(13719), fivestar↔5star(13724).
- **Manual overrides** (`team_identity_overrides`, zero-overlap renames): xabialonso→10997, straight2killin→13665, zettagames→13624, teamdukefissura→11581, c0kistas→13664, despedidos→13664, largadosypelados→13304.

### DON'T-COLLAPSE (over-merge hazards — keep separate)
- Academy vs main (token `academy`/`ac` is load-bearing — never put in affix stoplist): ENCE 4869 vs ENCE Academy 11790; HEROIC 7175 vs HEROIC Academy 13233; FUT 13286 vs ex-FUT Academy 13675; Imperial 9455 vs Imperial Academy 13705.
- Female vs main: **"Team Nova" 9000001 vs "Team Nova fe" 9000002** — ⚠ ALL raw "Team Nova" rows resolved to 9000002 (fe): a MIS-RESOLUTION to fix + guard (indistinguishable after normalize → needs a guard, not a merge).
- Sister/secondary: METANOIA 13634 vs METANOIA Wolves 13726; CYBERSHOKE 12380 vs CYBERSHOKE Prospects 13594; FlyQuest 12774 vs FlyQuest RED 12301.

---

## PLAYERS

Baseline: 103,935 rows; 2,475 confident hltv / 2,506 steam / 4,372 raw names; 1,088 multi-variant (generic collapses 427, **661 need a rule**). NULL hltv_id **1.43%** (steam-id dominant — much healthier than teams).

### DQ guards (P3.2)
1. **steam_id↔hltv_id**: `steam→>1 hltv` = **0** (assert strictly =0, HARD FAIL). `hltv→>1 steam` = **31** legit smurfs/2nd accounts (players with a second account: ids 9000011-9000015, …) → bounded threshold/allowlist, not 0.
2. **alias→id is NOT a function for players (by design)** — **34 normalized nicks map to >1 hltv_id** (different people): nick_a→{9000021,9000022}, nick_b→{9000023,9000024}, nick_c→{9000025,9000026}, a three-way collision nick_d→{9000027,9000028,9000029}, plus about two dozen more reused nicks. **Nick-fuzzy must NEVER merge across steam_ids; only fire disambiguated by team context (resolver.py:651-658).** DQ: assert nick-fuzzy was not selected when 2 expected players share a normalized nick.
3. **Resolved players per map** — modal 10 (9,498 maps); 9→553, 8→144, 11→10, 12→2 (legit subs). Guard: confident distinct hltv players/map between 10 and 12; flag <10 (under-resolution) and >12.
4. **Bounded NULL/needs_review** ≤ ~1.5% (1.43% null + ~1.4% needs_review today).
5. **No raw-string leak** — `player_canonical_name` must equal `dim_players.nickname`, never raw `player_name`.

### Normalizer extensions (P2.2)
- **League/HUD-overlay pre-strip (highest impact — 1,209 rows / 417 names)**: FACEIT overlay decorations as raw name — leading circled numbers (U+2460–24FF, U+3251–32BF) + glyphs ★✓⦻🜲 (U+2605/2713/29BB/1F732). e.g. "⑳ ✓ ★ fixturealias". Add to normalization.py a pre-strip regex removing leading `[①-⓿㉑-㊿★✓⦻\u{1F732}\s★✓⦻]+` before the non-alnum strip.
- **Homoglyph fold** (optional confusable step in normalize_alias): Greek/Cyrillic→Latin, I/l/1, 0/O. Pairs: nick_e↔nIck_e (capital I for l), nick_f↔nick_f with a Greek O, nick_g↔nick_g with a 7 for t, nick_h↔nick_h with Cyrillic letters.
- **Tag-in-nick stoplist** (gate on team context due to collision hazard): `_KS`, `-iwnl-`, `twitch.tv/`, `lft`, `fft`, `freeagent`, trailing `-1`/digits.
- **Manual overrides** (`player_identity_overrides`, keyed steam_id — the mechanism for the 31 smurfs + 427 legit renames): a renamed handle ↔ its old handle (for example nick_i↔old_nick_i), a Latin handle ↔ the same handle typed with Cyrillic lookalikes, a smurf account ↔ its main account…

### DON'T-COLLAPSE (different people, same/near nick)
The 34 collision nicks above. Highest-risk: two active players whose printed nicks differ only in case or punctuation (nick_a ≠ Nick_A), and raw in-game names that are one letter long and shared by two different players. The same printed nick can also belong to two people (several nicks map to two ids in the table above).

---

## Magnitudes
| | Teams | Players |
|---|---|---|
| confident ids / raw strings | 413 / 647 | 2,475 / 4,372 |
| multi-variant ids | 167 | 1,088 |
| collapsed generic / +affix / still-need-rule | 65 / 34 / **68** | 427 / n/a / **661** |
| alias→>1 id collisions | **1** (metanoia) | **34** (reused nicks) |
| id→>1 steam (smurf) / steam→>1 id (must be 0) | n/a | **31 / 0** |
| NULL hltv_id rate | **30.6%** | **1.43%** |
| HUD-overlay-decorated raw names | n/a | **1,209 rows / 417 names** |

## Code integration points
- `normalization.py:11-16` — overlay pre-strip, homoglyph fold, symbol map.
- `resolver.py:45-46,784-792` — team sponsor stoplist / affixes; **make `_score_team_candidate` (449-492) READ confirmed `team_aliases`**.
- `team_identity_overrides` (alias_normalized) / `player_identity_overrides` (steam_id) — manual cases.
- `resolver.py:651-658` team-context nick penalty; `:266-313` duplicate-hltv dedupe — basis for the player collision DQ guard.
