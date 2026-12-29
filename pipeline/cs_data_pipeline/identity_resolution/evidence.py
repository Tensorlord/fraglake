"""Shared observed-identity evidence helpers."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Iterable, Optional

from .normalization import _python_class_body, _re2_class_body


DOMINANT_CLAN_MIN_ROWS = 20
DOMINANT_CLAN_MIN_SHARE = 0.80
DOMINANT_CLAN_MIN_RATIO_TO_SECOND = 5.0
DOMINANT_CLAN_MIN_ROUND_NUM = 1

# --- Clan name rule (single source for Python and SQL) -----------------------
# Outer whitespace is removed, every inner run of whitespace becomes one space,
# then the name is lowercased.

# The characters str.isspace() accepts, as inclusive code-point ranges. RE2's \s
# and DuckDB's trim() cover only parts of this set, so both sides spell it out.
_CLAN_WHITESPACE_RANGES = (
    (0x09, 0x0D),
    (0x1C, 0x20),
    (0x85, 0x85),
    (0xA0, 0xA0),
    (0x1680, 0x1680),
    (0x2000, 0x200A),
    (0x2028, 0x2029),
    (0x202F, 0x202F),
    (0x205F, 0x205F),
    (0x3000, 0x3000),
)
_CLAN_WHITESPACE_RUN_RE = re.compile(
    "[" + _python_class_body(_CLAN_WHITESPACE_RANGES) + "]+"
)
# DuckDB's lower() maps one code point to one code point. Python does the same by
# lowercasing one character at a time (no final sigma by context) with this map.
_SIMPLE_LOWERCASE_EXCEPTIONS = str.maketrans({"\u0130": "i"})
# Texts a missing clan turns into on its way through other tools.
_CLAN_PLACEHOLDER_KEYS = ("nan", "none", "<na>", "null")


@dataclass(frozen=True)
class EventRoleIdentitySource:
    table_name: str
    source_role: str
    steam_id_column: str
    player_name_column: str
    clan_name_column: str


EVENT_ROLE_IDENTITY_SOURCES = (
    EventRoleIdentitySource(
        "bomb_events",
        "player",
        "player_steam_id",
        "player_name",
        "player_clan_name",
    ),
    EventRoleIdentitySource(
        "damage_events",
        "attacker",
        "attacker_steam_id",
        "attacker_name",
        "attacker_clan_name",
    ),
    EventRoleIdentitySource(
        "damage_events",
        "victim",
        "victim_steam_id",
        "victim_name",
        "victim_clan_name",
    ),
    EventRoleIdentitySource(
        "economy_events",
        "player",
        "player_steam_id",
        "player_name",
        "player_clan_name",
    ),
    EventRoleIdentitySource(
        "flash_events",
        "flasher",
        "flasher_steam_id",
        "flasher_name",
        "flasher_clan_name",
    ),
    EventRoleIdentitySource(
        "flash_events",
        "flashed",
        "flashed_steam_id",
        "flashed_name",
        "flashed_clan_name",
    ),
    EventRoleIdentitySource(
        "grenade_events",
        "thrower",
        "thrower_steam_id",
        "thrower_name",
        "thrower_clan_name",
    ),
    EventRoleIdentitySource(
        "kill_events",
        "killer",
        "killer_steam_id",
        "killer_name",
        "killer_clan_name",
    ),
    EventRoleIdentitySource(
        "kill_events",
        "victim",
        "victim_steam_id",
        "victim_name",
        "victim_clan_name",
    ),
    EventRoleIdentitySource(
        "weapon_fire_events",
        "shooter",
        "shooter_steam_id",
        "shooter_name",
        "shooter_clan_name",
    ),
)


def event_role_source_table_names() -> tuple[str, ...]:
    """Return unique event-role table names in deterministic order."""

    table_names: list[str] = []
    for source in EVENT_ROLE_IDENTITY_SOURCES:
        if source.table_name not in table_names:
            table_names.append(source.table_name)
    return tuple(table_names)


def normalize_clan_evidence_key(value: object) -> str:
    """Normalize a clan alias only enough for dominant-clan grouping."""

    if value is None:
        return ""
    collapsed = _CLAN_WHITESPACE_RUN_RE.sub(" ", str(value)).strip(" ")
    key = "".join(ch.lower() for ch in collapsed.translate(_SIMPLE_LOWERCASE_EXCEPTIONS))
    return "" if key in _CLAN_PLACEHOLDER_KEYS else key


def normalize_clan_name_sql(column_sql: str) -> str:
    """DuckDB expression that applies the clan name rule and nothing else.

    NULL stays NULL and placeholder words such as "none" stay ordinary names.
    """
    whitespace_run = "[" + _re2_class_body(_CLAN_WHITESPACE_RANGES) + "]+"
    collapsed = (
        f"regexp_replace(CAST({column_sql} AS VARCHAR), '{whitespace_run}', ' ', 'g')"
    )
    return f"lower(trim({collapsed}, ' '))"


def normalize_clan_evidence_key_sql(column_sql: str) -> str:
    """DuckDB expression equal to ``normalize_clan_evidence_key(<column_sql>)``.

    NULL and placeholder words give the empty key, as in Python.
    """
    key = normalize_clan_name_sql(column_sql)
    placeholders = ", ".join(f"'{word}'" for word in _CLAN_PLACEHOLDER_KEYS)
    return f"CASE WHEN {key} IN ({placeholders}) THEN '' ELSE COALESCE({key}, '') END"


def select_dominant_clan_name(
    clan_names: Iterable[object],
    *,
    min_rows: int = DOMINANT_CLAN_MIN_ROWS,
    min_share: float = DOMINANT_CLAN_MIN_SHARE,
    min_ratio_to_second: float = DOMINANT_CLAN_MIN_RATIO_TO_SECOND,
) -> Optional[str]:
    """Return the accepted dominant clan alias, or None when evidence is weak."""

    evidence = dominant_clan_evidence(
        clan_names,
        min_rows=min_rows,
        min_share=min_share,
        min_ratio_to_second=min_ratio_to_second,
    )
    selected = evidence.get("selected_clan") if evidence.get("accepted") else None
    return str(selected) if selected else None


def dominant_clan_evidence(
    clan_names: Iterable[object],
    *,
    source_tables: Iterable[str] = (),
    min_rows: int = DOMINANT_CLAN_MIN_ROWS,
    min_share: float = DOMINANT_CLAN_MIN_SHARE,
    min_ratio_to_second: float = DOMINANT_CLAN_MIN_RATIO_TO_SECOND,
) -> dict[str, object]:
    """Return auditable dominant-clan evidence for a player-map observation."""

    normalized_counts: Counter[str] = Counter()
    raw_counts_by_normalized: dict[str, Counter[str]] = defaultdict(Counter)
    for value in clan_names:
        normalized = normalize_clan_evidence_key(value)
        if not normalized:
            continue
        raw_value = str(value).strip()
        normalized_counts[normalized] += 1
        raw_counts_by_normalized[normalized][raw_value] += 1

    total_rows = sum(normalized_counts.values())
    if not total_rows:
        return {
            "accepted": False,
            "selected_clan": None,
            "selected_clan_normalized": None,
            "total_count": 0,
            "top_count": 0,
            "second_count": None,
            "top_share": 0.0,
            "source_tables": tuple(sorted(set(source_tables))),
            "thresholds": _dominant_clan_thresholds(
                min_rows,
                min_share,
                min_ratio_to_second,
            ),
        }

    ranked = sorted(normalized_counts.items(), key=lambda item: (-item[1], item[0]))
    top_normalized, top_count = ranked[0]
    second_count = ranked[1][1] if len(ranked) > 1 else None
    top_share = top_count / total_rows
    raw_counts = raw_counts_by_normalized[top_normalized]
    selected_clan = sorted(raw_counts.items(), key=lambda item: (-item[1], item[0]))[0][0]
    accepted = (
        top_count >= min_rows
        and top_share >= min_share
        and (
            second_count is None
            or top_count >= min_ratio_to_second * second_count
        )
    )

    return {
        "accepted": accepted,
        "selected_clan": selected_clan if accepted else None,
        "selected_clan_normalized": top_normalized if accepted else None,
        "top_clan": selected_clan,
        "top_clan_normalized": top_normalized,
        "total_count": total_rows,
        "top_count": top_count,
        "second_count": second_count,
        "top_share": round(top_share, 6),
        "source_tables": tuple(sorted(set(source_tables))),
        "thresholds": _dominant_clan_thresholds(
            min_rows,
            min_share,
            min_ratio_to_second,
        ),
    }


def _dominant_clan_thresholds(
    min_rows: int,
    min_share: float,
    min_ratio_to_second: float,
) -> dict[str, object]:
    return {
        "min_rows": min_rows,
        "min_share": min_share,
        "min_ratio_to_second": min_ratio_to_second,
        "min_round_num_exclusive": DOMINANT_CLAN_MIN_ROUND_NUM,
    }
