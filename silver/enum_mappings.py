"""
Enum mappings for transforming integer codes to human-readable strings.

This module centralizes all enum-to-string mappings used in the silver layer transformations.
"""

# Team enum mappings (from common.Team)
TEAM_MAP = {
    0: "Unassigned",
    1: "Spectator",
    2: "T",
    3: "CT"
}

# Hit group enum mappings (from events.HitGroup)
HIT_GROUP_MAP = {
    1: "Head",
    2: "Chest",
    3: "Stomach",
    4: "LeftArm",
    5: "RightArm",
    6: "LeftLeg",
    7: "RightLeg",
    8: "Neck",
    10: "Gear"
}

# Equipment class enum mappings (from common.EquipmentClass)
EQUIPMENT_CLASS_MAP = {
    0: "Unknown",
    1: "Pistol",
    2: "SMG",
    3: "Heavy",
    4: "Rifle",
    5: "Equipment",
    6: "Grenade"
}

# Weapon type mappings (from common.EquipmentElement)
# Maps weapon_type (EquipmentElement ID) to human-readable weapon name
WEAPON_TYPE_MAP = {
    # Pistols (Class 1)
    1: "P2000",
    2: "Glock-18",
    3: "P250",
    4: "Desert Eagle",
    5: "Five-SeveN",
    6: "Dual Berettas",
    7: "Tec-9",
    8: "CZ75 Auto",
    9: "USP-S",
    10: "R8 Revolver",

    # SMGs (Class 2)
    101: "MP7",
    102: "MP9",
    103: "PP-Bizon",
    104: "MAC-10",
    105: "UMP-45",
    106: "P90",
    107: "MP5-SD",

    # Heavy Weapons (Class 3)
    201: "Sawed-Off",
    202: "Nova",
    203: "MAG-7",
    204: "XM1014",
    205: "M249",
    206: "Negev",

    # Rifles (Class 4)
    301: "Galil AR",
    302: "FAMAS",
    303: "AK-47",
    304: "M4A4",
    305: "M4A1",
    306: "SSG 08",
    307: "SG 553",
    308: "AUG",
    309: "AWP",
    310: "SCAR-20",
    311: "G3SG1",

    # Equipment (Class 5)
    401: "Zeus x27",
    402: "Kevlar Vest",
    403: "Kevlar + Helmet",
    404: "C4",
    405: "Knife",
    406: "Defuse Kit",
    407: "World",
    408: "Zone Repulsor",
    409: "Shield",
    410: "Heavy Assault Suit",
    411: "Night Vision",
    412: "Health Shot",
    413: "Tactical Awareness Grenade",
    414: "Fists",
    415: "Breach Charge",
    416: "Tablet",
    417: "Axe",
    418: "Hammer",
    419: "Wrench",
    420: "Snowball",
    421: "Bump Mine",

    # Grenades (Class 6)
    501: "Decoy Grenade",
    502: "Molotov",
    503: "Incendiary Grenade",
    504: "Flashbang",
    505: "Smoke Grenade",
    506: "HE Grenade"
}

# Grenade type mappings (derived from common.EquipmentElement and equipment class)
GRENADE_TYPE_MAP = {
    7: "Flash",     # EqFlash
    4: "HE",        # EqHE
    8: "Smoke",     # EqSmoke
    10: "Molotov",  # EqMolotov
    14: "Incendiary", # EqIncendiary
    15: "Decoy"     # EqDecoy
}

# Game phase enum mappings (from common.GamePhase)
GAME_PHASE_MAP = {
    0: "Init",
    1: "Pregame",
    2: "StartGamePhase",
    3: "Preround",
    4: "TeamWin",
    5: "Restart",
    6: "Stalemate",
    7: "GameOver"
}

# Round end reason enum mappings (from events.RoundEndReason)
# Source: github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events/events.go:53-75
ROUND_END_REASON_MAP = {
    0: "StillInProgress",
    1: "TargetBombed",            # Bomb exploded
    2: "VIPEscaped",
    3: "VIPKilled",
    4: "TerroristsEscaped",
    5: "CTStoppedEscape",
    6: "TerroristsStopped",
    7: "BombDefused",
    8: "CTWin",
    9: "TerroristsWin",
    10: "Draw",
    11: "HostagesRescued",
    12: "TargetSaved",            # Time expired, CTs defended (bomb not planted or defused)
    13: "HostagesNotRescued",
    14: "TerroristsNotEscaped",
    15: "VIPNotEscaped",
    16: "GameStart",
    17: "TerroristsSurrender",
    18: "CTSurrender",
    19: "TerroristsPlanted",
    20: "CTsReachedHostage"
}

# Bomb site enum mappings (from events.Bombsite)
# Note: Go parser sends ASCII rune values for bomb sites
BOMB_SITE_MAP = {
    0: "Unknown",    # Unknown site
    65: "A",         # ASCII code for 'A'
    66: "B"          # ASCII code for 'B'
}

# Weapon to grenade type mappings for damage association
WEAPON_TO_GRENADE_TYPE_MAP = {
    "HE Grenade": "HE",
    "Molotov": "Molotov",
    "Incendiary Grenade": "Incendiary",
    "Fire": "Incendiary"
}

# Weapon category mappings by weapon ID (for classification without regex)
# OPTIMIZED: Use ID-based lookup instead of regex matching for 100-1000x performance improvement
WEAPON_CATEGORY_MAP = {
    # Pistols (Class 1)
    1: "Pistol",    # P2000
    2: "Pistol",    # Glock-18
    3: "Pistol",    # P250
    4: "Pistol",    # Desert Eagle
    5: "Pistol",    # Five-SeveN
    6: "Pistol",    # Dual Berettas
    7: "Pistol",    # Tec-9
    8: "Pistol",    # CZ75 Auto
    9: "Pistol",    # USP-S
    10: "Pistol",   # R8 Revolver

    # SMGs (Class 2)
    101: "SMG",     # MP7
    102: "SMG",     # MP9
    103: "SMG",     # PP-Bizon
    104: "SMG",     # MAC-10
    105: "SMG",     # UMP-45
    106: "SMG",     # P90
    107: "SMG",     # MP5-SD

    # Shotguns (Class 3 - Heavy)
    201: "Shotgun", # Sawed-Off
    202: "Shotgun", # Nova
    203: "Shotgun", # MAG-7
    204: "Shotgun", # XM1014

    # Machine Guns (Class 3 - Heavy)
    205: "MachineGun", # M249
    206: "MachineGun", # Negev

    # Rifles (Class 4)
    301: "Rifle",   # Galil AR
    302: "Rifle",   # FAMAS
    303: "Rifle",   # AK-47
    304: "Rifle",   # M4A4
    305: "Rifle",   # M4A1
    306: "Sniper",  # SSG 08
    307: "Rifle",   # SG 553
    308: "Rifle",   # AUG
    309: "Sniper",  # AWP
    310: "Sniper",  # SCAR-20
    311: "Sniper",  # G3SG1

    # Equipment (Class 5)
    401: "Equipment", # Zeus x27
    402: "Equipment", # Kevlar Vest
    403: "Equipment", # Kevlar + Helmet
    404: "Equipment", # C4
    405: "Melee",     # Knife
    406: "Equipment", # Defuse Kit
    407: "Environment", # World
    408: "Equipment", # Zone Repulsor
    409: "Equipment", # Shield
    410: "Equipment", # Heavy Assault Suit
    411: "Equipment", # Night Vision
    412: "Equipment", # Health Shot
    413: "Equipment", # Tactical Awareness Grenade
    414: "Melee",     # Fists
    415: "Equipment", # Breach Charge
    416: "Equipment", # Tablet
    417: "Melee",     # Axe
    418: "Melee",     # Hammer
    419: "Melee",     # Wrench
    420: "Equipment", # Snowball
    421: "Equipment", # Bump Mine

    # Grenades (Class 6)
    501: "Grenade",   # Decoy Grenade
    502: "Grenade",   # Molotov
    503: "Grenade",   # Incendiary Grenade
    504: "Grenade",   # Flashbang
    505: "Grenade",   # Smoke Grenade
    506: "Grenade"    # HE Grenade
}

# Reverse mappings for validation and debugging
REVERSE_TEAM_MAP = {v: k for k, v in TEAM_MAP.items()}
REVERSE_HIT_GROUP_MAP = {v: k for k, v in HIT_GROUP_MAP.items()}
REVERSE_EQUIPMENT_CLASS_MAP = {v: k for k, v in EQUIPMENT_CLASS_MAP.items()}
REVERSE_WEAPON_TYPE_MAP = {v: k for k, v in WEAPON_TYPE_MAP.items()}
REVERSE_GRENADE_TYPE_MAP = {v: k for k, v in GRENADE_TYPE_MAP.items()}
REVERSE_GAME_PHASE_MAP = {v: k for k, v in GAME_PHASE_MAP.items()}
REVERSE_ROUND_END_REASON_MAP = {v: k for k, v in ROUND_END_REASON_MAP.items()}
REVERSE_BOMB_SITE_MAP = {v: k for k, v in BOMB_SITE_MAP.items()}

def validate_enum_mappings():
    """
    Validate that all mappings are bidirectional and contain no conflicts.

    Returns:
        bool: True if all mappings are valid

    Raises:
        ValueError: If any mapping has conflicts
    """
    # Check for duplicate values in forward mappings
    for mapping_name, mapping in [
        ("TEAM_MAP", TEAM_MAP),
        ("HIT_GROUP_MAP", HIT_GROUP_MAP),
        ("EQUIPMENT_CLASS_MAP", EQUIPMENT_CLASS_MAP),
        ("WEAPON_TYPE_MAP", WEAPON_TYPE_MAP),
        ("BOMB_SITE_MAP", BOMB_SITE_MAP)
    ]:
        reverse_counts = {}
        for key, value in mapping.items():
            if value in reverse_counts:
                reverse_counts[value] += 1
            else:
                reverse_counts[value] = 1

        duplicates = {k: v for k, v in reverse_counts.items() if v > 1}
        if duplicates:
            raise ValueError(f"Duplicate values found in {mapping_name}: {duplicates}")

    return True

# Validate mappings on import
validate_enum_mappings()