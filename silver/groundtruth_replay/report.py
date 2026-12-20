"""Gate evaluation, rendering and writing of the replay report."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from .config import ReplayConfig

REPORT_JSON = "groundtruth_replay.json"
REPORT_TEXT = "groundtruth_replay.txt"


class UnsafeOutputLocation(ValueError):
    """The report location could overwrite a source or is not a local directory."""


def percent(part: int, whole: int) -> Optional[float]:
    """Percentage rounded to two decimals, from integer counts (None when nothing was compared)."""

    if whole == 0:
        return None
    return round(100.0 * part / whole, 2)


def _gate(
    name: str, observed: Any, comparator: str, threshold: Any, description: str, applicable: bool = True
) -> Dict[str, Any]:
    if not applicable:
        passed = True
    elif observed is None:
        passed = False
    elif comparator == ">=":
        passed = observed >= threshold
    elif comparator == "<=":
        passed = observed <= threshold
    else:
        raise ValueError(f"unknown comparator {comparator}")
    return {
        "name": name,
        "description": description,
        "observed": observed,
        "comparator": comparator,
        "threshold": threshold,
        "applicable": applicable,
        "passed": bool(passed),
    }


def evaluate_gates(config: ReplayConfig, results: Dict[str, Any]) -> List[Dict[str, Any]]:
    thresholds = config.thresholds
    population = results["population"]
    gate_rule = next(rule for rule in population["rules"] if rule["rule"] == population["gate_rule"])
    all_maps, restore = gate_rule["all_maps"], gate_rule["backup_restore_maps"]
    return [
        _gate(
            "kills_deaths_both_exact_pct",
            percent(all_maps["both_exact"], all_maps["player_maps"]),
            ">=",
            thresholds.both_exact_pct_min,
            "share of player-maps whose kills and deaths both equal the HLTV scoreboard (eligible maps)",
        ),
        _gate(
            "backup_restore_both_exact_pct",
            percent(restore["both_exact"], restore["player_maps"]),
            ">=",
            thresholds.backup_restore_both_exact_pct_min,
            "the same share on maps with a backup-restore burst (not applicable when the data has none)",
            applicable=restore["player_maps"] > 0,
        ),
        _gate(
            "undocumented_tally_mismatch_maps",
            results["round_tally"]["undocumented_mismatch_maps"],
            "<=",
            thresholds.undocumented_tally_mismatch_maps_max,
            "maps whose round tally differs from the server score or (BO1) the HLTV score and are not on the documented list",
        ),
        _gate(
            "empty_round_maps",
            results["empty_rounds"]["empty_round_maps"],
            "<=",
            thresholds.empty_round_maps_max,
            "maps with a round row that has no winner, no end tick and a 0-0 score (rejected maps included)",
        ),
        _gate(
            "prelive_row_maps",
            results["prelive_rows"]["prelive_row_maps"],
            "<=",
            thresholds.prelive_row_maps_max,
            "maps with event rows before the live start (aborted mid-match instances and split-demo later-round attempts excluded)",
        ),
        _gate(
            "partition_out_of_range_maps",
            results["partitions"]["partition_out_of_range_maps"],
            "<=",
            thresholds.partition_out_of_range_maps_max,
            "maps with a map_partition outside 1..5 in a checked silver table",
        ),
        _gate(
            "team_id_outside_match_maps",
            results["identity"]["team_id_outside_match_maps"],
            "<=",
            thresholds.team_id_outside_match_maps_max,
            "maps with a stamped team id that is not a team of the match",
        ),
        _gate(
            "team_id_on_both_sides_maps",
            results["identity"]["team_id_on_both_sides_maps"],
            "<=",
            thresholds.team_id_on_both_sides_maps_max,
            "maps where one team id is stamped on both sides in a round",
        ),
        _gate(
            "multiple_team_ids_per_side_maps",
            results["identity"]["multiple_team_ids_per_side_maps"],
            "<=",
            thresholds.multiple_team_ids_per_side_maps_max,
            "maps where one side carries more than one team id in a round",
        ),
    ]


def canonical_json(document: Dict[str, Any]) -> str:
    return json.dumps(document, sort_keys=True, indent=1, ensure_ascii=True)


def finalize(config: ReplayConfig, results: Dict[str, Any]) -> Dict[str, Any]:
    """Add gates, the overall verdict and a digest of everything above it."""

    document = dict(results)
    document["gates"] = evaluate_gates(config, results)
    document["passed"] = all(gate["passed"] for gate in document["gates"])
    document["digest"] = hashlib.sha256(canonical_json(document).encode("ascii")).hexdigest()
    return document


def _limited(items: List[Any], limit: int) -> str:
    shown = ", ".join("/".join(str(part) for part in item) if isinstance(item, list) else str(item) for item in items[:limit])
    more = len(items) - limit
    return shown + (f" ... (+{more} more)" if more > 0 else "")


def render_text(document: Dict[str, Any], max_listed_maps: int) -> str:
    lines: List[str] = []
    out = lines.append
    meta = document["meta"]
    out("Ground-truth replay (read-only)")
    out(f"silver: {meta['silver_base_uri']} ({meta['silver_format']})")
    out(f"verdict: {'PASS' if document['passed'] else 'FAIL'}   digest: {document['digest']}")
    out("")
    out("Gates")
    for gate in document["gates"]:
        observed = "n/a" if gate["observed"] is None else gate["observed"]
        status = "SKIP" if not gate["applicable"] else ("PASS" if gate["passed"] else "FAIL")
        out(
            f"  [{status}] {gate['name']}: {observed} "
            f"(required {gate['comparator']} {gate['threshold']})  - {gate['description']}"
        )
    population = document["population"]
    out("")
    out(
        f"Kills and deaths vs HLTV scoreboard: {population['eligible_maps']} eligible maps, "
        f"{population['eligible_player_maps']} player-maps, "
        f"{population['backup_restore_eligible_maps']} backup-restore maps; "
        f"{population['map_incomplete_excluded_maps']} map_incomplete maps excluded"
    )
    for rule in population["rules"]:
        a, r = rule["all_maps"], rule["backup_restore_maps"]
        marker = " (gate)" if rule["rule"] == population["gate_rule"] else ""
        out(
            f"  {rule['rule']}{marker}: kills exact {percent(a['k_exact'], a['player_maps'])}%, "
            f"deaths exact {percent(a['d_exact'], a['player_maps'])}%, "
            f"both exact {percent(a['both_exact'], a['player_maps'])}%, "
            f"backup-restore both exact {percent(r['both_exact'], r['player_maps'])}%, "
            f"duel rows {rule['duel_rows']}"
        )
    tally = document["round_tally"]
    out("")
    out(
        f"Round tally: {tally['maps_checked_for_server_score']} maps checked against the server score "
        f"({tally['progression_break_maps']} progression breaks: {tally['progression_round_gap_maps']} with a round gap, "
        f"{tally['progression_score_break_maps']} with a point not following the winner); "
        f"{tally['bo1_maps_compared']} BO1 maps compared with HLTV ({tally['hltv_mismatch_maps']} differ); "
        f"{tally['mismatch_maps']} maps differ in total ({tally['documented_mismatch_maps']} documented, "
        f"{tally['undocumented_mismatch_maps']} not)"
    )
    for item in tally["undocumented"][:max_listed_maps]:
        out(
            f"  {item['match_id']}/{item['map_partition']}: gap {item['round_gap']} score break {item['score_break']} "
            f"HLTV mismatch {item['hltv_mismatch']} server {item['server_score']} "
            f"decided rows {item['decided_rows']} HLTV {item['hltv_score']}"
        )
    if tally["documented_exceptions_now_matching"]:
        out(f"  documented exceptions that now match: {_limited(tally['documented_exceptions_now_matching'], max_listed_maps)}")
    empty = document["empty_rounds"]
    out("")
    out(
        f"Empty round rows: {empty['empty_round_rows']} rows on {empty['empty_round_maps']} maps, rejected maps included "
        f"({empty['empty_round_maps_usable']} usable + {empty['empty_round_maps_rejected']} rejected; "
        f"StillInProgress rows: {empty['still_in_progress_rows']})"
    )
    prelive = document["prelive_rows"]
    out("")
    out(f"Rows before the live start: {prelive['prelive_row_maps']} maps")
    no_live_start = prelive["maps_without_live_start"]
    out(f"  maps without a live start (instances not judged): {len(no_live_start)} {_limited(no_live_start, max_listed_maps)}")
    for table, detail in prelive["tables"].items():
        out(f"  {table}: rows {detail['rows_by_category']}, maps {detail['maps_by_category']}, audit definition {detail['audit_definition']}")
    partitions = document["partitions"]
    out("")
    out(
        f"Partitions outside 1..5: {partitions['partition_out_of_range_maps']} maps "
        f"{partitions['out_of_range_maps_by_table']}; round maps without a matching match_metadata row: "
        f"{partitions['round_maps_without_matching_match_metadata']}"
    )
    identity = document["identity"]
    out("")
    out(
        f"Identity: team id outside match {identity['team_id_outside_match_maps']} maps, on both sides "
        f"{identity['team_id_on_both_sides_maps']}, several ids on a side {identity['multiple_team_ids_per_side_maps']}; "
        f"not judged: {identity['maps_without_match_teams_not_judged']} maps without match teams, "
        f"{identity['maps_with_unstamped_rows_not_judged']} maps with unstamped rows"
    )
    out(f"Input: {meta['input']}")
    return "\n".join(lines) + "\n"


def _local_path(location: str) -> Optional[Path]:
    if "://" in location:
        return None
    return Path(location).resolve()


def check_output_location(output_dir: str, config: ReplayConfig) -> Path:
    """The report goes to a local directory that is not inside the silver source."""

    if "://" in output_dir:
        raise UnsafeOutputLocation(f"report location '{output_dir}' must be a local directory")
    target = Path(output_dir).resolve()
    silver_base = None if config.silver.base_uri is None else _local_path(config.silver.base_uri)
    if silver_base is not None and (target == silver_base or silver_base in target.parents):
        raise UnsafeOutputLocation(f"report location '{output_dir}' is inside the silver source")
    sources = [config.hltv.player_map_performances, config.hltv.matches, config.hltv.steam_identities]
    if config.tally_exceptions_file:
        sources.append(config.tally_exceptions_file)
    for source in sources:
        local = _local_path(source) if source else None
        if local is not None and local.parent == target and local.name in (REPORT_JSON, REPORT_TEXT):
            raise UnsafeOutputLocation(f"report file would overwrite the source '{source}'")
    return target


def write_report(document: Dict[str, Any], config: ReplayConfig, output_dir: str) -> List[Path]:
    target = check_output_location(output_dir, config)
    target.mkdir(parents=True, exist_ok=True)
    json_path, text_path = target / REPORT_JSON, target / REPORT_TEXT
    json_path.write_text(canonical_json(document) + "\n", encoding="ascii")
    text_path.write_text(render_text(document, config.max_listed_maps), encoding="ascii")
    return [json_path, text_path]
