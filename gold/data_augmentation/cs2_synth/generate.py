from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Mapping

from . import __version__
from .config import (
    IDENTITY_MODES,
    OUTPUT_FORMATS,
    ConfigError,
    load_config,
    merge_cli_overrides,
)
from .dataset_validation import validate_dataset_records
from .soft_rules import build_soft_rule_report
from .detail_validation import validate_detail_round_facts
from .event_validation import validate_event_tables
from .generation import (
    generate_core_round_facts,
    generate_detail_round_facts,
    generate_event_tables,
    generate_match_skeletons,
    generate_summary_tables,
)
from .schema import EXPECTED_GOLD_TABLES
from .validation import validate_core_round_facts
from .writers import write_json_artifact, write_table_records


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cs2_synth.generate",
        description="Generate synthetic CS2 gold table datasets.",
    )
    parser.add_argument("--config", help="Optional JSON/YAML synthetic generator config.")
    parser.add_argument(
        "--profile",
        dest="profile_path",
        default=None,
        help="Optional profile JSON artifact from python -m cs2_synth.profile.",
    )
    parser.add_argument("--catalog", default=None, help="Catalog label recorded in the artifacts.")
    parser.add_argument("--schema", dest="schema_name", default=None, help="Gold schema name.")
    parser.add_argument("--matches", type=int, default=None, help="Synthetic match count.")
    parser.add_argument("--seed", type=int, default=None, help="Deterministic run seed.")
    parser.add_argument(
        "--identity-mode",
        choices=IDENTITY_MODES,
        default=None,
        help="Synthetic identity strategy.",
    )
    parser.add_argument("--out", default=None, help="Output directory.")
    parser.add_argument(
        "--format",
        dest="output_format",
        choices=OUTPUT_FORMATS,
        default=None,
        help="Output dataset format.",
    )
    parser.add_argument(
        "--report-only",
        action="store_true",
        default=None,
        help="Write reports but exit zero for hard-rule validation failures.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = merge_cli_overrides(
            load_config(args.config),
            catalog=args.catalog,
            schema=args.schema_name,
            matches=args.matches,
            seed=args.seed,
            identity_mode=args.identity_mode,
            out=args.out,
            output_format=args.output_format,
            profile_path=args.profile_path,
            report_only=args.report_only,
        )
        profile = load_profile(config.profile_path)
    except ConfigError as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")

    skeletons = generate_match_skeletons(config, profile=profile)
    core_facts = generate_core_round_facts(skeletons, config=config, profile=profile)
    validate_core_round_facts(core_facts, skeletons)
    event_facts = generate_event_tables(skeletons, core_facts, config=config, profile=profile)
    validate_event_tables(event_facts, core_facts, skeletons)
    detail_facts = generate_detail_round_facts(core_facts, config=config, profile=profile)
    validate_detail_round_facts(detail_facts, core_facts)
    summary_facts = generate_summary_tables(
        core_facts,
        event_facts=event_facts,
        detail_facts=detail_facts,
    )

    table_records = {}
    for facts in (core_facts, event_facts, detail_facts, summary_facts):
        table_records.update(facts.to_table_records())
    validate_expected_output_tables(table_records)

    report = validate_dataset_records(table_records, profile=profile, config=config)
    soft_rule_report = dict(report.soft_rule_report or build_soft_rule_report(
        table_records,
        profile=profile,
        config=config,
    ))
    written = write_table_records(
        config.out,
        table_records,
        output_format=config.output_format,
    )
    write_json_artifact(config.out / "validation_report.json", report.to_dict())
    write_json_artifact(config.out / "soft_rule_report.json", soft_rule_report)
    write_json_artifact(
        config.out / "manifest.json",
        build_manifest(
            config=config,
            profile=profile,
            table_records=table_records,
            written=written,
            validation_report=report.to_dict(),
            soft_rule_report=soft_rule_report,
        ),
    )
    write_json_artifact(config.out / "profile.json", profile)

    print("cs2_synth.generate")
    print(f"catalog={config.catalog}")
    print(f"schema={config.schema}")
    print(f"matches={config.matches}")
    print(f"seed={config.seed}")
    print(f"identity_mode={config.identity_mode}")
    print(f"out={config.out}")
    print(f"format={config.output_format}")
    print(f"validation_status={report.status}")
    print(f"hard_rule_failures={len(report.hard_failures)}")
    print(f"soft_rule_status={soft_rule_report['status']}")
    print(f"soft_rule_metrics={len(soft_rule_report['metrics'])}")
    if not report.passed and not config.report_only:
        return 1
    if soft_rule_report["status"] == "failed":
        return 1
    return 0


# Version 1 of `cs2_synth.profile` is the built-in prior profile: identity
# priors only, no measured column metrics, and no `sql_type`. Version 2
# (`profile.PROFILE_ARTIFACT_VERSION`) is measured from the lake. The
# generator only echoes `version` into the manifest and branches on neither.
DEFAULT_PROFILE_VERSION = 1


def default_profile() -> dict[str, Any]:
    return {
        "artifact_type": "cs2_synth.profile",
        "version": DEFAULT_PROFILE_VERSION,
        "source": "default_synthetic_priors",
        "identity_priors": {
            "teams": [
                {
                    "team_id": 101,
                    "team_name": "Default Alpha",
                    "weight": 1.0,
                    "players": [
                        {
                            "player_id": 1001 + index,
                            "player_name": f"Default Alpha {index + 1}",
                            "weight": 1.0,
                        }
                        for index in range(5)
                    ],
                },
                {
                    "team_id": 202,
                    "team_name": "Default Bravo",
                    "weight": 1.0,
                    "players": [
                        {
                            "player_id": 2001 + index,
                            "player_name": f"Default Bravo {index + 1}",
                            "weight": 1.0,
                        }
                        for index in range(5)
                    ],
                },
            ]
        },
        "tables": {},
    }


def load_profile(path: str | Path | None) -> dict[str, Any]:
    if path is None:
        return default_profile()

    profile_path = Path(path)
    if not profile_path.exists():
        raise ConfigError(f"Profile path does not exist: {profile_path}")
    if profile_path.suffix.lower() != ".json":
        raise ConfigError("Profile artifacts must be JSON files.")

    with profile_path.open("r", encoding="utf-8-sig") as handle:
        try:
            raw = json.load(handle)
        except json.JSONDecodeError as exc:
            raise ConfigError(f"Invalid profile JSON: {exc}") from exc
    if not isinstance(raw, Mapping):
        raise ConfigError("Profile artifact must be a mapping/object.")

    return dict(raw)


def validate_expected_output_tables(
    table_records: Mapping[str, list[Mapping[str, Any]]],
) -> None:
    observed = set(table_records)
    expected = set(EXPECTED_GOLD_TABLES)
    missing = sorted(expected - observed)
    extra = sorted(observed - expected)
    errors = []
    if missing:
        errors.append("missing expected table(s): " + ", ".join(missing))
    if extra:
        errors.append("unexpected table(s): " + ", ".join(extra))
    if errors:
        raise ConfigError("Generated table coverage is invalid: " + "; ".join(errors))


def build_manifest(
    *,
    config,
    profile: Mapping[str, Any],
    table_records: Mapping[str, list[Mapping[str, Any]]],
    written: Mapping[str, str],
    validation_report: Mapping[str, Any],
    soft_rule_report: Mapping[str, Any],
) -> dict[str, Any]:
    config_payload = config.to_dict()
    row_counts = {
        table: len(table_records.get(table, [])) for table in EXPECTED_GOLD_TABLES
    }
    return {
        "artifact_type": "cs2_synth.manifest",
        "version": 1,
        "package": {
            "name": "cs2_synth",
            "version": __version__,
        },
        "config": config_payload,
        "catalog": config.catalog,
        "schema": config.schema,
        "matches": config.matches,
        "seed": config.seed,
        "identity_mode": config.identity_mode,
        "profile_source": profile_source(profile, config.profile_path),
        "output_format": config.output_format,
        "format": config.output_format,
        "expected_tables": list(EXPECTED_GOLD_TABLES),
        "generated_table_row_counts": row_counts,
        "soft_rules": config_payload["soft_rules"],
        "rare_cases": config_payload["rare_cases"],
        "validation": {
            "status": validation_report.get("status"),
            "hard_rule_failures": len(validation_report.get("hard_rule_failures", ())),
            "report_only": config.report_only,
        },
        "soft_rule_report": {
            "status": soft_rule_report.get("status"),
            "fail_on_drift": config.soft_rules.fail_on_drift,
            "metric_count": len(soft_rule_report.get("metrics", ())),
        },
        "artifacts": {
            "manifest": "manifest.json",
            "profile": "profile.json",
            "validation_report": "validation_report.json",
            "soft_rule_report": "soft_rule_report.json",
        },
        "tables": {
            table: {
                "path": Path(written[table]).name,
                "rows": row_counts[table],
                "format": config.output_format,
            }
            for table in EXPECTED_GOLD_TABLES
        },
    }


def profile_source(
    profile: Mapping[str, Any],
    profile_path: str | Path | None,
) -> dict[str, Any]:
    source = profile.get("source")
    if profile_path:
        return {
            "type": "file",
            "path": str(profile_path),
            "source": source,
            "artifact_type": profile.get("artifact_type"),
            "version": profile.get("version"),
        }
    return {
        "type": "default",
        "source": source or "default_synthetic_priors",
        "artifact_type": profile.get("artifact_type"),
        "version": profile.get("version"),
    }


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
