"""Command line: python -m silver.groundtruth_replay --config <yaml> --output-dir <dir>."""

from __future__ import annotations

import argparse
import sys

from cs_platform_common.lake_access import LakeConnectionError, LakeSettingsError

from .config import ConfigError, load_config
from .report import UnsafeOutputLocation, render_text
from .rounds import ExceptionFileError
from .runner import run_replay
from .session import WriteRefused
from .sources import SourceSchemaError

EXIT_PASSED = 0
EXIT_GATE_FAILED = 1
EXIT_ERROR = 2


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Read-only ground-truth replay of silver against HLTV.")
    parser.add_argument("--config", required=True, help="path of the replay YAML configuration")
    parser.add_argument("--output-dir", required=True, help="local directory for the report files")
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        document = run_replay(config, args.output_dir)
    except (
        ConfigError,
        UnsafeOutputLocation,
        ExceptionFileError,
        SourceSchemaError,
        WriteRefused,
        LakeSettingsError,
        LakeConnectionError,
    ) as error:
        print(f"groundtruth_replay: {error}", file=sys.stderr)
        return EXIT_ERROR
    sys.stdout.write(render_text(document, config.max_listed_maps))
    return EXIT_PASSED if document["passed"] else EXIT_GATE_FAILED


if __name__ == "__main__":
    sys.exit(main())
