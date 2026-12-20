"""Entry point of the replay: open the read-only session, run every check, build the report."""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional

from .base import prepare_base
from .config import ReplayConfig
from .identity import run_identity
from .population import run_population
from .report import check_output_location, finalize, write_report
from .rounds import load_tally_exceptions, run_empty_rounds, run_partitions, run_prelive, run_tally
from .session import open_session
from .sources import register_sources


def run_replay(
    config: ReplayConfig,
    output_dir: Optional[str] = None,
    env: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    """Run the ground-truth replay and return the finished report document.

    When ``output_dir`` is given the report files are written there after the run; the location is
    validated before anything is read.
    """

    if output_dir is not None:
        check_output_location(output_dir, config)
    exceptions = load_tally_exceptions(config.tally_exceptions_file)
    session = open_session(config, env)
    try:
        register_sources(session, config)
        session.lock()
        input_counts = prepare_base(session)
        results = {
            "meta": {
                "silver_base_uri": session.silver_base_uri,
                "silver_format": config.silver.format,
                "input": input_counts,
            },
            "population": run_population(session),
            "round_tally": run_tally(session, exceptions),
            "empty_rounds": run_empty_rounds(session),
            "prelive_rows": run_prelive(session, config.prelive_check_tables),
            "partitions": run_partitions(session),
            "identity": run_identity(session),
        }
    finally:
        session.close()
    document = finalize(config, results)
    if output_dir is not None:
        write_report(document, config, output_dir)
    return document
