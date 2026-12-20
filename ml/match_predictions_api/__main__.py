"""Start the API (from the ``ml`` directory): ``python -m match_predictions_api``.

The configuration is read from the directory named by ``CS_PLATFORM_CONFIG_DIR`` and validated first (unset,
unreadable or invalid: exit 2, naming the variable or the field), then the two secrets are read from the environment
(``MATCH_PREDICTIONS_API_KEY``, ``HLTV_ML_READER_PASSWORD``; missing or a key shorter than 32 characters: exit 1).
Only then does the server start, on ``0.0.0.0:8000`` inside the container; compose publishes that port on the LAN
address only.
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import Any, Callable, Mapping, Sequence

from .app import create_app
from .config import (CONFIG_DIRECTORY_VARIABLE, ConfigurationError, SecretsError, config_path_from_environment,
                     load_config, secrets_from_environment)
from .published_predictions import PublishedPredictions, connector

EXIT_START_REFUSED = 1
EXIT_INVALID_CONFIGURATION = 2
# The container's own listener; the host-side address and port are compose settings.
LISTEN_HOST = "0.0.0.0"
LISTEN_PORT = 8000


def _serve(app: Any) -> None:
    import uvicorn

    uvicorn.run(app, host=LISTEN_HOST, port=LISTEN_PORT, proxy_headers=False, server_header=False)


def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None,
         serve: Callable[[Any], None] = _serve) -> int:
    parser = argparse.ArgumentParser(prog="match_predictions_api", description="Read-only match predictions API.")
    parser.parse_args(argv)
    environment = os.environ if environ is None else environ
    try:
        path = config_path_from_environment(environment)
        target = load_config(path)
    except ConfigurationError as error:
        print(f"invalid configuration ({CONFIG_DIRECTORY_VARIABLE}): {error}", file=sys.stderr)
        return EXIT_INVALID_CONFIGURATION
    print(f"configuration: {path}")
    try:
        secrets = secrets_from_environment(environment)
    except SecretsError as error:
        print(f"refusing to start: {error}", file=sys.stderr)
        return EXIT_START_REFUSED
    predictions = PublishedPredictions(connector(target, secrets.reader_password.reveal()))
    serve(create_app(secrets, predictions))
    return 0


if __name__ == "__main__":
    sys.exit(main())
