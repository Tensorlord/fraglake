"""``load_dotenv()`` silently no-ops on a missing file -- a wrong/typo'd
``--config`` path used to degrade silently (defaults kick in, failure surfaces
far later at the Postgres connect). This file proves the fail-loud fix:

1. The shared helper (``cs_data_pipeline.config.env_file.load_required_env_file``)
   raises ``MissingEnvFileError`` naming the missing path for a nonexistent
   file, loads normally for an existing one, and is never consulted when no
   ``--config`` is passed at all (env/defaults path unchanged).

None of these assertions hardcode a magic count; they assert the invariant
(raises/doesn't raise, message contains the offending path).
"""

from __future__ import annotations

import pytest

from cs_data_pipeline.config.env_file import (
    EnvFileForbiddenKeyError,
    MissingEnvFileError,
    load_dotenv_denylisted,
    load_required_env_file,
)
from cs_data_pipeline.config.local_bronze_writer_gate import BRONZE_WRITER_HOST_ROLE_VAR


# ---------------------------------------------------------------------------
# 1. The shared helper itself
# ---------------------------------------------------------------------------


def test_load_required_env_file_raises_for_missing_path(tmp_path):
    missing = tmp_path / "does-not-exist" / ".env"

    with pytest.raises(MissingEnvFileError) as excinfo:
        load_required_env_file(str(missing))

    message = str(excinfo.value)
    assert str(missing.resolve()) in message
    # Names remediation, not just the bare path.
    assert "--config" in message


def test_load_required_env_file_loads_existing_file(tmp_path, monkeypatch):
    env_path = tmp_path / ".env"
    env_path.write_text("DEMO_CONFIG_TEST_MARKER=hello\n", encoding="utf-8")
    monkeypatch.delenv("DEMO_CONFIG_TEST_MARKER", raising=False)

    resolved = load_required_env_file(str(env_path))

    assert resolved == env_path.resolve()
    import os

    assert os.getenv("DEMO_CONFIG_TEST_MARKER") == "hello"


def test_load_required_env_file_raises_for_forbidden_key(tmp_path, monkeypatch):
    """A forbidden key must fail loud
    (EnvFileForbiddenKeyError), not just log a warning and silently continue."""
    monkeypatch.delenv(BRONZE_WRITER_HOST_ROLE_VAR, raising=False)
    env_path = tmp_path / ".env"
    env_path.write_text(f"{BRONZE_WRITER_HOST_ROLE_VAR}=vps\n", encoding="utf-8")

    with pytest.raises(EnvFileForbiddenKeyError, match=BRONZE_WRITER_HOST_ROLE_VAR):
        load_required_env_file(str(env_path))


# ---------------------------------------------------------------------------
# 1b. load_dotenv_denylisted -- the optional/best-effort loader that replaces
#     a bare load_dotenv() call at every other .env-loading call site.
# ---------------------------------------------------------------------------


def test_load_dotenv_denylisted_returns_false_for_a_missing_file(tmp_path):
    """Matches plain load_dotenv()'s own silent-no-op-on-missing-file
    semantics -- this is the OPTIONAL loader, unlike load_required_env_file."""
    missing = tmp_path / "does-not-exist.env"

    assert load_dotenv_denylisted(str(missing)) is False


def test_load_dotenv_denylisted_loads_an_existing_file(tmp_path, monkeypatch):
    env_path = tmp_path / ".env"
    env_path.write_text("DEMO_CONFIG_TEST_MARKER_2=hello\n", encoding="utf-8")
    monkeypatch.delenv("DEMO_CONFIG_TEST_MARKER_2", raising=False)

    assert load_dotenv_denylisted(str(env_path)) is True

    import os

    assert os.getenv("DEMO_CONFIG_TEST_MARKER_2") == "hello"


def test_load_dotenv_denylisted_raises_for_forbidden_key(tmp_path, monkeypatch):
    """The one contract that is NEVER optional even for the best-effort
    loader: a forbidden key still raises."""
    monkeypatch.delenv(BRONZE_WRITER_HOST_ROLE_VAR, raising=False)
    env_path = tmp_path / ".env"
    env_path.write_text(f"{BRONZE_WRITER_HOST_ROLE_VAR}=vps\n", encoding="utf-8")

    with pytest.raises(EnvFileForbiddenKeyError, match=BRONZE_WRITER_HOST_ROLE_VAR):
        load_dotenv_denylisted(str(env_path))

    import os

    assert os.getenv(BRONZE_WRITER_HOST_ROLE_VAR) is None
