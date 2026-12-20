"""Unit tests for the local-bronze-writer kill switch.

The gate must default to "writes enabled" and only raise once a human
explicitly disables it via the env var / Airflow Variable named
``DEMO_BRONZE_LOCAL_WRITES_ENABLED``; with the flag off, only the host whose
role is ``bronze-writer`` keeps writing.
"""

from __future__ import annotations

import pytest

from cs_data_pipeline.config.env_file import (
    EnvFileForbiddenKeyError,
    load_required_env_file,
)
from cs_data_pipeline.config.local_bronze_writer_gate import (
    BRONZE_WRITER_HOST_ROLE_VAR,
    GOVERNED_BRONZE_TABLES,
    HOST_ROLE_FILE_PATH,
    LOCAL_BRONZE_WRITES_ENABLED_VAR,
    BRONZE_WRITER_HOST_ROLE,
    LocalBronzeWriteDisabledError,
    assert_local_bronze_writes_enabled,
)
from cs_data_pipeline.config.runtime import clear_runtime_config_cache

# The host-role value from the spec ("Host role": /etc/cs-platform/host-role
# contains `bronze-writer`), written down independently of the module.
SPEC_BRONZE_WRITER_ROLE = "bronze-writer"


@pytest.fixture(autouse=True)
def _clear_cache():
    clear_runtime_config_cache()
    yield
    clear_runtime_config_cache()


@pytest.fixture(autouse=True)
def _no_real_host_role_file(monkeypatch, tmp_path):
    """Point HOST_ROLE_FILE_PATH at a tmp path that does not exist by default
    for every test in this module, so a real /etc/cs-platform/host-role file
    on the machine running the suite (there should never be one in CI/dev,
    but be defensive) cannot leak into a test's result."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", tmp_path / "host-role")


def test_default_is_enabled_no_env_var_set(monkeypatch):
    monkeypatch.delenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, raising=False)

    # Must not raise -- this is the current, unmodified production behavior.
    assert_local_bronze_writes_enabled("fact_demo_download_status")


@pytest.mark.parametrize("truthy_value", ["true", "1", "yes", "on", "True"])
def test_explicit_true_stays_enabled(monkeypatch, truthy_value):
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, truthy_value)

    assert_local_bronze_writes_enabled("fact_demo_processing_ops")


@pytest.mark.parametrize("falsy_value", ["false", "0", "no", "off", "False"])
def test_explicit_false_raises(monkeypatch, falsy_value):
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, falsy_value)

    with pytest.raises(LocalBronzeWriteDisabledError, match="fact_demo_availability"):
        assert_local_bronze_writes_enabled("fact_demo_availability")


def test_host_role_constants_are_the_spec_values():
    # Imported before the autouse fixture patches the module attribute.
    assert HOST_ROLE_FILE_PATH.as_posix() == "/etc/cs-platform/host-role"
    assert BRONZE_WRITER_HOST_ROLE == SPEC_BRONZE_WRITER_ROLE


def test_error_message_names_the_marker_file_and_role_value(monkeypatch):
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    with pytest.raises(LocalBronzeWriteDisabledError) as excinfo:
        assert_local_bronze_writes_enabled("fact_demo_download_status")

    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    assert str(gate_module.HOST_ROLE_FILE_PATH) in str(excinfo.value)
    assert repr(SPEC_BRONZE_WRITER_ROLE) in str(excinfo.value)


def test_unknown_table_name_raises_value_error_even_when_writes_enabled(monkeypatch):
    """table_name must be validated against
    GOVERNED_BRONZE_TABLES so a typo'd call site (e.g. a plural/misspelled
    table name) is caught immediately, regardless of the cutover flag's
    state -- this is a caller-contract bug, not a cutover decision."""
    monkeypatch.delenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, raising=False)

    with pytest.raises(ValueError, match="fact_demo_downloads_status"):
        assert_local_bronze_writes_enabled("fact_demo_downloads_status")


def test_unknown_table_name_raises_value_error_when_writes_disabled(monkeypatch):
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    with pytest.raises(ValueError, match="not a governed bronze table"):
        assert_local_bronze_writes_enabled("some_other_table")


@pytest.mark.parametrize("governed_table", GOVERNED_BRONZE_TABLES)
def test_every_governed_table_name_is_accepted(monkeypatch, governed_table):
    monkeypatch.delenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, raising=False)

    # Must not raise for any of the three real governed names.
    assert_local_bronze_writes_enabled(governed_table)


# --- The host role comes from the marker file only ------
#
# The role is host identity, so nothing that travels with the code or a .env
# file may grant it. The Airflow Variable channel is gone:
# Airflow 3.0.2 blocks the metadata database inside a task.


def _set_host_role_via_file(path, value):
    path.write_text(value, encoding="utf-8")


def test_hazard_reproduction_deploy_shaped_config_on_unidentified_host(monkeypatch):
    """NEGATIVE CONTROL for the local bronze writer gate.

    Reproduces "the same repo + .env" deployed to a host with the kill-switch
    flag already flipped false and NO host-specific signal provisioned
    anywhere. Must still
    raise -- fail-loud is correct when the host cannot be positively
    identified.
    """
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")
    monkeypatch.delenv(BRONZE_WRITER_HOST_ROLE_VAR, raising=False)

    with pytest.raises(LocalBronzeWriteDisabledError, match="fact_demo_processing_ops"):
        assert_local_bronze_writes_enabled("fact_demo_processing_ops")


def test_bronze_writer_role_keeps_writing_when_flag_is_false_via_marker_file(monkeypatch, tmp_path):
    """A process whose HOST_ROLE_FILE_PATH marker
    file (provisioned outside the repo, never staged by .env sync) says
    'bronze-writer' keeps writing even though the kill-switch flag is false."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    role_file = tmp_path / "host-role"
    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", role_file)
    _set_host_role_via_file(role_file, SPEC_BRONZE_WRITER_ROLE)
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    # Must not raise -- this IS the sole-writer host.
    assert_local_bronze_writes_enabled("fact_demo_processing_ops")


def test_marker_file_role_is_trimmed_and_case_insensitive(monkeypatch, tmp_path):
    """The file written by the host's configuration ends with a newline."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    role_file = tmp_path / "host-role"
    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", role_file)
    _set_host_role_via_file(role_file, " Bronze-Writer\n")
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    assert_local_bronze_writes_enabled("fact_demo_availability")


# "vps" is the retired role value (spec "Host role": renamed to bronze-writer).
NON_WRITER_ROLE_VALUES = ["local", "LOCAL", "vps", "bronze", "bronze-writers", "bronze_writer", " ", "unknown"]


@pytest.mark.parametrize("host_role_value", NON_WRITER_ROLE_VALUES)
def test_other_host_role_still_raises_when_flag_is_false_via_marker_file(monkeypatch, tmp_path, host_role_value):
    """Any value other than exactly 'bronze-writer' (case-insensitive,
    trimmed) is treated as NOT verified to be the bronze writer and falls
    through to the
    fail-loud kill-switch -- this must never silently pass."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    role_file = tmp_path / "host-role"
    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", role_file)
    _set_host_role_via_file(role_file, host_role_value)
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    with pytest.raises(LocalBronzeWriteDisabledError, match="fact_demo_download_status"):
        assert_local_bronze_writes_enabled("fact_demo_download_status")


def test_host_role_is_irrelevant_while_flag_stays_enabled(monkeypatch, tmp_path):
    """Merging the host-role check must not change today's behavior: while
    the cutover flag is unset/true (today, on every host), the host role is
    never even consulted -- both hosts keep writing exactly as before."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", tmp_path / "does-not-exist")
    monkeypatch.delenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, raising=False)
    monkeypatch.delenv(BRONZE_WRITER_HOST_ROLE_VAR, raising=False)

    assert_local_bronze_writes_enabled("fact_demo_availability")


def test_error_message_does_not_send_the_operator_to_an_airflow_variable(monkeypatch):
    """Setting a host-role Variable does nothing, so the refusal must
    not name it; the marker file is the only remedy."""
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    with pytest.raises(LocalBronzeWriteDisabledError) as excinfo:
        assert_local_bronze_writes_enabled("fact_demo_download_status")

    assert BRONZE_WRITER_HOST_ROLE_VAR not in str(excinfo.value)


# --- Vector (a): a shared .env must not grant write
#     authority on a local host, even if it names the exact env var ---------


def test_shared_env_var_no_longer_read_at_all(monkeypatch, tmp_path):
    """Even if CS_BRONZE_WRITER_HOST_ROLE somehow ends up in os.environ (a
    shared .env loaded with load_dotenv() directly, bypassing this repo's
    own loader; or a stray `export` in a shell profile), the gate must not
    read it -- proving the fix is "stop reading the environment", not merely
    "warn against .env"."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", tmp_path / "does-not-exist")
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")
    monkeypatch.setenv(BRONZE_WRITER_HOST_ROLE_VAR, SPEC_BRONZE_WRITER_ROLE)

    # MUST still raise: env var alone can no longer grant the bronze-writer role.
    with pytest.raises(LocalBronzeWriteDisabledError):
        assert_local_bronze_writes_enabled("fact_demo_processing_ops")


def test_load_required_env_file_raises_for_host_role_key_even_with_override(monkeypatch, tmp_path):
    """MAJOR-1 vector (a)/(b), reproduced end to end through the real loader:
    a .env file setting CS_BRONZE_WRITER_HOST_ROLE=bronze-writer must not land in
    os.environ at all, regardless of `override` -- round 3 MINOR-D makes
    this a hard raise (EnvFileForbiddenKeyError) instead of a
    logger.warning + silent continue, so the whole file's load is refused,
    not just the one key.

    NOTE on cleanup: even though the load raises before anything is applied,
    delenv() first so a leaked value from a prior failing test can't mask a
    regression here.
    """
    import os

    monkeypatch.delenv(BRONZE_WRITER_HOST_ROLE_VAR, raising=False)
    monkeypatch.delenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, raising=False)
    env_path = tmp_path / ".env"
    env_path.write_text(
        f"{BRONZE_WRITER_HOST_ROLE_VAR}={SPEC_BRONZE_WRITER_ROLE}\n{LOCAL_BRONZE_WRITES_ENABLED_VAR}=false\n",
        encoding="utf-8",
    )

    with pytest.raises(EnvFileForbiddenKeyError, match=BRONZE_WRITER_HOST_ROLE_VAR):
        load_required_env_file(str(env_path), override=True)

    assert os.getenv(BRONZE_WRITER_HOST_ROLE_VAR) is None
    # Fail loud means fail BEFORE applying anything from this file -- not
    # even the unrelated, otherwise-fine LOCAL_BRONZE_WRITES_ENABLED_VAR
    # line should have been written.
    assert os.getenv(LOCAL_BRONZE_WRITES_ENABLED_VAR) is None


def test_load_required_env_file_raises_for_airflow_var_prefixed_host_role_key(monkeypatch, tmp_path):
    """The AIRFLOW_VAR_-prefixed form of the key
    -- the exact channel a round-2 review proved could grant/clobber write
    authority via Airflow's EnvironmentVariablesBackend -- must be refused
    by this loader exactly like the bare key."""
    import os

    prefixed_key = f"AIRFLOW_VAR_{BRONZE_WRITER_HOST_ROLE_VAR.upper()}"
    monkeypatch.delenv(prefixed_key, raising=False)
    env_path = tmp_path / ".env"
    env_path.write_text(f"{prefixed_key}={SPEC_BRONZE_WRITER_ROLE}\n", encoding="utf-8")

    with pytest.raises(EnvFileForbiddenKeyError, match=prefixed_key):
        load_required_env_file(str(env_path), override=True)

    assert os.getenv(prefixed_key) is None


def test_load_required_env_file_does_not_clobber_a_real_env_value_for_host_role(monkeypatch, tmp_path):
    """MAJOR-1 vector (b) reproduced: on a real host, systemd's
    Environment= could already have CS_BRONZE_WRITER_HOST_ROLE set in
    os.environ before this loader ever runs. A .env saying 'local' must not
    be able to clobber that value -- the loader raises instead of applying
    anything from the file."""
    monkeypatch.setenv(BRONZE_WRITER_HOST_ROLE_VAR, SPEC_BRONZE_WRITER_ROLE)
    env_path = tmp_path / ".env"
    env_path.write_text(f"{BRONZE_WRITER_HOST_ROLE_VAR}=local\n", encoding="utf-8")

    with pytest.raises(EnvFileForbiddenKeyError):
        load_required_env_file(str(env_path), override=True)

    import os

    assert os.getenv(BRONZE_WRITER_HOST_ROLE_VAR) == SPEC_BRONZE_WRITER_ROLE


def test_load_required_env_file_still_loads_other_keys_normally(monkeypatch, tmp_path):
    """A .env file that does NOT set a forbidden key is completely
    unaffected by the denylist machinery -- every key loads exactly as
    before."""
    import os

    monkeypatch.delenv("UNRELATED_TEST_MARKER", raising=False)
    env_path = tmp_path / ".env"
    env_path.write_text(
        "UNRELATED_TEST_MARKER=hello\n",
        encoding="utf-8",
    )

    try:
        load_required_env_file(str(env_path), override=True)

        assert os.getenv("UNRELATED_TEST_MARKER") == "hello"
    finally:
        os.environ.pop("UNRELATED_TEST_MARKER", None)


def test_shared_env_var_and_airflow_var_prefix_no_longer_grant_the_role(monkeypatch, tmp_path):
    """MAJOR-A end-to-end, reproducing the round-2 review's P3 (grant
    direction): a shared .env / stray export setting EITHER the bare key OR
    the AIRFLOW_VAR_-prefixed form into os.environ must not grant the
    bronze-writer role -- the gate consults neither form of the environment at all."""
    import cs_data_pipeline.config.local_bronze_writer_gate as gate_module

    monkeypatch.setattr(gate_module, "HOST_ROLE_FILE_PATH", tmp_path / "does-not-exist")
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")
    monkeypatch.setenv(BRONZE_WRITER_HOST_ROLE_VAR, SPEC_BRONZE_WRITER_ROLE)
    monkeypatch.setenv(f"AIRFLOW_VAR_{BRONZE_WRITER_HOST_ROLE_VAR.upper()}", SPEC_BRONZE_WRITER_ROLE)

    with pytest.raises(LocalBronzeWriteDisabledError):
        assert_local_bronze_writes_enabled("fact_demo_processing_ops")


def test_an_airflow_variable_holding_the_writer_role_grants_nothing(monkeypatch):
    """Whatever Airflow's Variable store returns for the role, a host
    without the marker file is refused. Both Airflow read paths are faked to
    hold the writer role."""
    import cs_data_pipeline.config.runtime as runtime

    class _Variable:
        @staticmethod
        def get(key, default_var=None):
            return SPEC_BRONZE_WRITER_ROLE if key == BRONZE_WRITER_HOST_ROLE_VAR else default_var

    class _MetastoreBackend:
        def get_variable(self, key):
            return SPEC_BRONZE_WRITER_ROLE

    monkeypatch.setattr(runtime, "Variable", _Variable)
    monkeypatch.setattr(runtime, "MetastoreBackend", _MetastoreBackend, raising=False)
    monkeypatch.setenv(LOCAL_BRONZE_WRITES_ENABLED_VAR, "false")

    with pytest.raises(LocalBronzeWriteDisabledError):
        assert_local_bronze_writes_enabled("fact_demo_processing_ops")
