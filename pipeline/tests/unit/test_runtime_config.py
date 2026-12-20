import importlib


def _make_variable_get(mapping: dict):
    def _get(key, default_var=None):
        return mapping.get(key, default_var)

    return _get


def test_airflow_variable_precedes_environment(monkeypatch):
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    runtime.Variable = type(
        "VariableStub",
        (),
        {"get": staticmethod(_make_variable_get({"SAMPLE_RUNTIME_SECRET": "from_variable"}))},
    )
    monkeypatch.setenv("SAMPLE_RUNTIME_SECRET", "from_env")

    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET") == "from_variable"


def test_empty_airflow_variable_falls_back_to_environment(monkeypatch):
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    runtime.Variable = type(
        "VariableStub",
        (),
        {"get": staticmethod(_make_variable_get({"SAMPLE_RUNTIME_SECRET": ""}))},
    )
    monkeypatch.setenv("SAMPLE_RUNTIME_SECRET", "from_env")

    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET") == "from_env"


def test_missing_airflow_variable_falls_back_to_default(monkeypatch):
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    runtime.Variable = type("VariableStub", (), {"get": staticmethod(_make_variable_get({}))})
    monkeypatch.delenv("SAMPLE_RUNTIME_SECRET", raising=False)

    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET", "default") == "default"


def test_invalid_runtime_int_falls_back_to_default(monkeypatch):
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    runtime.Variable = None
    monkeypatch.setenv("SAMPLE_RUNTIME_PORT", "not-a-port")

    assert runtime.get_runtime_int("SAMPLE_RUNTIME_PORT", 2000) == 2000


def test_allow_empty_preserves_explicit_empty(monkeypatch):
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    runtime.Variable = type(
        "VariableStub",
        (),
        {"get": staticmethod(_make_variable_get({"SAMPLE_RUNTIME_CHANNEL": ""}))},
    )
    monkeypatch.setenv("SAMPLE_RUNTIME_CHANNEL", "from_env")

    assert runtime.get_runtime_config("SAMPLE_RUNTIME_CHANNEL", allow_empty=True) == ""


def test_environment_precedes_default_when_variable_absent(monkeypatch):
    """The previously-untested rung: no Airflow Variable, so env beats the
    literal ``default`` argument rather than falling all the way through."""
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    runtime.Variable = None
    monkeypatch.setenv("SAMPLE_RUNTIME_SECRET", "from_env")

    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET", "the_default") == "from_env"


def test_runtime_config_full_precedence_ordering(monkeypatch):
    """Explicit assertion of the whole chain: Variable > env > default.

    Each stage re-clears the ``get_airflow_variable`` lru_cache before
    asserting, so a cached lookup from a prior stage cannot leak into the
    next one.
    """
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)

    # Stage 1: Variable present -> wins over both env and default.
    runtime.Variable = type(
        "VariableStub",
        (),
        {"get": staticmethod(_make_variable_get({"SAMPLE_RUNTIME_SECRET": "from_variable"}))},
    )
    monkeypatch.setenv("SAMPLE_RUNTIME_SECRET", "from_env")
    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET", "the_default") == "from_variable"

    # Stage 2: Variable absent, env present -> env wins over default.
    runtime.Variable = type("VariableStub", (), {"get": staticmethod(_make_variable_get({}))})
    runtime.clear_runtime_config_cache()
    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET", "the_default") == "from_env"

    # Stage 3: Variable absent, env absent -> default wins.
    runtime.clear_runtime_config_cache()
    monkeypatch.delenv("SAMPLE_RUNTIME_SECRET", raising=False)
    assert runtime.get_runtime_config("SAMPLE_RUNTIME_SECRET", "the_default") == "the_default"


# --- Variable.get() reads the environment first ------------------
#
# Airflow's real Variable.get() walks the full secrets-backend search path,
# which (on workers) is EnvironmentVariablesBackend-only: it reads
# os.environ["AIRFLOW_VAR_" + key.upper()] and never touches the metastore at
# all in that case. So a Variable is never a host-identity signal.


def test_get_airflow_variable_reads_the_airflow_var_prefixed_environment(monkeypatch):
    """Pins the REAL Airflow behavior:
    Variable.get() reads AIRFLOW_VAR_<NAME> from the environment, so a Variable
    must never decide anything a ``.env`` file may not decide."""
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)
    monkeypatch.setenv("AIRFLOW_VAR_CS_BRONZE_WRITER_HOST_ROLE", "vps")

    def _variable_get(key, default_var=None):
        import os

        return os.environ.get(f"AIRFLOW_VAR_{key.upper()}", default_var)

    # monkeypatch.setattr (not direct assignment) so this stub is torn down
    # automatically at test end -- a leaked module-global stub here would
    # corrupt every OTHER test in the process that reads any Airflow
    # Variable via this module (observed: it broke another test module when
    # this file ran first in a full-suite pytest invocation).
    monkeypatch.setattr(runtime, "Variable", type("VariableStub", (), {"get": staticmethod(_variable_get)}))

    assert runtime.get_airflow_variable("CS_BRONZE_WRITER_HOST_ROLE") == "vps"


def test_get_airflow_variable_does_not_cache_a_transient_failure(monkeypatch):
    """The cached lookup must retry after a transient error
    instead of caching None forever."""
    import cs_data_pipeline.config.runtime as runtime

    importlib.reload(runtime)

    calls = {"n": 0}

    class _FlakyVariable:
        @staticmethod
        def get(key, default_var=None):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient airflow hiccup")
            return "vps"

    monkeypatch.setattr(runtime, "Variable", _FlakyVariable)

    assert runtime.get_airflow_variable("CS_BRONZE_WRITER_HOST_ROLE") is None
    assert runtime.get_airflow_variable("CS_BRONZE_WRITER_HOST_ROLE") == "vps"
