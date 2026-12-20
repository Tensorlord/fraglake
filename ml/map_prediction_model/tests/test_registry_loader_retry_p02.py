"""P0.2 characterization tests: retry-with-backoff at the registry_loader MLflow
client boundary, narrowed to transient-only failures.

These tests inject a client double whose method fails N-1 times and then
succeeds, to characterize:

  BEFORE the retry wrap: the call fails IMMEDIATELY on the first attempt
  (no retry) -- this is today's behavior.

  AFTER the retry wrap: the same flaky double eventually SUCCEEDS, because
  the boundary call is retried up to the configured attempt budget -- as
  long as the injected failure is a TRANSIENT one
  (`_TransientRegistryError`, a `ConnectionError` subclass, per
  `mlflow_utils.is_transient_mlflow_error`).

A permanent-failure double (always raises the transient exception type) is
also covered: it must raise the SAME typed exception both before and after
the wrap, after exhausting the attempt budget.

Separately, a DETERMINISTIC failure double
(`_DeterministicRegistryError`, carrying an MLflow-style
`.error_code = "RESOURCE_DOES_NOT_EXIST"`) proves the narrowed retry scope:
such a failure is NOT retried at all -- it fails on the very first attempt,
with zero backoff sleeps.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import _retry
import registry_loader as rl


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep retry-backoff sleeps out of wall-clock test time (deterministic + fast)."""
    monkeypatch.setattr(_retry.time, "sleep", lambda _seconds: None)


class _TransientRegistryError(ConnectionError):
    """Stand-in for a transient MLflow/network hiccup (not a data problem).

    Subclasses `ConnectionError` so `mlflow_utils.is_transient_mlflow_error`
    classifies it as retryable (network-level failure), matching what a real
    dropped connection to the MLflow server would raise.
    """


class _DeterministicRegistryError(RuntimeError):
    """Stand-in for a deterministic/contract MLflow error (fails every attempt).

    Carries an `.error_code` attribute the way `mlflow.exceptions.MlflowException`
    does, set to a code NOT in `is_transient_mlflow_error`'s allowlist (e.g.
    `RESOURCE_DOES_NOT_EXIST` for a missing model version) -- retrying this
    would not change the outcome.
    """

    def __init__(self, message: str, error_code: str = "RESOURCE_DOES_NOT_EXIST") -> None:
        super().__init__(message)
        self.error_code = error_code


class _DummyModelVersion:
    def __init__(self, name: str, version: str, stage: str, run_id: str, tags=None) -> None:
        self.name = name
        self.version = str(version)
        self.current_stage = stage
        self.run_id = run_id
        self.tags = dict(tags or {})


class _FlakyClient:
    """MLflow client double where selected methods fail N-1 times, then succeed.

    ``fail_counts`` maps method name -> number of times that method should
    raise ``_TransientRegistryError`` before delegating to the real
    implementation. ``permanent_failures`` is a set of method names that
    should raise the (transient-typed) exception on every call (never
    delegate). ``deterministic_failures`` is a set of method names that
    should raise ``_DeterministicRegistryError`` (non-retryable) on every
    call.
    """

    def __init__(
        self,
        versions_by_model: dict[str, list[_DummyModelVersion]],
        *,
        fail_counts: dict[str, int] | None = None,
        permanent_failures: set[str] | None = None,
        deterministic_failures: set[str] | None = None,
    ) -> None:
        self._versions_by_model = versions_by_model
        self._fail_counts = dict(fail_counts or {})
        self._permanent_failures = set(permanent_failures or set())
        self._deterministic_failures = set(deterministic_failures or set())
        self.call_counts: dict[str, int] = {}

    def _maybe_fail(self, method: str) -> None:
        self.call_counts[method] = self.call_counts.get(method, 0) + 1
        if method in self._deterministic_failures:
            raise _DeterministicRegistryError(f"{method} resource does not exist")
        if method in self._permanent_failures:
            raise _TransientRegistryError(f"{method} permanently unavailable")
        remaining = self._fail_counts.get(method, 0)
        if remaining > 0:
            self._fail_counts[method] = remaining - 1
            raise _TransientRegistryError(f"{method} transient failure")

    def _versions(self, name: str) -> list[_DummyModelVersion]:
        return self._versions_by_model[name]

    def get_latest_versions(self, name: str, stages: list[str]):
        self._maybe_fail("get_latest_versions")
        candidates = [v for v in self._versions(name) if v.current_stage in set(stages)]
        return sorted(candidates, key=lambda row: int(row.version), reverse=True)

    def _lookup_model_version(self, name: str, version: str):
        for row in self._versions(name):
            if str(row.version) == str(version):
                return row
        raise KeyError(f"{name}:{version}")

    def get_model_version(self, name: str, version: str):
        self._maybe_fail("get_model_version")
        return self._lookup_model_version(name, version)

    def transition_model_version_stage(self, name: str, version: str, stage: str, archive_existing_versions: bool):
        self._maybe_fail("transition_model_version_stage")
        target = self._lookup_model_version(name, version)
        if stage == "Production" and archive_existing_versions:
            for row in self._versions(name):
                if row.current_stage == "Production" and str(row.version) != str(version):
                    row.current_stage = "Archived"
        target.current_stage = stage

    def set_model_version_tag(self, name: str, version: str, key: str, value: str):
        target = self._lookup_model_version(name, version)
        target.tags[str(key)] = str(value)

    def set_registered_model_alias(self, name: str, alias: str, version: str):
        self._lookup_model_version(name, version)

    def search_model_versions(self, filter_string: str):
        name = filter_string.split("='", 1)[1].rstrip("'")
        return list(self._versions(name))


class _DummySklearn:
    def load_model(self, model_uri: str):
        return {"uri": model_uri}


class _DummyMlflow:
    def __init__(self, client: _FlakyClient) -> None:
        self._client = client
        self.sklearn = _DummySklearn()
        self.tracking = SimpleNamespace(MlflowClient=lambda **_kwargs: client)

    def set_tracking_uri(self, uri: str) -> None:
        pass

    def set_registry_uri(self, uri: str) -> None:
        pass


def _patch_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        rl,
        "load_mlflow_tracking_config",
        lambda _path: SimpleNamespace(
            tracking_uri="sqlite:///tmp/tracking.db",
            registry_uri="sqlite:///tmp/tracking.db",
            registered_models={
                "occurrence": "occ_model",
                "decider": "dec_model",
                "team_pick_unordered_v2": "team_pick_unordered_v2_model",
                "team_pick_ordered_v2": "team_pick_ordered_v2_model",
                "leftover_v2": "leftover_v2_model",
            },
        ),
    )


def _install_client(monkeypatch: pytest.MonkeyPatch, client: _FlakyClient) -> None:
    mlflow = _DummyMlflow(client=client)
    monkeypatch.setattr(rl.importlib, "import_module", lambda name: mlflow if name == "mlflow" else None)


# ---------------------------------------------------------------------------
# Boundary 1: resolve_model_references default-stage path
# (_latest_version_for_stage -> client.get_latest_versions), which today
# wraps any client exception into rl.RegistryLoadError.
# ---------------------------------------------------------------------------


def test_resolve_model_references_default_stage_flaky_get_latest_versions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _FlakyClient(
        {
            "occ_model": [_DummyModelVersion("occ_model", "4", "Production", "run-4")],
            "dec_model": [_DummyModelVersion("dec_model", "7", "Staging", "run-7")],
            "team_pick_unordered_v2_model": [
                _DummyModelVersion("team_pick_unordered_v2_model", "5", "Staging", "run-5"),
            ],
            "team_pick_ordered_v2_model": [
                _DummyModelVersion("team_pick_ordered_v2_model", "6", "Staging", "run-6"),
            ],
            "leftover_v2_model": [_DummyModelVersion("leftover_v2_model", "2", "Staging", "run-2")],
        },
        fail_counts={"get_latest_versions": 2},
    )
    _install_client(monkeypatch, client)

    # AFTER the retry wrap: eventually succeeds (retried past the 2 transient
    # failures within the default 3-attempt budget).
    refs = rl.resolve_model_references(
        mlflow_config_path="unused.yaml",
        stage="Production",
        targets=("occurrence",),
    )

    assert refs["occurrence"].resolved_version == "4"
    assert client.call_counts["get_latest_versions"] == 3


def test_resolve_model_references_default_stage_permanent_get_latest_versions_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _FlakyClient(
        {"occ_model": [_DummyModelVersion("occ_model", "4", "Production", "run-4")]},
        permanent_failures={"get_latest_versions"},
    )
    _install_client(monkeypatch, client)

    with pytest.raises(rl.RegistryLoadError):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("occurrence",),
        )

    # Retried up to the configured attempt budget before giving up.
    assert client.call_counts["get_latest_versions"] == rl._registry_retry_policy().max_attempts


def test_resolve_model_references_default_stage_deterministic_get_latest_versions_fails_fast(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deterministic error (e.g. RESOURCE_DOES_NOT_EXIST) is NOT
    retried -- it fails on the very first attempt, with zero backoff sleeps,
    unlike the permanent-but-transient-typed failure above which burns the
    whole attempt budget."""
    _patch_config(monkeypatch)
    client = _FlakyClient(
        {"occ_model": [_DummyModelVersion("occ_model", "4", "Production", "run-4")]},
        deterministic_failures={"get_latest_versions"},
    )
    _install_client(monkeypatch, client)

    with pytest.raises(rl.RegistryLoadError):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Production",
            targets=("occurrence",),
        )

    # Exactly ONE attempt -- no retry, no backoff -- for a deterministic error.
    assert client.call_counts["get_latest_versions"] == 1


# ---------------------------------------------------------------------------
# Boundary 2: resolve_model_references pinned-version path
# (client.get_model_version), also wrapped into rl.RegistryLoadError.
# ---------------------------------------------------------------------------


def test_resolve_model_references_pinned_version_flaky_get_model_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _FlakyClient(
        {"occ_model": [_DummyModelVersion("occ_model", "3", "Staging", "run-3")]},
        fail_counts={"get_model_version": 2},
    )
    _install_client(monkeypatch, client)

    refs = rl.resolve_model_references(
        mlflow_config_path="unused.yaml",
        stage="Staging",
        version_pins={"occurrence": "3"},
        targets=("occurrence",),
    )

    assert refs["occurrence"].resolved_version == "3"
    assert client.call_counts["get_model_version"] == 3


def test_resolve_model_references_pinned_version_permanent_get_model_version_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    client = _FlakyClient(
        {"occ_model": [_DummyModelVersion("occ_model", "3", "Staging", "run-3")]},
        permanent_failures={"get_model_version"},
    )
    _install_client(monkeypatch, client)

    with pytest.raises(rl.RegistryLoadError):
        rl.resolve_model_references(
            mlflow_config_path="unused.yaml",
            stage="Staging",
            version_pins={"occurrence": "3"},
            targets=("occurrence",),
        )

    assert client.call_counts["get_model_version"] == rl._registry_retry_policy().max_attempts


# ---------------------------------------------------------------------------
# Boundary 3: promote_model (client.get_model_version, unwrapped in the
# source; and client.transition_model_version_stage, unwrapped in the
# source) -- these calls have NO existing try/except, so on exhaustion the
# raw client exception propagates unchanged.
# ---------------------------------------------------------------------------


def test_promote_model_flaky_get_model_version(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "8", "Production", "run-8")
    candidate = _DummyModelVersion("occ_model", "9", "Staging", "run-9")
    client = _FlakyClient(
        {"occ_model": [current_prod, candidate]},
        fail_counts={"get_model_version": 2},
    )
    _install_client(monkeypatch, client)

    actions = rl.promote_model(
        mlflow_config_path="unused.yaml",
        target="occurrence",
        version="9",
        actor="operator",
        reason="release gate passed",
    )

    assert len(actions) == 1
    assert candidate.current_stage == "Production"
    assert client.call_counts["get_model_version"] == 3


def test_promote_model_permanent_get_model_version_failure_raises_unwrapped_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "8", "Production", "run-8")
    candidate = _DummyModelVersion("occ_model", "9", "Staging", "run-9")
    client = _FlakyClient(
        {"occ_model": [current_prod, candidate]},
        permanent_failures={"get_model_version"},
    )
    _install_client(monkeypatch, client)

    # Same typed exception (the raw client exception, unwrapped) both before
    # and after the retry wrap -- promote_model has no try/except around
    # this client call.
    with pytest.raises(_TransientRegistryError):
        rl.promote_model(
            mlflow_config_path="unused.yaml",
            target="occurrence",
            version="9",
            actor="operator",
            reason="release gate passed",
        )

    assert client.call_counts["get_model_version"] == rl._registry_retry_policy().max_attempts


def test_promote_model_deterministic_get_model_version_fails_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deterministic error at the UNWRAPPED boundary (no
    try/except around this client call in promote_model) still fails fast --
    proving the narrowed scope applies uniformly, not just at the wrapped
    (RegistryLoadError-raising) call sites."""
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "8", "Production", "run-8")
    candidate = _DummyModelVersion("occ_model", "9", "Staging", "run-9")
    client = _FlakyClient(
        {"occ_model": [current_prod, candidate]},
        deterministic_failures={"get_model_version"},
    )
    _install_client(monkeypatch, client)

    with pytest.raises(_DeterministicRegistryError):
        rl.promote_model(
            mlflow_config_path="unused.yaml",
            target="occurrence",
            version="9",
            actor="operator",
            reason="release gate passed",
        )

    # Exactly ONE attempt -- no retry, no backoff -- for a deterministic error.
    assert client.call_counts["get_model_version"] == 1


def test_promote_model_flaky_transition_model_version_stage(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "8", "Production", "run-8")
    candidate = _DummyModelVersion("occ_model", "9", "Staging", "run-9")
    client = _FlakyClient(
        {"occ_model": [current_prod, candidate]},
        fail_counts={"transition_model_version_stage": 2},
    )
    _install_client(monkeypatch, client)

    actions = rl.promote_model(
        mlflow_config_path="unused.yaml",
        target="occurrence",
        version="9",
        actor="operator",
        reason="release gate passed",
    )

    assert len(actions) == 1
    assert candidate.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert client.call_counts["transition_model_version_stage"] == 3


# ---------------------------------------------------------------------------
# Boundary 4: rollback_model (client.get_model_version /
# client.transition_model_version_stage)
# ---------------------------------------------------------------------------


def test_rollback_model_flaky_get_model_version_and_transition(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("occ_model", "12", "Production", "run-12")
    previous = _DummyModelVersion("occ_model", "11", "Archived", "run-11")
    client = _FlakyClient(
        {"occ_model": [current_prod, previous]},
        fail_counts={"get_model_version": 2, "transition_model_version_stage": 2},
    )
    _install_client(monkeypatch, client)

    actions = rl.rollback_model(
        mlflow_config_path="unused.yaml",
        target="occurrence",
        actor="operator",
        reason="online metric degradation",
    )

    assert len(actions) == 1
    assert previous.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert client.call_counts["get_model_version"] >= 3
    assert client.call_counts["transition_model_version_stage"] >= 3


# ---------------------------------------------------------------------------
# Boundary 5: promote_v2_model (candidate/previous client.get_model_version +
# client.transition_model_version_stage)
# ---------------------------------------------------------------------------


def _passing_v2_gate_summary() -> dict:
    return {
        "target": "leftover_v2",
        "candidate_registered_model_name": "leftover_v2_model",
        "candidate_registered_model_version": "12",
        "candidate_model_uri": "models:/leftover_v2_model/12",
        "candidate_run_id": "run-12",
        "previous_registered_model_version": "10",
        "gate_decision": "go",
        "recommendation": "manual_promotion_review_required",
        "failed_reasons": [],
        "gate_status": {
            "data_quality": True,
            "rolling_backtest": True,
            "primary_metric": True,
            "calibration": True,
            "slice": True,
            "slices": True,
            "registry_reference": True,
        },
    }


def test_promote_v2_model_flaky_get_model_version_and_transition(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("leftover_v2_model", "10", "Production", "run-10")
    candidate = _DummyModelVersion("leftover_v2_model", "12", "Staging", "run-12")
    client = _FlakyClient(
        {"leftover_v2_model": [current_prod, candidate]},
        fail_counts={"get_model_version": 2, "transition_model_version_stage": 2},
    )
    _install_client(monkeypatch, client)

    actions = rl.promote_v2_model(
        mlflow_config_path="unused.yaml",
        target="leftover_v2",
        candidate_version="12",
        previous_version="10",
        gate_summary=_passing_v2_gate_summary(),
        approver_note="release review ticket approved",
        actor="operator",
    )

    assert len(actions) == 1
    assert candidate.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert client.call_counts["get_model_version"] >= 3
    assert client.call_counts["transition_model_version_stage"] >= 3


# ---------------------------------------------------------------------------
# Boundary 6: rollback_v2_model (current/restore client.get_model_version +
# client.transition_model_version_stage)
# ---------------------------------------------------------------------------


def test_rollback_v2_model_flaky_get_model_version_and_transition(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_config(monkeypatch)
    current_prod = _DummyModelVersion("leftover_v2_model", "12", "Production", "run-12")
    previous = _DummyModelVersion("leftover_v2_model", "10", "Archived", "run-10")
    client = _FlakyClient(
        {"leftover_v2_model": [current_prod, previous]},
        fail_counts={"get_model_version": 2, "transition_model_version_stage": 2},
    )
    _install_client(monkeypatch, client)

    actions = rl.rollback_v2_model(
        mlflow_config_path="unused.yaml",
        target="leftover_v2",
        current_version="12",
        restore_version="10",
        approver_note="rollback approved in incident log",
        actor="operator",
    )

    assert len(actions) == 1
    assert previous.current_stage == "Production"
    assert current_prod.current_stage == "Archived"
    assert client.call_counts["get_model_version"] >= 3
    assert client.call_counts["transition_model_version_stage"] >= 3
