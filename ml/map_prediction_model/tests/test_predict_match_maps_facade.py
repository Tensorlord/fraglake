"""Facade re-export + monkeypatch-binding guard test for R7.

This is NOT a characterization of business logic. It protects the single
invariant the whole predict_match_maps.py -> schemas.py/db_client.py/
model_loader.py/cli.py split depends on:

Every symbol the existing test suite rebinds on the `predict_match_maps`
module object -- either via `monkeypatch.setattr(pmm, "<name>", ...)` or via
a bare `pmm.<name> = ...` reassignment (test_predict_match_maps_contract.py's
`_candidate_artifacts_dirs` save/restore) -- must:

  (a) still exist as a real attribute on the predict_match_maps module (the
      facade re-export must be complete), and
  (b) for every function that this split deliberately KEPT DEFINED in
      predict_match_maps.py (rather than moving to a submodule) *because* it
      references that symbol as an unqualified name in its own body, that
      function's `__globals__` must literally be `predict_match_maps.__dict__`.

(b) matters because Python resolves an unqualified name inside a function via
that function's home module's globals, fixed at `def` time -- not via
whatever module happens to call it. If a "kept" function had actually been
moved to a submodule, its unqualified reference to the patched name would
silently resolve against that submodule's own (unpatched) import instead of
the monkeypatched value on `pmm`, and the patch would have no effect.

Adding this test is new coverage for the split's invariant, not an edit to
any existing test file (the ticket authorizes exactly this).
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[1]
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

import cli  # noqa: E402
import db_client  # noqa: E402
import env_bootstrap  # noqa: E402
import feature_contract  # noqa: E402
import model_loader  # noqa: E402
import predict_match_maps as pmm  # noqa: E402
import preprocessing  # noqa: E402
import schemas  # noqa: E402
import security_secrets  # noqa: E402
import v2_config  # noqa: E402

# Every symbol name the test suite rebinds directly on the predict_match_maps
# module object (sourced from a full grep of tests/*.py for
# `monkeypatch.setattr(pmm, "..."` and bare `pmm.<name> =` assignment at the
# time of the R7 split, 2026-07-08). Symbols only ever patched via
# `service_app.pmm.<name>` (a qualified module-attribute access, always safe
# regardless of where the underlying function is *defined*) are covered by
# the facade-completeness check in (a) but are not required to have any
# particular __globals__, so they are not listed as dict keys in
# KEPT_CALLERS_BY_PATCHED_SYMBOL below.
PATCHED_SYMBOLS = (
    "resolve_model_references",
    "_validate_base_args",
    "validate_dataframe_against_schema",
    "_maybe_set_statement_timeout",
    "create_engine",
    "text",
    "resolve_model_source",
    "resolve_report_path",
    "load_models_from_registry",
    "load_models_from_registry_with_contract_validation",
    "load_models_with_contract_validation",
    "run_team_pick_unordered_v2_prediction",
    "_resolve_starting_team_hltv_id",
    "_candidate_artifacts_dirs",
    # Also patched, but only via service_app.pmm.<name> (qualified access) --
    # still required to exist on the facade:
    "run_prediction",
    "check_registry_readiness",
    "_require_runtime_dependencies",
    "resolve_scoring_schema",
    "load_json",
    "resolve_inference_db_url",
    "resolve_db_retry_policy",
    "check_database_connectivity",
    "load_inference_report",
    "check_ordered_artifact_consistency",
)

# Domain-level names that were on predict_match_maps's public surface at the
# stack base and must remain accessible as `pmm.<name>` after
# the split for import-transparency, even though their *using* code moved into
# submodules. Each maps to the SAME source module it was imported from
# pre-split (verified against the pre-split `predict_match_maps.py`); the
# facade re-imports it from there, so `pmm.<name>` must be the identical object
# to `<source_module>.<name>`.
DOMAIN_REEXPORTS_BY_SOURCE = {
    "SCORING_FUNCTION_NAME": feature_contract,
    "load_returns_table_schema": feature_contract,
    "V2_TEAM_PICK_TARGETS": v2_config,
    "SecretAccessError": security_secrets,
    "resolve_workload_db_access": security_secrets,
    "load_project_env": env_bootstrap,
    "preprocessing_contract_hash": preprocessing,
    "validate_preprocessing_contract_shape": preprocessing,
}

# For each BARE-patched symbol (monkeypatch.setattr(pmm, "<name>", ...) or a
# direct pmm.<name> = ... reassignment, as opposed to service_app.pmm.<name>),
# the functions DEFINED IN predict_match_maps.py that reference it as an
# unqualified name in their own body. These are exactly the functions this
# split kept out of schemas.py/db_client.py/model_loader.py/cli.py.
KEPT_CALLERS_BY_PATCHED_SYMBOL = {
    "resolve_model_references": [
        pmm.check_registry_readiness,
        pmm._download_registry_training_report,
    ],
    "_validate_base_args": [
        pmm.validate_legacy_args,
        pmm.validate_team_pick_unordered_v2_args,
        pmm.validate_team_pick_ordered_v2_args,
    ],
    "validate_dataframe_against_schema": [
        pmm.fetch_scoring_features,
        pmm.fetch_ordered_scoring_features,
        pmm.fetch_v2_scoring_features,
        pmm.build_model_matrix,
    ],
    "_maybe_set_statement_timeout": [pmm._execute_with_db_retry],
    "create_engine": [
        pmm._require_runtime_dependencies,
        pmm._execute_with_db_retry,
        pmm.fetch_scoring_features,
        pmm.fetch_ordered_scoring_features,
        pmm.fetch_v2_scoring_features,
        pmm.check_database_connectivity,
    ],
    "text": [
        pmm._require_runtime_dependencies,
        pmm._maybe_set_statement_timeout,
        pmm.fetch_scoring_features,
        pmm.fetch_ordered_scoring_features,
        pmm.fetch_v2_scoring_features,
        pmm.check_database_connectivity,
    ],
    "resolve_model_source": [
        pmm.resolve_ordered_model_paths_for_source,
        pmm.load_inference_report,
        pmm.load_models_for_inference,
        pmm.run_team_pick_unordered_v2_prediction,
        pmm.run_team_pick_ordered_v2_prediction,
        pmm.run_leftover_v2_prediction,
    ],
    "resolve_report_path": [pmm.load_inference_report],
    "load_models_from_registry": [pmm.load_models_from_registry_with_contract_validation],
    "load_models_from_registry_with_contract_validation": [pmm.load_models_for_inference],
    "load_models_with_contract_validation": [pmm.load_models_for_inference],
    "run_team_pick_unordered_v2_prediction": [pmm.run_prediction],
    "_resolve_starting_team_hltv_id": [
        pmm.fetch_ordered_scoring_features,
        pmm.fetch_v2_scoring_features,
    ],
    "_candidate_artifacts_dirs": [pmm.resolve_report_path, pmm.resolve_v2_model_path],
}


def test_every_patched_symbol_exists_on_the_facade():
    """(a) Every symbol the test suite rebinds on `pmm` must exist as a real
    attribute of the predict_match_maps module. If this fails,
    monkeypatch.setattr(pmm, "<name>", ...) would itself raise AttributeError
    for that name (monkeypatch.setattr defaults to requiring the attribute
    to already exist), or the bare `pmm.<name> = ...` save/restore pattern
    would read a nonexistent `original`.
    """
    missing = [name for name in PATCHED_SYMBOLS if not hasattr(pmm, name)]
    assert not missing, f"predict_match_maps facade is missing re-exports for: {missing}"


def test_domain_names_are_reexported_with_identical_object_to_source():
    """The 8 domain-level names that were on predict_match_maps's public
    surface at the stack base must remain accessible as `pmm.<name>`
    AND be the exact same object as `<source_module>.<name>`.

    Guards import-transparency: consumers that did `pmm.SCORING_FUNCTION_NAME`,
    `pmm.load_project_env`, etc. pre-split must keep working, resolving to the
    identical value/function -- not a copy or a different binding. `is`
    identity is the right check because every one of these was a plain
    `from <module> import <name>` re-export at base (never redefined inline),
    so the facade attribute and the source-module attribute must alias the
    same object.
    """
    missing = [name for name in DOMAIN_REEXPORTS_BY_SOURCE if not hasattr(pmm, name)]
    assert not missing, (
        "predict_match_maps facade dropped domain re-exports that were on its "
        f"pre-split surface: {missing}"
    )
    mismatched = [
        name
        for name, source_module in DOMAIN_REEXPORTS_BY_SOURCE.items()
        if getattr(pmm, name) is not getattr(source_module, name)
    ]
    assert not mismatched, (
        "facade re-exports diverged from their source-module object identity "
        f"(value/behavior changed, not a pure re-export): {mismatched}"
    )


def test_kept_callers_are_defined_in_predict_match_maps_module():
    """(b) Every function this split kept in predict_match_maps.py because it
    references a bare-patched symbol unqualified must actually have
    `__globals__ is predict_match_maps.__dict__` -- otherwise its reference
    to the patched name resolves against some OTHER module's namespace and
    `monkeypatch.setattr(pmm, "<name>", ...)` has no effect inside it.
    """
    failures = []
    for patched_symbol, callers in KEPT_CALLERS_BY_PATCHED_SYMBOL.items():
        for func in callers:
            if func.__globals__ is not pmm.__dict__:
                failures.append(
                    f"{func.__module__}.{func.__qualname__} (kept in predict_match_maps.py "
                    f"because it references bare-patched symbol {patched_symbol!r}) has "
                    f"__globals__ from module {func.__module__!r}, not predict_match_maps -- "
                    "monkeypatch.setattr(pmm, ...) on this symbol would be silently ignored "
                    "inside this function."
                )
    assert not failures, "\n".join(failures)


def test_guard_is_non_vacuous_relocated_functions_have_foreign_globals():
    """Proves the __globals__ assertion above is discriminating, not
    trivially true for anything reachable via `pmm.<name>`.

    Symbols that WERE safely relocated to a submodule (still re-exported on
    the facade so `pmm.<name>` keeps working, but actually *defined*
    elsewhere) must have `__globals__` pointing at that submodule's own
    dict, not at predict_match_maps.__dict__. This demonstrates that
    `func.__globals__ is pmm.__dict__` is a real discriminator -- it is
    False for genuinely-relocated functions -- so
    test_kept_callers_are_defined_in_predict_match_maps_module() above is
    not a tautology that would pass no matter what got moved where.
    """
    relocated_examples = [
        (pmm.resolve_db_retry_policy, db_client, "db_client"),
        (pmm.resolve_inference_db_url, db_client, "db_client"),
        (pmm.resolve_model_source, model_loader, "model_loader"),
        (pmm.load_json, model_loader, "model_loader"),
        (pmm.parse_args, cli, "cli"),
        (pmm.main, cli, "cli"),
        (pmm.validate_request_payload, schemas, "schemas"),
        (pmm.resolve_inference_mode, schemas, "schemas"),
    ]
    for func, home_module, home_name in relocated_examples:
        assert func.__globals__ is home_module.__dict__, (
            f"Fixture assumption broken: {func.__qualname__} was expected to be defined in "
            f"{home_name}, but its __globals__ do not match that module's dict."
        )
        assert func.__globals__ is not pmm.__dict__, (
            f"{func.__qualname__} is re-exported on pmm but is genuinely defined in "
            f"{home_name} -- its __globals__ must NOT be predict_match_maps.__dict__. "
            "If this assertion were satisfied, the __globals__-identity check in "
            "test_kept_callers_are_defined_in_predict_match_maps_module would be vacuous "
            "(true for every function regardless of where it lives)."
        )


def test_pd_and_joblib_submodule_patches_are_shared_singletons():
    """A few tests patch `pmm.pd.read_sql` / `pmm.joblib.load` (mutating the
    pandas/joblib module objects themselves) rather than `pmm.<name>`. That
    pattern is safe regardless of which file a caller is defined in only
    because pandas/joblib are process-wide singletons in sys.modules. Guard
    that assumption directly: model_loader.py's own `joblib` reference must
    be the exact same module object as predict_match_maps.py's.
    """
    assert pmm.pd is not None, "pandas must be importable for this guard to be meaningful."
    assert pmm.joblib is not None, "joblib must be importable for this guard to be meaningful."
    assert model_loader.joblib is pmm.joblib

    import pandas as pd  # local, standard import -- must be the same singleton pmm.pd aliases

    assert pmm.pd is pd
