"""Shared preprocessing utilities and contract hashing for model artifacts."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable, Mapping, Sequence

import pandas as pd

# Bumped 1.1.0 -> 1.2.0 when the numeric imputer gained
# add_indicator. The fitted ColumnTransformer now emits a companion binary
# "was-missing" column for every numeric feature that is NULL-by-absence
# (unranked teams -> team_rank_asof indicator IS the is_unranked signal;
# no-history maps/matchups -> series-WR/h2h/win-rate indicators), so the model
# can discount the median placeholder instead of being silently biased toward
# an "average" team. Input feature columns are UNCHANGED (only the fitted
# transformer's output grows) so the train/infer feature contract is untouched;
# only the PREPROCESSING contract changes, which the hash records.
PREPROCESSING_CONTRACT_VERSION = "1.2.0"
PREPROCESSING_CONTRACT_KIND = "sklearn_column_transformer_v1"

CAT_IMPUTER_STRATEGY = "most_frequent"
NUM_IMPUTER_STRATEGY = "median"
# Emit a MissingIndicator alongside each imputed numeric so
# structural NULLs (absence) are represented honestly, not collapsed into the
# column median ("average team"). add_indicator only materializes indicator
# columns for numerics that were missing in the training fit, so the already
# COALESCE'd count/smoothed-rate features (never NULL) get no indicator.
NUM_IMPUTER_ADD_INDICATOR = True
NUM_SCALER_KIND = "standard"
NUM_SCALER_WITH_MEAN = False
ONEHOT_HANDLE_UNKNOWN = "ignore"

DEFAULT_FORCED_CATEGORICAL_COLUMNS: tuple[str, ...] = (
    "candidate_map",
    "match_format",
    "event_name",
    # Legacy v1 names kept for backward compat with non-v2 targets.
    "team_x_hltv_id",
    "team_y_hltv_id",
    # v2 frame renames: team_x/y_hltv_id → team_hltv_id / opponent_hltv_id.
    # Listed here so that if either column ever reaches the preprocessor it is
    # treated as categorical, not scaled as a continuous numeric.  The primary
    # guard is NON_FEATURE_COLUMNS in train_map1_model.py (they are excluded
    # before the feature frame is built).
    "team_hltv_id",
    "opponent_hltv_id",
    "starting_team_hltv_id",
    "best_of",
)


def infer_preprocessing_columns(
    feature_frame: pd.DataFrame,
    forced_categorical_columns: Iterable[str] = DEFAULT_FORCED_CATEGORICAL_COLUMNS,
) -> tuple[list[str], list[str]]:
    forced = {str(col) for col in forced_categorical_columns}

    categorical: list[str] = []
    numeric: list[str] = []
    for col in feature_frame.columns.tolist():
        if col in forced or pd.api.types.is_string_dtype(feature_frame[col]):
            categorical.append(col)
        else:
            numeric.append(col)
    return categorical, numeric


def _make_one_hot_encoder():
    from sklearn.preprocessing import OneHotEncoder

    try:
        return OneHotEncoder(handle_unknown=ONEHOT_HANDLE_UNKNOWN, sparse_output=True)
    except TypeError:
        return OneHotEncoder(handle_unknown=ONEHOT_HANDLE_UNKNOWN, sparse=True)


def build_preprocessor(
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
):
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    transformers = []
    if categorical_columns:
        transformers.append(
            (
                "cat",
                Pipeline(
                    steps=[
                        ("imputer", SimpleImputer(strategy=CAT_IMPUTER_STRATEGY)),
                        ("onehot", _make_one_hot_encoder()),
                    ]
                ),
                list(categorical_columns),
            )
        )
    if numeric_columns:
        # add_indicator appends a binary "was-missing" column for
        # every numeric that had a NULL in the training fit. SimpleImputer emits
        # [imputed_features..., indicator_features...]; StandardScaler then scales
        # both. Scaling a 0/1 indicator is a monotonic, invertible per-column
        # rescale (harmless for the tree/linear estimators here) and the fitted
        # transformer is pickled with the model, so train/infer parity holds.
        #
        # CAVEAT (add_indicator == MissingIndicator(features="missing-only")):
        # indicators are created ONLY for numeric features that have a missing
        # value AT FIT TIME, and that set is FROZEN at fit and reused via the
        # pickled transformer at inference. Consequence: a feature that is
        # non-NULL across the entire training fold but NULL at inference is
        # silently median-filled with NO missingness indicator (the signal is
        # absent rather than flagged). This is SAFE for the current target
        # structural-NULL features (rank/points, series-WR,
        # win-rate/h2h-rate/sequence/days-since): they are NULL across the
        # training window for unranked / no-history teams, so their indicators
        # always exist. Keep this in mind for FUTURE features whose NULL-ness is
        # rare/one-off rather than structural -- such a feature may want an
        # explicit SQL-side indicator instead of relying on add_indicator.
        transformers.append(
            (
                "num",
                Pipeline(
                    steps=[
                        (
                            "imputer",
                            SimpleImputer(
                                strategy=NUM_IMPUTER_STRATEGY,
                                add_indicator=NUM_IMPUTER_ADD_INDICATOR,
                            ),
                        ),
                        ("scaler", StandardScaler(with_mean=NUM_SCALER_WITH_MEAN)),
                    ]
                ),
                list(numeric_columns),
            )
        )
    if not transformers:
        raise ValueError("Preprocessing contract resolved zero feature columns.")
    return ColumnTransformer(transformers=transformers, remainder="drop")


def _densify_matrix(value: Any) -> Any:
    """Densify a (possibly sparse) preprocessor output for estimators (e.g. gbt)
    that require a dense matrix.

    Moved here from train_map1_model.py. When this is wrapped in a
    FunctionTransformer inside a fitted gbt Pipeline, joblib pickles a
    reference to this function by its `__module__`/`__qualname__`. Living in
    train_map1_model.py meant the reference was `__main__._densify_matrix`
    when training ran the script as `__main__` -- which only resolves when the
    *loader* also happens to be `__main__` (e.g. the training CLI itself). Any
    other loader (service_app.py, v2_inference_client.py, tests) imports the
    scorer as a plain module, so `sys.modules['__main__']` is that other
    entrypoint and lacks `_densify_matrix`, raising
    AttributeError: Can't get attribute '_densify_matrix' on <module '__main__'>.
    Living in this shared, importable `preprocessing` module gives the pickled
    reference a stable `preprocessing._densify_matrix` path that resolves via
    `import preprocessing` from any loader.
    """
    if hasattr(value, "toarray"):
        return value.toarray()
    return value


def _validate_contract_partition(
    feature_columns: Sequence[str],
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> None:
    feature_list = list(feature_columns)
    categorical_list = list(categorical_columns)
    numeric_list = list(numeric_columns)

    if len(set(feature_list)) != len(feature_list):
        raise ValueError("Feature columns contain duplicates.")
    if len(set(categorical_list)) != len(categorical_list):
        raise ValueError("Categorical columns contain duplicates.")
    if len(set(numeric_list)) != len(numeric_list):
        raise ValueError("Numeric columns contain duplicates.")

    overlap = sorted(set(categorical_list).intersection(numeric_list))
    if overlap:
        raise ValueError(f"Categorical/numeric preprocessing columns overlap: {overlap}")

    combined = categorical_list + numeric_list
    if set(combined) != set(feature_list):
        missing = sorted(set(feature_list) - set(combined))
        extra = sorted(set(combined) - set(feature_list))
        raise ValueError(
            "Categorical/numeric preprocessing columns must partition feature columns. "
            f"missing={missing} extra={extra}"
        )


def build_preprocessing_contract(
    feature_columns: Sequence[str],
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
    forced_categorical_columns: Iterable[str] = DEFAULT_FORCED_CATEGORICAL_COLUMNS,
) -> dict[str, Any]:
    _validate_contract_partition(feature_columns, categorical_columns, numeric_columns)

    feature_list = list(feature_columns)
    forced = {str(col) for col in forced_categorical_columns}
    return {
        "contract_version": PREPROCESSING_CONTRACT_VERSION,
        "contract_kind": PREPROCESSING_CONTRACT_KIND,
        "feature_columns": feature_list,
        "categorical_columns": list(categorical_columns),
        "numeric_columns": list(numeric_columns),
        "forced_categorical_columns": [col for col in feature_list if col in forced],
        "imputation": {
            "categorical_strategy": CAT_IMPUTER_STRATEGY,
            "numeric_strategy": NUM_IMPUTER_STRATEGY,
            # Recorded so the contract hash captures the indicator
            # config; train + inference rebuild the identical transformer.
            "numeric_add_indicator": NUM_IMPUTER_ADD_INDICATOR,
        },
        "scaling": {
            "numeric_scaler": NUM_SCALER_KIND,
            "with_mean": NUM_SCALER_WITH_MEAN,
        },
        "encoding": {
            "categorical_encoder": "one_hot",
            "handle_unknown": ONEHOT_HANDLE_UNKNOWN,
        },
        "compatibility": {
            "requires_exact_contract_hash_match": True,
        },
    }


def validate_preprocessing_contract_shape(contract: Mapping[str, Any]) -> None:
    contract_version = str(contract.get("contract_version", "")).strip()
    required = {
        "contract_version",
        "contract_kind",
        "feature_columns",
        "categorical_columns",
        "numeric_columns",
        "forced_categorical_columns",
        "imputation",
        "encoding",
        "compatibility",
    }
    if contract_version not in {"1.0.0"}:
        required.add("scaling")
    missing = sorted(required - set(contract.keys()))
    if missing:
        raise ValueError(f"Preprocessing contract missing required keys: {missing}")

    list_fields = ("feature_columns", "categorical_columns", "numeric_columns", "forced_categorical_columns")
    for field in list_fields:
        value = contract.get(field)
        if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
            raise ValueError(f"Preprocessing contract field '{field}' must be a list[str].")

    _validate_contract_partition(
        feature_columns=contract["feature_columns"],
        categorical_columns=contract["categorical_columns"],
        numeric_columns=contract["numeric_columns"],
    )

    if not isinstance(contract.get("imputation"), dict):
        raise ValueError("Preprocessing contract field 'imputation' must be an object.")
    if "scaling" in contract and not isinstance(contract.get("scaling"), dict):
        raise ValueError("Preprocessing contract field 'scaling' must be an object.")
    if not isinstance(contract.get("encoding"), dict):
        raise ValueError("Preprocessing contract field 'encoding' must be an object.")
    if not isinstance(contract.get("compatibility"), dict):
        raise ValueError("Preprocessing contract field 'compatibility' must be an object.")


def canonicalize_preprocessing_contract(contract: Mapping[str, Any]) -> str:
    return json.dumps(contract, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def preprocessing_contract_hash(contract: Mapping[str, Any]) -> str:
    payload = canonicalize_preprocessing_contract(contract).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
