import sys
import types
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


airflow_module = types.ModuleType("airflow")
airflow_decorators = types.ModuleType("airflow.decorators")
airflow_decorators.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)
airflow_exceptions = types.ModuleType("airflow.exceptions")
# NOTE: this module is stubbed unconditionally (module scope, no teardown) and
# therefore stays resident in sys.modules for the rest of the pytest session.
# It must expose the FULL airflow.exceptions surface other test files rely on
# (not just what this file itself needs) -- an incomplete stub here silently
# wins the collection-order race against other files' sys.modules.setdefault()
# stub installers and breaks their `from airflow.exceptions import
# AirflowFailException` at test-run time.
airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})
airflow_models = types.ModuleType("airflow.models")
airflow_models_variable = types.ModuleType("airflow.models.variable")


class _Variable:
    @staticmethod
    def get(_key, default_var=None):
        return default_var


airflow_models_variable.Variable = _Variable
airflow_module.decorators = airflow_decorators
airflow_module.exceptions = airflow_exceptions
airflow_module.models = airflow_models

airflow_providers = types.ModuleType("airflow.providers")
airflow_providers_amazon = types.ModuleType("airflow.providers.amazon")
airflow_providers_amazon_aws = types.ModuleType("airflow.providers.amazon.aws")
airflow_providers_amazon_aws_hooks = types.ModuleType("airflow.providers.amazon.aws.hooks")
airflow_providers_amazon_aws_hooks_s3 = types.ModuleType("airflow.providers.amazon.aws.hooks.s3")


class _S3Hook:
    def __init__(self, *args, **kwargs):
        pass

    def get_credentials(self):
        return types.SimpleNamespace(access_key=None, secret_key=None, token=None)


airflow_providers_amazon_aws_hooks_s3.S3Hook = _S3Hook

deltalake_module = types.ModuleType("deltalake")
deltalake_module.write_deltalake = lambda *args, **kwargs: None


class _PostCommitHookPropertiesStub:
    def __init__(self, create_checkpoint=True, cleanup_expired_logs=None):
        self.create_checkpoint = create_checkpoint
        self.cleanup_expired_logs = cleanup_expired_logs


deltalake_module.PostCommitHookProperties = _PostCommitHookPropertiesStub
class _FirstWriteDeltaTableStub:
    """DeltaTable stub reporting a not-yet-existing table (first write)."""

    def __init__(self, *args, **kwargs):
        raise FileNotFoundError("_delta_log not found: no such file or directory")


deltalake_module.DeltaTable = _FirstWriteDeltaTableStub

postgres_helper_module = types.ModuleType("tasks.shared.postgres_helper")
postgres_helper_module.get_postgres_hook = lambda: None
postgres_helper_module.sync_serial_sequence = lambda *args, **kwargs: None

nickname_audit_module = types.ModuleType("tasks.shared.nickname_audit")
nickname_audit_module.log_match_nickname_mismatches = lambda *args, **kwargs: None

sys.modules["airflow"] = airflow_module
sys.modules["airflow.decorators"] = airflow_decorators
sys.modules["airflow.exceptions"] = airflow_exceptions
sys.modules["airflow.models"] = airflow_models
sys.modules["airflow.models.variable"] = airflow_models_variable
sys.modules["airflow.providers"] = airflow_providers
sys.modules["airflow.providers.amazon"] = airflow_providers_amazon
sys.modules["airflow.providers.amazon.aws"] = airflow_providers_amazon_aws
sys.modules["airflow.providers.amazon.aws.hooks"] = airflow_providers_amazon_aws_hooks
sys.modules["airflow.providers.amazon.aws.hooks.s3"] = airflow_providers_amazon_aws_hooks_s3
sys.modules["tasks.shared.postgres_helper"] = postgres_helper_module
sys.modules["tasks.shared.nickname_audit"] = nickname_audit_module

# The fake stands in for the installed package only while the modules under test are
# imported; left in sys.modules it would reach other test files.
with pytest.MonkeyPatch.context() as stubs:
    stubs.setitem(sys.modules, "deltalake", deltalake_module)
    from dags.tasks import demo_processing_tasks_s3 as demo_tasks


def test_observed_player_builder_uses_event_role_dominant_clan_and_skips_invalid_ids():
    kill_events = pd.DataFrame(
        {
            "round_num": [2] * 23 + [2, 2, 2],
            "killer_steam_id": pd.Series(
                [76561198990000014] * 23 + [0, pd.NA, None],
                dtype="Int64",
            ),
            "killer_name": ["707-"] * 20 + ["707"] * 3 + ["ignored", "missing", ""],
            "killer_clan_name": ["ALPHA GAME"] * 23 + ["Other", "Other", "Other"],
        }
    )

    observed = demo_tasks._build_observed_players_from_frames({"kill_events": kill_events})

    assert len(observed) == 1
    assert observed[0].steam_id_64 == "76561198990000014"
    assert observed[0].aliases == ("707-", "707")
    assert observed[0].clan_names == ("ALPHA GAME",)
    assert observed[0].parser_team_id is None


def test_observed_player_builder_excludes_rounds_through_round_one():
    kill_events = pd.DataFrame(
        {
            "round_num": [0, 1, 2] * 10,
            "killer_steam_id": [76561198990000014] * 30,
            "killer_name": ["warmup", "round-one", "live"] * 10,
            "killer_clan_name": ["Wrong", "Wrong", "ALPHA GAME"] * 10,
        }
    )

    observed = demo_tasks._build_observed_players_from_frames({"kill_events": kill_events})

    assert len(observed) == 1
    assert observed[0].aliases == ("live",)
    assert observed[0].clan_names == ()


def test_observed_player_builder_returns_empty_clan_names_for_ambiguous_evidence():
    kill_events = pd.DataFrame(
        {
            "round_num": [2] * 40,
            "killer_steam_id": [76561198990000014] * 40,
            "killer_name": ["707"] * 40,
            "killer_clan_name": ["ALPHA GAME"] * 24 + ["Other"] * 16,
        }
    )

    observed = demo_tasks._build_observed_players_from_frames({"kill_events": kill_events})

    assert len(observed) == 1
    assert observed[0].aliases == ("707",)
    assert observed[0].clan_names == ()


def test_observed_team_builder_collects_distinct_dominant_player_clans():
    observed_players = [
        demo_tasks.ObservedPlayer("111", clan_names=("ALPHA GAME",)),
        demo_tasks.ObservedPlayer("222", clan_names=("ALPHA GAME",)),
        demo_tasks.ObservedPlayer("333", clan_names=("Team Vanguard",)),
        demo_tasks.ObservedPlayer("444", clan_names=()),
    ]

    observed = demo_tasks._build_observed_teams_from_players(observed_players)

    assert [team.raw_name for team in observed] == [
        "ALPHA GAME",
        "Team Vanguard",
    ]


def test_apply_identity_resolution_fills_player_states_by_steam_id_without_renaming():
    df = pd.DataFrame(
        {
            "steam_id_64": pd.Series([76561198990000014], dtype="Int64"),
            "player_name": ["707-"],
        }
    )

    output = demo_tasks._apply_identity_resolution_metadata(
        df,
        "player_states",
        {"76561198990000014": 9000001},
    )

    assert output["player_hltv_id"].tolist() == [9000001]
    assert output["player_name"].tolist() == ["707-"]


def test_apply_identity_resolution_fills_event_role_columns_by_steam_id():
    df = pd.DataFrame(
        {
            "killer_steam_id": pd.Series([76561198990000014, 76561198000000000], dtype="Int64"),
            "killer_name": ["707-", "unresolved"],
        }
    )

    output = demo_tasks._apply_identity_resolution_metadata(
        df,
        "kill_events",
        {"76561198990000014": 9000001},
    )

    assert output["killer_hltv_id"].iloc[0] == 9000001
    assert pd.isna(output["killer_hltv_id"].iloc[1])
    assert output["killer_name"].tolist() == ["707-", "unresolved"]


def test_non_strict_identity_failure_falls_back_to_legacy_lookup(tmp_path, monkeypatch):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "player_states.parquet"
    pq.write_table(
        pa.table(
            {
                "steam_id_64": pa.array([76561198990000014], type=pa.int64()),
                "player_name": pa.array(["legacy"], type=pa.string()),
                "clan_name": pa.array(["ALPHA GAME"], type=pa.string()),
            }
        ),
        parquet_path,
    )

    monkeypatch.setenv("CS2_IDENTITY_RESOLUTION_ENABLED", "true")
    monkeypatch.setenv("CS2_IDENTITY_RESOLUTION_STRICT", "false")
    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {"legacy": 9000001})
    monkeypatch.setattr(
        demo_tasks,
        "_build_identity_repository",
        lambda: (_ for _ in ()).throw(RuntimeError("repository unavailable")),
    )

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
        },
        logical_date=datetime(2026, 1, 1, 12, 0, 0),
    )

    assert result["success"] is True
    output = pd.read_parquet(result["parquet_files"][0])
    assert output["player_hltv_id"].tolist() == [9000001]
    assert output["player_name"].tolist() == ["legacy"]


def test_strict_identity_failure_raises(monkeypatch):
    monkeypatch.setenv("CS2_IDENTITY_RESOLUTION_ENABLED", "true")
    monkeypatch.setattr(
        demo_tasks,
        "_build_identity_repository",
        lambda: (_ for _ in ()).throw(RuntimeError("repository unavailable")),
    )
    frames_by_table = {
        "kill_events": pd.DataFrame(
            {
                "round_num": [2] * 20,
                "killer_steam_id": pd.Series([76561198990000014] * 20, dtype="Int64"),
                "killer_name": ["707-"] * 20,
                "killer_clan_name": ["ALPHA GAME"] * 20,
            }
        )
    }

    with pytest.raises(demo_tasks.IdentityResolutionIntegrationError):
        demo_tasks._run_identity_resolution_for_map(
            match_id=2389331,
            map_partition=1,
            frames_by_table=frames_by_table,
            strict=True,
        )
