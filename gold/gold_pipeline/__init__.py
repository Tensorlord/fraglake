"""Local gold pipeline orchestration primitives.

The Trino-backed local orchestrator (``local_orchestrator.py``,
``GoldLocalOrchestrator``/``RunResult``) was retired and deleted. Gold builds
now run through ``scripts/rebuild_gold_dbt_weekly.py`` (dbt + DuckDB).

``config_loader`` has no production consumer any more -- the 13
model-registry entries + gold_tables/*.sql sources for marts that finished
migrating to dbt were deleted; config_local.yaml's remaining scope is the
still-pending, not-yet-ported sniper feature migration (kept, not deleted --
it has real gated downstream consumers). This re-export is orphaned as a
*parser*: kept only for gold/tests/test_config_loader.py's synthetic-fixture
coverage and gold/tests/test_sniper_sql_assets.py's raw-text registry checks.
A follow-up task will remove config_loader.py entirely.
"""

from .config_loader import PipelineConfig, ModelConfig, load_config

__all__ = [
    "PipelineConfig",
    "ModelConfig",
    "load_config",
]
