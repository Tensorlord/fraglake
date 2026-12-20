"""
Parameter-object dataclass for the DuckDB silver pipeline.

``DuckDBBaseEntityPipeline.__init__`` grew a cluster of loosely-related keyword parameters over
time:

* object-storage (OVH lake) connection settings
* the match_date processing window (start/end)
* SteamID-authority/identity config (source entity + bronze-vs-silver layer)

``RunOptions`` bundles that cluster into a frozen dataclass so a call site can pass one object
instead of N loose kwargs.

Contract (hardened): every existing call site keeps passing the individual
kwargs it always has; ``DuckDBBaseEntityPipeline.__init__`` normalizes them into ``RunOptions``
internally. A caller MAY instead pass a fully-populated ``RunOptions`` via ``run_options=``; when
given, it takes precedence in full (no partial merge). Passing it together with an individual kwarg
that differs from that kwarg's own default raises ``ValueError`` instead of silently dropping the
kwarg. ``silver/tests/test_run_options_defaults_mirror.py`` asserts the individual-kwarg signature
defaults equal the ``RunOptions`` field defaults, so the two default sites cannot drift apart.

The local_runner ``WriteContext`` companion was removed with the Spark entry points it served.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from cs_platform_common.lake_access import LakeSettings


@dataclass(frozen=True)
class RunOptions:
    """Lake settings + match_date window + SteamID-authority cluster.

    Groups the parameters ``DuckDBBaseEntityPipeline.__init__`` needs to talk
    to storage, scope a run to a match_date window, and resolve authoritative
    SteamIDs for repair. Field defaults mirror the ``__init__`` defaults they
    replace.

    ``lake_settings`` has no default credentials: ``None`` means "no object
    store configured", which is valid only for local filesystem paths (tests,
    local Delta tables). A pipeline asked to read or write an ``s3://`` path
    without settings fails closed (see ``DuckDBBaseEntityPipeline``).
    """

    lake_settings: Optional[LakeSettings] = None
    match_date_start: Optional[str] = None
    match_date_end: Optional[str] = None
    steam_id_authority_source: str = "player_states"
    steam_id_authority_layer: str = "bronze"

