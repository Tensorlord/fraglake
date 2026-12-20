"""Content-addressed, write-once artifact store and model registry.

- ``StoreSettings.from_environment(endpoint_url=..., bucket=...)``: endpoint and bucket from the
  consumer's configuration, keys from ``ML_ARTIFACTS_ACCESS_KEY_ID`` and
  ``ML_ARTIFACTS_SECRET_ACCESS_KEY``; no defaults.
- ``ArtifactStore(open_object_client(settings))``: ``put_file``/``get_file`` by sha256,
  ``put_version`` (objects, then a manifest created with ``If-None-Match: *``), ``read_version``,
  ``versions``, ``pull`` (every file verified by size and sha256).
- ``promote``, ``resolve``, ``read_registry``: the git registry of promoted models.
- ``collect``: retention with promoted-input protection.

boto3 is imported only by ``open_object_client``.
"""

from cs_platform_common.artifact_store.errors import ArtifactStoreError
from cs_platform_common.artifact_store.gc import (
    CollectionPlan,
    CollectionReport,
    collect,
    plan_collection,
)
from cs_platform_common.artifact_store.identity import (
    KINDS,
    MODEL_KIND,
    FileEntry,
    InputRef,
    content_id,
    identity_digest,
    kind_of,
)
from cs_platform_common.artifact_store.manifest import (
    REQUIRED_FACTS,
    VersionManifest,
    build_manifest,
    parse_manifest,
)
from cs_platform_common.artifact_store.object_client import (
    Boto3ObjectClient,
    ObjectClient,
    open_object_client,
)
from cs_platform_common.artifact_store.registry import (
    GateReportRef,
    Metrics,
    PromotionResult,
    RegistryEntry,
    find_gate_report,
    promote,
    read_registry,
    resolve,
)
from cs_platform_common.artifact_store.settings import (
    ACCESS_KEY_ID_VAR,
    SECRET_ACCESS_KEY_VAR,
    StoreSettings,
    StoreSettingsError,
)
from cs_platform_common.artifact_store.store import ArtifactStore, StoredVersion, object_key

__all__ = [
    "ACCESS_KEY_ID_VAR",
    "KINDS",
    "MODEL_KIND",
    "REQUIRED_FACTS",
    "SECRET_ACCESS_KEY_VAR",
    "ArtifactStore",
    "ArtifactStoreError",
    "Boto3ObjectClient",
    "CollectionPlan",
    "CollectionReport",
    "FileEntry",
    "GateReportRef",
    "InputRef",
    "Metrics",
    "ObjectClient",
    "PromotionResult",
    "RegistryEntry",
    "StoreSettings",
    "StoreSettingsError",
    "StoredVersion",
    "VersionManifest",
    "build_manifest",
    "collect",
    "content_id",
    "find_gate_report",
    "identity_digest",
    "kind_of",
    "object_key",
    "open_object_client",
    "parse_manifest",
    "plan_collection",
    "promote",
    "read_registry",
    "resolve",
]
