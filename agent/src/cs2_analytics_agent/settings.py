"""Typed settings for the analytics agent.

Settings construction is local-only. It reads environment variables but does not
open provider or query-engine connections.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import AliasChoices, Field, SecretStr, model_validator
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    YamlConfigSettingsSource,
)

from cs2_analytics_agent.input_gate import GENERIC_OPAQUE_MESSAGE
from cs2_metric_compiler.validator import MetricValidationPolicy
from cs2_metric_contracts.contracts import MAX_CLARIFICATION_OPTION_COUNT, QueryDialect
from cs_platform_common.lake_access import LakeSettings

# Placeholder strings that must never be accepted as real API keys.
_KNOWN_PLACEHOLDER_API_KEYS: frozenset[str] = frozenset(
    {
        "replace-with-random-api-key",
        "changeme",
        "placeholder",
        "your-api-key-here",
        "api-key",
        "apikey",
        "secret",
        "test",
        "password",
        "",
    }
)

# Minimum acceptable API key length for staging/production.
_MIN_API_KEY_LENGTH: int = 32

# Environments that require strong API key validation.
_PRODUCTION_ENVIRONMENTS: frozenset[str] = frozenset({"staging", "production"})

# Environments that are considered local/development (complement of _PRODUCTION_ENVIRONMENTS
# within the full Literal["local", "test", "staging", "production"] domain).  Import this in
# api.py instead of defining a second, duplicated set there.
_DEV_ENVIRONMENTS: frozenset[str] = frozenset({"local", "test"})


def lake_settings_from_environment(environ: Mapping[str, str] | None = None) -> LakeSettings:
    """Build the validated OVH object-storage settings from the ``OVH_S3_*`` contract.

    The agent's lake connection is not a ``CS2_AGENT_*`` setting: the five
    ``OVH_S3_*`` variables (``docs/development.md#configuration-and-secrets``) are the one
    contract every component shares, and ``/etc/cs-platform/ovh-s3.env`` carries
    them unchanged. ``environ=None`` reads the process environment (the only
    implicit read, done inside ``LakeSettings.from_environment``); tests pass a
    fake mapping. A missing or invalid variable raises ``LakeSettingsError``
    naming the variable, never its value. Called when the DuckDB client
    connects, never at import or ``Settings`` construction time, so a
    Trino-only deployment needs none of the variables.
    """
    return LakeSettings.from_environment(environ)


class SettingsGroup(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="CS2_AGENT_",
        env_nested_delimiter="__",
        extra="ignore",
        case_sensitive=False,
    )


class ProviderSettings(SettingsGroup):
    provider: str = "ollama_cloud"
    host: str = "https://ollama.com"
    api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices("CS2_AGENT_PROVIDER__API_KEY", "OLLAMA_API_KEY"),
    )
    model: str = "gpt-oss:120b"
    # answer_model: optional SECOND, typically smaller/cheaper model used only
    # for LLM answer composition -- never for planning.
    # None (default) means answer composition always uses the deterministic
    # template composer; planning always uses `model` above regardless of
    # this field.
    answer_model: str | None = None
    # answer_composer_profile: selects an entry from
    # planner.ANSWER_COMPOSITION_PROFILES (the R7 template-vs-LLM-
    # grounded axis -- distinct from PolicySettings.planner_answer_composer,
    # the config-epic P2 registry that selects which AnswerComposer object a
    # surface uses). "template" (default) is the deterministic, provider-free
    # composer. "llm_grounded" additionally
    # invokes `answer_model` for prose composition with a mandatory numeric-
    # grounding check, falling back to "template" on any provider failure or
    # ungrounded numeral. Selecting "llm_grounded" with answer_model=None
    # always resolves back to "template" -- the answer_model=None default is
    # unaffected by this field's value.
    answer_composer_profile: Literal["template", "llm_grounded"] = "template"
    timeout_seconds: int = Field(default=30, gt=0)
    streaming: bool = False
    deterministic_temperature: float = Field(default=0.0, ge=0.0, le=2.0)
    max_retries: int = Field(default=2, ge=0, le=10)

    # ---------------------------------------------------------------------------
    # Retry and circuit-breaker configuration
    # ---------------------------------------------------------------------------
    # retry_max_attempts: maximum provider call attempts per request (1 = no retry).
    # Set equal to max_retries + 1 by default so the two fields are consistent;
    # override independently to cap total attempts lower than max_retries allows.
    retry_max_attempts: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Maximum total provider call attempts per request (includes first attempt).",
    )
    # retry_budget_seconds: hard ceiling on total elapsed time across all retry
    # attempts for a single request.  Sized to stay well within the per-query
    # timeout envelope (QueryEngineSettings.timeout_seconds
    # defaults to 20 s; provider timeout_seconds defaults to 30 s).  A budget of
    # 90 s leaves headroom for a 3-attempt run with backoff without blowing past a
    # typical API-gateway or load-balancer 120 s hard limit.
    retry_budget_seconds: float = Field(
        default=90.0,
        gt=0.0,
        le=600.0,
        description="Hard ceiling on total elapsed seconds for all retry attempts per request.",
    )
    # retry_backoff_base_seconds: base delay for exponential backoff between retries.
    # Actual sleep = min(backoff_base * 2^attempt, 30) + uniform_jitter.
    # Set to 0.0 to disable backoff (useful for testing; not recommended in production).
    retry_backoff_base_seconds: float = Field(
        default=1.0,
        ge=0.0,
        le=60.0,
        description="Base delay (seconds) for exponential backoff between retry attempts.",
    )
    # retry_jitter_max_seconds: maximum random jitter added to each retry sleep.
    # Spreads concurrent retry storms without adding large baseline latency.
    retry_jitter_max_seconds: float = Field(
        default=0.5,
        ge=0.0,
        le=10.0,
        description="Maximum random jitter (seconds) added to each retry sleep.",
    )
    # circuit_failure_threshold: consecutive provider failures before the circuit
    # opens.  0 disables the circuit-breaker entirely.
    circuit_failure_threshold: int = Field(
        default=5,
        ge=0,
        le=100,
        description=(
            "Consecutive failures before circuit opens (0 = circuit-breaker disabled)."
        ),
    )
    # circuit_open_duration_seconds: how long (seconds) the circuit stays open
    # before transitioning to half-open for a probe attempt.
    circuit_open_duration_seconds: float = Field(
        default=60.0,
        gt=0.0,
        le=3600.0,
        description="Seconds the circuit stays open before allowing a probe attempt.",
    )


class DashboardProviderSettings(ProviderSettings):
    api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "CS2_AGENT_DASHBOARD_PROVIDER__API_KEY",
            "CS2_AGENT_PROVIDER__API_KEY",
            "OLLAMA_API_KEY",
        ),
    )


class QueryEngineSettings(SettingsGroup):
    engine: Literal["trino", "duckdb", "clickhouse"] = "trino"
    dialect: QueryDialect = QueryDialect.TRINO
    host: str = "localhost"
    port: int = Field(default=8080, gt=0, le=65535)
    catalog: str = "main"
    schema_name: str = "gold"
    # NOTE: database_path and attached_databases are NOT consulted by DuckDbQueryClient,
    # which always connects :memory: + the OVH S3 bootstrap. Retained only for other/legacy engines.
    database_path: Path | None = None
    attached_databases: tuple[str, ...] = ()
    username: str | None = None
    password: SecretStr | None = None
    timeout_seconds: int = Field(default=20, gt=0)
    max_rows: int = Field(default=1000, gt=0, le=10000)
    health_query: str = "SELECT 1"
    semantic_contract_surface: str = "main.gold_powerbi.v_semantic_contract_validation_summary"
    # Concurrency / safety controls
    # Maximum number of queries that may execute concurrently across /query and /ask.
    # When the limit is reached, new requests receive a 503 with a typed redacted error.
    # Set to 0 to disable the app-level semaphore (not recommended for production).
    max_concurrent_queries: int = Field(default=10, ge=0, le=256)

    # ---------------------------------------------------------------------------
    # Query evidence capture
    # Controls whether the executor collects extended scan stats and EXPLAIN plans
    # from the underlying query engine.  Defaults to False (disabled) so that
    # local/test profiles that cannot connect to a live engine are not broken.
    # Set CS2_AGENT_QUERY_ENGINE__EVIDENCE_CAPTURE_ENABLED=true in production or
    # benchmark profiles to enable evidence collection for governed workloads.
    # ---------------------------------------------------------------------------
    evidence_capture_enabled: bool = Field(
        default=False,
        description=(
            "Enable extended evidence capture: populate rows_scanned, bytes_scanned, "
            "queued_ms from engine stats, and collect EXPLAIN plans where supported. "
            "Safe to leave False in local/test profiles with no live engine."
        ),
    )
    # Maximum length (chars) for EXPLAIN plan artifacts stored in QueryEngineMetadata.
    # Plans are truncated to this length to keep artifact size bounded.
    explain_plan_max_chars: int = Field(
        default=4096,
        gt=0,
        le=65536,
        description="Maximum characters of EXPLAIN plan text stored in evidence artifacts.",
    )

    # ---------------------------------------------------------------------------
    # Non-Trino production profile gate
    #
    # Trino is the ONLY validated production query engine.  DuckDB and ClickHouse
    # are available for local benchmarking and experimental work but CANNOT be
    # selected as production profiles without explicit accepted-parity evidence.
    #
    # To promote a non-Trino engine to a production-accepted profile you must:
    #   1. Complete and record a full W01-W08 governed-query parity run for the
    #      engine (see agent/docs/reports/ for the DuckDB and ClickHouse runs).
    #   2. Provide a mapping manifest file (path supplied via
    #      non_trino_mapping_manifest) that documents the approved source-surface
    #      mapping for the engine.
    #   3. Set accepted_non_trino_profile=True in the deployment configuration
    #      together with a valid non_trino_mapping_manifest path.
    #
    # In staging/production, if engine != 'trino' AND accepted_non_trino_profile
    # is False (or non_trino_mapping_manifest is None), Settings construction
    # raises a ValueError — the deployment is rejected before any query runs.
    #
    # In local/test environments, non-Trino engines are always allowed so that
    # benchmark scripts and local development continue to work without gate bypass.
    #
    # Set via environment variables:
    #   CS2_AGENT_QUERY_ENGINE__ACCEPTED_NON_TRINO_PROFILE=true
    #   CS2_AGENT_QUERY_ENGINE__NON_TRINO_MAPPING_MANIFEST=/path/to/manifest.json
    # ---------------------------------------------------------------------------
    accepted_non_trino_profile: bool = Field(
        default=False,
        description=(
            "Mark a non-Trino engine as an accepted production profile. "
            "Must be True AND non_trino_mapping_manifest must be set to allow "
            "DuckDB or ClickHouse in staging/production. "
            "Defaults to False (blocked). "
            "Local/test environments are never blocked regardless of this setting."
        ),
    )
    non_trino_mapping_manifest: Path | None = Field(
        default=None,
        description=(
            "Path to the approved source-surface mapping manifest for the selected "
            "non-Trino engine. Required alongside accepted_non_trino_profile=True "
            "to allow DuckDB or ClickHouse in staging/production. "
            "Must reference a file that documents the W01-W08 parity evidence and "
            "source-view mapping used to promote the engine to an accepted profile."
        ),
    )

    # ---------------------------------------------------------------------------
    # DuckDB client bootstrap
    #
    # DuckDbQueryClient connects directly to the Delta tables in OVH Object
    # Storage via the httpfs+delta extensions (no Trino/Hive Metastore hop).
    # The S3 connection (endpoint, credentials, bucket, region) is NOT part of
    # these settings: it is the shared OVH_S3_* environment contract, built
    # into a cs_platform_common LakeSettings by
    # ``lake_settings_from_environment`` (top of this module) when the client connects. The
    # fields here are only the agent's own DuckDB resource bounds and the
    # bootstrap manifest.
    #
    # Host-safety defaults: duckdb_memory_limit defaults to a conservative
    # '1500MB' because DuckDbQueryClient may run on a shared, memory-constrained
    # host; raise it via env for a dedicated benchmark box.
    # ---------------------------------------------------------------------------
    duckdb_memory_limit: str = Field(
        default="1500MB",
        description=(
            "DuckDB SET memory_limit value for the bootstrap connection (e.g. "
            "'1500MB', '6GB'). Defaults conservatively for shared/low-RAM hosts."
        ),
    )
    duckdb_threads: int = Field(
        default=4,
        gt=0,
        le=256,
        description="DuckDB SET threads value for the bootstrap connection.",
    )
    duckdb_temp_directory: Path | None = Field(
        default=None,
        description=(
            "DuckDB SET temp_directory value for spill-to-disk. None leaves "
            "DuckDB's own default in place. Works on both Windows and "
            "container paths -- the client normalizes to a POSIX-style path "
            "before issuing SET so backslash paths do not break the DDL."
        ),
    )
    duckdb_bootstrap_manifest: Path | None = Field(
        default=None,
        description=(
            "Path to a bootstrap-DDL manifest replayed on every new DuckDB base "
            "connection (e.g. CREATE VIEW ... delta_scan(...) statements aliasing "
            "gold table names). Two shapes are accepted: "
            "(1) '.json' (preferred) -- the dependency-ordered INDEX format at "
            "dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json, replayed "
            "per-file (each referenced .sql resolved relative to the manifest's own "
            "directory) in gold -> views -> gold_powerbi_base -> gold_powerbi_views "
            "-> contract_views order, skipping gold_ml_gated entries; or "
            "(2) '.sql' (legacy) -- a single hand-authored/assembled script. Both "
            "shapes are replayed statement-by-statement via a comment- and "
            "string-literal-aware splitter (a ';' inside a '--'/'/* */' comment or "
            "a quoted literal is never a false statement boundary, and a script's "
            "final statement needs no trailing ';'); a failing statement raises a "
            "clear error naming the source file and statement index. A None path, "
            "a missing file, or a file containing only blank lines/comments is a "
            "no-op -- the client must never block waiting on the manifest to exist."
        ),
    )

    def non_trino_production_gate(self, environment: str) -> tuple[bool, list[str]]:
        """Single source of truth for the non-Trino production gate decision.

        Returns ``(blocked, missing_fields)`` where ``blocked=True`` means the
        engine is not permitted in the given ``environment``.

        The gate fires only when ALL of the following are true:
          - ``engine`` is not ``'trino'``
          - ``environment`` is in ``_PRODUCTION_ENVIRONMENTS`` (staging or production)
          - ``accepted_non_trino_profile`` is False **OR** ``non_trino_mapping_manifest``
            is None (i.e. the caller has not supplied both required evidence fields)

        When the gate does NOT fire (trino engine, non-production env, or full evidence
        supplied), returns ``(False, [])``.

        ``missing_fields`` lists the names of the fields that must be configured to
        satisfy the gate; it is empty when ``blocked=False``.

        ``environment`` is passed as a parameter because ``QueryEngineSettings`` is a
        ``SettingsGroup`` and does not itself hold the top-level ``environment`` value —
        that field lives on the parent ``Settings`` object.

        All three enforcement layers (Settings construction-time validator,
        ``create_query_engine_client`` runtime guard, and ``_query_engine_health``
        fail-safe) call this method for the boolean decision and missing-fields list.
        """
        if self.engine == "trino" or environment not in _PRODUCTION_ENVIRONMENTS:
            return False, []
        gate_ok = self.accepted_non_trino_profile and self.non_trino_mapping_manifest is not None
        if gate_ok:
            return False, []
        missing: list[str] = []
        if not self.accepted_non_trino_profile:
            missing.append("accepted_non_trino_profile=True")
        if self.non_trino_mapping_manifest is None:
            missing.append("non_trino_mapping_manifest=<path-to-manifest>")
        return True, missing


class CacheSettings(SettingsGroup):
    enabled: bool = True
    base_dir: Path = Path(".cache/cs2-analytics-agent")
    # DISPLAY-ONLY. The registry singleton no longer has a TTL (it
    # is a process-lifetime cache invalidated only by catalog checksum change)
    # and no longer consults ``enabled`` -- both lazy Settings reads were the
    # L2 -> L4 upward dependency that was removed. This field still feeds the
    # SEMANTIC_REGISTRY layer entry on the /health cache report
    # (operations._cache_health); setting it changes no runtime behaviour.
    semantic_registry_ttl_seconds: int = Field(default=0, ge=0)
    semantic_registry_disk_cap_mb: int = Field(default=25, ge=0, le=1024)
    # Both layers are now WIRED at the composition root
    # (composition.build_planner threads this CacheSettings into the compiler
    # and the context selector) but ship DISABLED: TTL 0 is each cache
    # module's documented per-layer off switch (the compiler/planner report
    # CacheStatus.DISABLED and never create entries). Enabling a layer is a
    # pure config act -- set CS2_AGENT_CACHE__SCOPED_CONTEXT_TTL_SECONDS /
    # CS2_AGENT_CACHE__COMPILED_QUERY_TTL_SECONDS to a positive value; no code
    # change required. The pre-wiring defaults (3600 / 86400) remain the
    # suggested operator values; they are NOT the shipped defaults because
    # activating two previously-unreachable caches by default would silently
    # change production behaviour.
    scoped_context_ttl_seconds: int = Field(default=0, ge=0)
    compiled_query_ttl_seconds: int = Field(default=0, ge=0)
    compiled_query_disk_cap_mb: int = Field(default=100, ge=0, le=2048)
    result_ttl_seconds: int = Field(default=300, ge=0)
    static_result_ttl_seconds: int = Field(default=3600, ge=0)
    health_ttl_seconds: int = Field(default=60, ge=0)
    health_disk_cap_mb: int = Field(default=25, ge=0, le=1024)
    provider_metadata_ttl_seconds: int = Field(default=2592000, ge=0)
    total_disk_cap_mb: int = Field(default=1024, ge=0, le=4096)
    result_disk_cap_mb: int = Field(default=512, ge=0, le=2048)
    cleanup_interval_seconds: int = Field(default=3600, gt=0)
    result_row_cap: int = Field(default=1000, gt=0, le=10000)
    # Maximum number of in-process result-cache entries (LRU eviction when full).
    # Each entry holds a MetricResult (rows + metadata); keep this bounded.
    # Default 256 is a safe ceiling for most workloads; lower if payloads are large.
    # Set CS2_AGENT_CACHE__RESULT_CACHE_MAX_ENTRIES=<n> to override.
    result_cache_max_entries: int = Field(
        default=256,
        gt=0,
        le=10000,
        description=(
            "Maximum number of entries in the in-process result cache "
            "(LRU eviction after this limit). In-process only; resets on restart."
        ),
    )
    # ---------------------------------------------------------------------------
    # Cache capacity caps for the remaining in-process singletons
    #
    # CompiledQueryCache, ScopedContextCache, and ProviderMetadataCache were each
    # constructed as module-level singletons with a hardcoded ``max_entries``
    # default (512 / 256 / 32 respectively -- see compiled_query_cache.py:283,
    # scoped_context_cache.py:214, provider_metadata_cache.py:146). Those
    # defaults were previously ORPHANED from settings entirely: there was no
    # CacheSettings field to override them, so an operator could not raise or
    # lower the cap without editing source. These three fields close that gap.
    #
    # Because each singleton is constructed once at import time (before any
    # Settings object exists), these values are NOT read at construction time.
    # Instead, ``composition.reconfigure_caches()`` applies them to the already
    # -constructed singletons in place (mutating ``max_entries`` on the existing
    # object, never replacing it) after Settings has loaded. Call sites:
    # ``composition.build_executor`` and ``composition.build_planner`` --the
    # shared composition-root entry points used by every governed surface.
    # ---------------------------------------------------------------------------
    compiled_query_max_entries: int = Field(
        default=512,
        gt=0,
        le=10000,
        description=(
            "Maximum number of entries in the in-process compiled-query cache "
            "(LRU eviction after this limit). Applied via "
            "composition.reconfigure_caches() after Settings loads."
        ),
    )
    scoped_context_max_entries: int = Field(
        default=256,
        gt=0,
        le=10000,
        description=(
            "Maximum number of entries in the in-process scoped-context cache "
            "(LRU eviction after this limit). Applied via "
            "composition.reconfigure_caches() after Settings loads."
        ),
    )
    provider_metadata_max_entries: int = Field(
        default=32,
        gt=0,
        le=10000,
        description=(
            "Maximum number of entries in the in-process provider-metadata cache "
            "(LRU eviction after this limit). Applied via "
            "composition.reconfigure_caches() after Settings loads."
        ),
    )


class MemoryFindingsSettings(SettingsGroup):
    findings_dir: Path = Path("artifacts/findings")
    session_ttl_seconds: int = Field(default=86400, gt=0)
    findings_retention_days: int = Field(default=30, ge=0, le=90)
    findings_disk_cap_mb: int = Field(default=512, ge=0, le=4096)
    debug_prompt_capture_enabled: bool = False
    debug_prompt_ttl_seconds: int = Field(default=86400, ge=0)
    redaction_mode: Literal["strict", "balanced", "debug"] = "strict"
    deletion_behavior: Literal["tombstone", "hard_delete"] = "tombstone"


class ObservabilitySettings(SettingsGroup):
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    audit_sink: Literal["stdout", "file", "disabled"] = "stdout"
    structured_log_format: Literal["json", "text"] = "json"
    request_id_header: str = "x-request-id"
    log_dir: Path = Path("artifacts/logs")
    log_retention_days: int = Field(
        default=14,
        ge=0,
        le=90,
        description=(
            "Reported-only retention target surfaced on the /health "
            "'logs' StorageHealth entry (operations._path_health). No "
            "deletion job or timed rotation consumes this value -- actual "
            "on-disk survival is governed by log_max_file_mb x "
            "RotatingFileHandler backupCount when audit_sink='file', or by "
            "the Docker json-file logging driver's max-size/max-file "
            "options (deploy/docker-compose.yml) when audit_sink='stdout' "
            "(the production default). See "
            "docs/audit-retention-decision.md for the full analysis."
        ),
    )
    log_disk_cap_mb: int = Field(default=256, ge=0, le=2048)
    log_max_file_mb: int = Field(default=25, gt=0, le=512)
    sensitive_key_patterns: tuple[str, ...] = (
        "api_key",
        "authorization",
        "bearer",
        "cookie",
        "dsn",
        "password",
        "secret",
        "token",
    )
    # Maximum length for audit free-text fields (refusal_reason, clarification_reason, extras).
    # Values longer than this cap are truncated before logging.
    audit_free_text_max_len: int = Field(default=512, gt=0, le=4096)
    # Maximum length for health-check diagnostic failure messages.
    # Raw exception text is never emitted; this caps the redacted suffix.
    health_diagnostic_max_len: int = Field(default=256, gt=0, le=2048)
    # Gates the OPTIONAL boot guard that refuses to start unless
    # `resolve_app_version()` (logging_config.py) reports provenance
    # "released". DEFAULTS OFF deliberately: any plain source checkout and
    # CI's source-tree test run have no `_build_info.py` stamp at all
    # (provenance "unknown") -- ungated, this flag would brick every dev
    # checkout. This task only plumbs the flag through
    # `enforce_release_boot_guard` (logging_config.py); wiring it into an
    # actual startup path is deliberately deferred to a later task once real
    # deploy-time gating exists, so enabling it today has no effect anywhere
    # in the running app.
    require_released_app_version: bool = False


class SecuritySettings(SettingsGroup):
    # Auth modes:
    #   "local"        — no API key required; access guarded by host-level local_only check.
    #                    NOT safe for externally reachable deployments.
    #   "api_key"      — API key required for all protected routes.
    #   "disabled"     — no auth guard; local development only. Rejected at Settings
    #                    construction time in staging and production environments.
    #   "trusted_local" — local_only check is the sole auth gate; documented trusted-LAN mode.
    #                     Valid only when local_only=True and environment is local/test.
    #                     Rejected at Settings construction in staging/production.
    auth_mode: Literal["local", "api_key", "disabled", "trusted_local"] = "local"
    api_key: SecretStr | None = None
    local_only: bool = True
    # CORS: set cors_enabled=True and list allowed_origins to wire CORS middleware.
    # By default CORS is disabled. In staging/production, enable CORS only when the
    # API is accessed cross-origin (e.g., a SPA on a different domain). If CORS is
    # not needed, leave cors_enabled=False — the middleware will not be mounted.
    # allowed_origins must be set when cors_enabled=True; wildcard ("*") is not
    # accepted in production (use explicit origins).
    cors_enabled: bool = False
    allowed_origins: tuple[str, ...] = ("http://localhost", "http://127.0.0.1")
    # CORS allowed methods/headers: previously hardcoded literal lists
    # inline in the CORSMiddleware call in interfaces/api.py. Only applied when
    # cors_enabled=True. Defaults reproduce the earlier inline lists
    # byte-for-byte.
    cors_allow_methods: tuple[str, ...] = ("GET", "POST")
    cors_allow_headers: tuple[str, ...] = (
        "Content-Type",
        "x-api-key",
        "Authorization",
        "x-request-id",
    )
    # API docs exposure: when enable_api_docs=True the /docs, /redoc, and
    # /openapi.json routes are served by FastAPI. Defaults to True in local/test
    # environments and False in staging/production. Set explicitly via env var
    # CS2_AGENT_SECURITY__ENABLE_API_DOCS to override the per-environment default.
    enable_api_docs: bool | None = None  # None → derive from environment at app construction
    mcp_enabled: bool = False
    web_session_cookie_name: str = "cs2_agent_session"
    web_session_max_age_seconds: int = Field(default=43200, gt=0, le=604800)
    web_session_same_site: Literal["lax", "strict", "none"] = "lax"
    # Admission-time hostile-input gate (input_gate.detect_hostile_chars),
    # threaded into MetricPlanner / DashboardDesignTool via composition.build_planner
    # and interfaces.api._build_dashboard_tool; SafeMetricMcpTools reads these
    # directly off Settings.security. "off" reproduces earlier behaviour
    # (no admission check) for rollback.
    hostile_input_rejection: Literal["reject", "off"] = "reject"
    hostile_input_marker_run_len: int = Field(default=4, ge=2, le=20)
    hostile_input_reject_non_ascii: bool = True
    # Per-identity inbound rate limit on the billable LLM routes
    # (/ask always; /dashboards/design only when scope='ask_and_dashboard').
    # The missing control behind cost/DoS (OWASP LLM10). The limiter is always
    # constructed; rate_limit_enabled=False just gates whether it is ever
    # consulted, restoring earlier behavior exactly (never 429s).
    rate_limit_enabled: bool = True
    rate_limit_max_requests: int = Field(default=30, ge=1)
    rate_limit_window_seconds: int = Field(default=60, ge=1)
    rate_limit_scope: Literal["ask_only", "ask_and_dashboard"] = "ask_and_dashboard"
    # Number of FixedWindowRateLimiter.check() calls
    # between opportunistic full stale-entry sweeps
    # (rate_limit._SWEEP_THRESHOLD's earlier hardcoded default). Keeps the
    # common per-request path O(1); a lower value sweeps more often at extra
    # CPU cost, a higher value delays memory reclamation for one-shot
    # identities that never return. Threaded into FixedWindowRateLimiter via
    # interfaces.api.create_app -- the module constant remains as the
    # fallback default for any caller that constructs the limiter directly.
    rate_limit_sweep_threshold: int = Field(
        default=10_000,
        ge=1,
        description=(
            "Number of FixedWindowRateLimiter.check() calls between "
            "opportunistic full stale-entry sweeps "
            "(rate_limit._SWEEP_THRESHOLD default)."
        ),
    )
    # Version suffix baked into the fixed HMAC key
    # rate_limit.hash_identity_secret uses to derive a rate-limit IDENTITY
    # token from a caller-supplied credential
    # (rate_limit._IDENTITY_HMAC_KEY's "identity_v1" suffix, earlier
    # hardcoded). Rotating this mints a brand-new key -- every existing
    # identity token derived from a credential changes immediately, so treat
    # a rotation as a deliberate reset (a caller mid-window at rotation time
    # gets a fresh window under the new token), not a routine tweak.
    rate_limit_identity_hmac_key_version: str = Field(
        default="v1",
        min_length=1,
        description=(
            "Version suffix for rate_limit's fixed identity-derivation HMAC "
            "key (rate_limit._IDENTITY_HMAC_KEY default 'v1'). Rotate to "
            "invalidate every existing rate-limit identity token derived "
            "from a credential."
        ),
    )
    # User-facing opaque message shown by every
    # governed surface (MetricPlanner, DashboardDesignTool,
    # SafeMetricMcpTools) when it refuses to reveal why a request was
    # rejected (input_gate.GENERIC_OPAQUE_MESSAGE's earlier hardcoded
    # value, imported here as the default so this field reproduces it
    # byte-for-byte). Every consuming surface is threaded this value from
    # Settings.security instead of importing the module constant directly --
    # tests that import input_gate.GENERIC_OPAQUE_MESSAGE for comparison
    # still see the identical default string unless an operator overrides
    # this field.
    generic_opaque_message: str = Field(
        default=GENERIC_OPAQUE_MESSAGE,
        min_length=1,
        description=(
            "Opaque, information-free message shown to a caller when a "
            "governed surface refuses to reveal why a request was rejected "
            "(input_gate.GENERIC_OPAQUE_MESSAGE default)."
        ),
    )


class SemanticRegistrySettings(SettingsGroup):
    include_staged_metrics: bool = False


# ---------------------------------------------------------------------------
# Retrieval settings: metric-match scoring + scoped-context size limits
#
# These fields expose knobs that were previously hardcoded module-level
# constants / inline literals with no Settings/env/YAML path:
#   - min_query_match_score / exact_query_match_score mirror
#     semantic_registry.registry.MIN_QUERY_MATCH_SCORE / EXACT_QUERY_MATCH_SCORE
#     (registry.py:27-28) -- module constants remain as the byte-for-byte
#     backward-compatible defaults for any caller that constructs a
#     ``SemanticMetricRegistry`` directly without going through
#     ``get_registry()`` / Settings.
#   - scoped_context_limit mirrors planner.select_prompt_context's
#     ``limit: int = 5`` default (the planner's `/ask` scoped-context size).
#   - dashboard_context_limit mirrors dashboard_tool._prompt_context_for_request's
#     hardcoded ``limit=10`` (the dashboard design/preview scoped-context size).
#
# RELOCATION (accepted behaviour change): the two
# match-score fields no longer reach the registry through a lazy Settings read
# inside get_registry() -- that read was an L2 -> L4 upward dependency and is
# gone. The composition roots (interfaces.api.create_app,
# interfaces.cli._load_settings, interfaces.mcp.create_mcp_server) push these
# values into the singleton via configure_registry() BEFORE first use. Any
# process that reaches get_registry() WITHOUT one of those boot points gets
# the module constants -- where the earlier lazy read would have
# honoured CS2_AGENT_RETRIEVAL__MIN_QUERY_MATCH_SCORE /
# CS2_AGENT_RETRIEVAL__EXACT_QUERY_MATCH_SCORE anywhere. The env/YAML/init
# precedence below is unchanged; only the CONSUMER of these two fields moved.
# ---------------------------------------------------------------------------


class RetrievalSettings(SettingsGroup):
    """Metric-match scoring and scoped-context size knobs for retrieval.

    Note: ``min_query_match_score`` / ``exact_query_match_score``
    are consumed ONLY at the composition roots, which push them into the
    registry singleton via ``configure_registry()`` before the first
    ``get_registry()``. ``get_registry()`` itself never reads Settings.
    """

    min_query_match_score: int = Field(
        default=2,
        ge=0,
        le=1000,
        description=(
            "Minimum keyword-overlap score for a metric to be considered a query "
            "match (semantic_registry.registry.MIN_QUERY_MATCH_SCORE default). "
            "Applied to the registry singleton via configure_registry() at the "
            "composition roots -- get_registry() does not read it."
        ),
    )
    exact_query_match_score: int = Field(
        default=10,
        ge=1,
        le=1000,
        description=(
            "Score assigned when a metric's normalized name/synonym/id is an exact "
            "substring of the normalized query (registry.EXACT_QUERY_MATCH_SCORE "
            "default). Must be >= min_query_match_score. Applied via "
            "configure_registry() at the composition roots."
        ),
    )
    scoped_context_limit: int = Field(
        default=5,
        gt=0,
        le=200,
        description=(
            "Maximum number of metrics in the planner's scoped prompt context "
            "for one /ask question (planner.select_prompt_context limit default)."
        ),
    )
    dashboard_context_limit: int = Field(
        default=10,
        gt=0,
        le=200,
        description=(
            "Maximum number of metrics in the dashboard-design scoped prompt "
            "context (dashboard_tool._prompt_context_for_request limit default)."
        ),
    )

    @model_validator(mode="after")
    def _validate_score_ordering(self) -> RetrievalSettings:
        if self.exact_query_match_score < self.min_query_match_score:
            raise ValueError(
                "retrieval.exact_query_match_score "
                f"({self.exact_query_match_score}) must be >= "
                f"retrieval.min_query_match_score ({self.min_query_match_score})."
            )
        return self


# ---------------------------------------------------------------------------
# Metric validation policy settings, in two profiles
#
# ``MetricValidationPolicy`` (validator.py) has always been a plain,
# unwired dataclass -- every call site either accepted its hardcoded pydantic
# field defaults or hand-built one inline (dashboard_tool.py, dashboard_
# preview.py each hardcoded ``MetricValidationPolicy(require_time_window=
# False)``; the query/planner path never passed a policy at all, falling
# back to the class defaults). None of these limits were reachable from
# Settings/env vars.
#
# This settings group no longer MIRRORS validator.py's class defaults:
# an earlier change made it read them directly from
# ``MetricValidationPolicy.model_fields`` (single source of truth), so the
# "query" profile reproduces the policy class byte-for-byte by construction.
# The ``dashboard`` profile keeps its own settings-level default of
# ``require_time_window=False`` -- the one deliberate difference dashboards
# have always required, since a single dashboard-design pass builds many
# widgets and no per-widget time window is supplied at design time.
#
# Both profiles are independently tunable via env vars:
#   CS2_AGENT_VALIDATION__QUERY__...
#   CS2_AGENT_VALIDATION__DASHBOARD__...
# e.g. CS2_AGENT_VALIDATION__DASHBOARD__MAX_UNBOUNDED_RESULT_LIMIT=10
#
# ``DashboardValidationProfileSettings`` overrides ``require_time_window``'s
# *field default* (not just an instance-level default_factory value) so that
# an env override touching only OTHER dashboard fields (e.g. only setting
# ``CS2_AGENT_VALIDATION__DASHBOARD__MAX_UNBOUNDED_RESULT_LIMIT``) still
# resolves ``require_time_window`` from this subclass's own False default --
# pydantic-settings validates the partial nested-env dict against the
# field's annotated type, which uses that type's own class-level field
# defaults, not a sibling ``default_factory`` instance. A default_factory
# override alone would silently revert to True whenever any other dashboard
# field was set via env.
# ---------------------------------------------------------------------------


# Defaults for MetricValidationProfileSettings are read from the
# domain policy class's own field defaults -- the single source of truth --
# so this settings group can never drift from ``MetricValidationPolicy``.
_POLICY_FIELD_DEFAULTS = {
    name: field.default for name, field in MetricValidationPolicy.model_fields.items()
}


class MetricValidationProfileSettings(SettingsGroup):
    """One profile's configurable safety limits.

    Defaults come from ``MetricValidationPolicy.model_fields`` (validator.py)
    via ``_POLICY_FIELD_DEFAULTS`` above -- ``composition.build_validation_policy``
    converts this group back into that policy, so the default query profile
    round-trips to the policy class byte-for-byte by construction. The
    ``gt``/``le`` bounds below intentionally mirror the policy's Field bounds;
    tests/test_settings_and_entrypoints.py pins that agreement.
    """

    require_time_window: bool = _POLICY_FIELD_DEFAULTS["require_time_window"]
    max_unbounded_result_limit: int = Field(
        default=_POLICY_FIELD_DEFAULTS["max_unbounded_result_limit"], gt=0, le=1000
    )
    max_filter_list_values: int = Field(
        default=_POLICY_FIELD_DEFAULTS["max_filter_list_values"], gt=0, le=500
    )
    max_filter_string_value_length: int = Field(
        default=_POLICY_FIELD_DEFAULTS["max_filter_string_value_length"], gt=0, le=2000
    )


class DashboardValidationProfileSettings(MetricValidationProfileSettings):
    """Dashboard profile: identical limits, but time windows are not required.

    Dashboard widgets are designed without a per-widget time window (the
    dashboard-design/preview flow has never required one -- see
    dashboard_tool.py / dashboard_preview.py history). This subclass changes
    ONLY the field default for ``require_time_window``; all other limits
    stay identical to the query profile.
    """

    require_time_window: bool = False


class ValidationSettings(SettingsGroup):
    """Metric validation policy, wired as two independently tunable profiles.

    ``query`` governs the planner/compiler path (interactive `/ask` queries);
    ``dashboard`` governs the dashboard design + preview paths.
    """

    query: MetricValidationProfileSettings = Field(
        default_factory=MetricValidationProfileSettings
    )
    dashboard: DashboardValidationProfileSettings = Field(
        default_factory=DashboardValidationProfileSettings
    )


# ---------------------------------------------------------------------------
# Policy strategy layer profile selection
# ---------------------------------------------------------------------------


class PolicySettings(SettingsGroup):
    """Policy-strategy profile selection.

    Each field selects, by name, one entry from a literal registry dict in
    ``cs2_analytics_agent.policy`` (``CONTEXT_SELECTORS`` /
    ``ANSWER_COMPOSERS``); ``composition.build_context_selector`` /
    ``build_answer_composer`` resolve the name to the concrete object.
    """

    planner_context_selector: str = "planner_default"
    planner_answer_composer: str = "planner_default"


# ---------------------------------------------------------------------------
# Answer-composition suggestion lists
#
# Mirrors the three named metric-id suggestion tuples previously hardcoded as
# module-level constants in ``planner.py`` (``TEAM_METRIC_SUGGESTIONS`` /
# ``PLAYER_METRIC_SUGGESTIONS`` / ``HIDDEN_MEMORY_METRIC_SUGGESTIONS``,
# planner.py:119-133). Each default below reproduces the earlier hardcoded
# list byte-for-byte; the module constants remain in place as the fallback
# defaults for any caller that invokes the clarification helpers directly
# without going through ``MetricPlanner`` / Settings.
# ---------------------------------------------------------------------------


class AnswerCompositionSettings(SettingsGroup):
    """Named fallback-suggestion lists surfaced by the planner's answer composer."""

    team_metric_suggestions: tuple[str, ...] = Field(
        default=(
            "team.combat_round_win_rate",
            "team.economy_buy_conversion_rate",
            "team.objective_conversion_rate",
        ),
        min_length=1,
        max_length=MAX_CLARIFICATION_OPTION_COUNT,
        description=(
            "Fallback metric-id suggestions offered when an ambiguous 'best team' "
            "question needs clarification (planner.TEAM_METRIC_SUGGESTIONS default). "
            "Bounded to MAX_CLARIFICATION_OPTION_COUNT because every entry flows "
            "unchanged into ClarificationRequest.options, which is hard-capped at "
            "the same constant -- a longer list would pass Settings() construction "
            "but crash the /ask clarification path at runtime."
        ),
    )
    player_metric_suggestions: tuple[str, ...] = Field(
        default=(
            "player.opening_success_rate",
            "player.trade_success_rate",
            "player.utility_flash_impact",
        ),
        min_length=1,
        max_length=MAX_CLARIFICATION_OPTION_COUNT,
        description=(
            "Fallback metric-id suggestions offered when an ambiguous 'best player' "
            "question needs clarification (planner.PLAYER_METRIC_SUGGESTIONS default). "
            "Bounded to MAX_CLARIFICATION_OPTION_COUNT -- see team_metric_suggestions."
        ),
    )
    hidden_memory_metric_suggestions: tuple[str, ...] = Field(
        default=(
            "player.opening_success_rate",
            "player.utility_flash_impact",
            "team.combat_round_win_rate",
        ),
        min_length=1,
        max_length=MAX_CLARIFICATION_OPTION_COUNT,
        description=(
            "Fallback metric-id suggestions offered when a question implies hidden "
            "long-term memory (planner.HIDDEN_MEMORY_METRIC_SUGGESTIONS default). "
            "Bounded to MAX_CLARIFICATION_OPTION_COUNT -- see team_metric_suggestions."
        ),
    )


# ---------------------------------------------------------------------------
# Interface response status/exit-code maps
#
# These were previously hardcoded literal dicts inline in
# interfaces/api.py (_planner_response / _dashboard_design_response) and
# interfaces/cli.py (_planner_exit_code). Externalizing them makes the
# HTTP-status / CLI-exit-code contract YAML-tunable without a code change.
# Defaults reproduce the earlier inline literals byte-for-byte. A
# YAML/env override that drops a required status key fails Settings
# construction immediately (fail-fast), instead of raising KeyError on the
# first request that hits the missing status.
# ---------------------------------------------------------------------------

_REQUIRED_PLANNER_STATUS_KEYS: frozenset[str] = frozenset(
    {
        "answered",
        "clarification_requested",
        "refused",
        "validation_failed",
        "execution_failed",
        "provider_failed",
        "input_rejected",
    }
)
_REQUIRED_DASHBOARD_STATUS_KEYS: frozenset[str] = frozenset(
    {"designed", "clarification_requested", "refused", "provider_failed"}
)


class InterfaceSettings(SettingsGroup):
    """HTTP status-code maps (API) and CLI exit-code map for interface responses."""

    planner_status_codes: dict[str, int] = Field(
        default_factory=lambda: {
            "answered": 200,
            "clarification_requested": 200,
            "refused": 400,
            "validation_failed": 400,
            "execution_failed": 503,
            "provider_failed": 502,
            # A generic-failure code, deliberately NOT 400/403 --
            # a distinct 4xx would let a caller fingerprint the admission-time
            # hostile-input gate by status code alone (the fully-opaque-channel
            # requirement covers HTTP status, not just the response body).
            "input_rejected": 500,
        },
        description=(
            "HTTP status code returned by POST /ask for each PlannerRunResult.status "
            "(interfaces.api._planner_response). Every key in _REQUIRED_PLANNER_STATUS_KEYS "
            "must be present."
        ),
    )
    dashboard_status_codes: dict[str, int] = Field(
        default_factory=lambda: {
            "designed": 200,
            "clarification_requested": 200,
            "refused": 400,
            "provider_failed": 502,
        },
        description=(
            "HTTP status code returned by POST /dashboards/design for each "
            "DashboardDesignRunResult.status (interfaces.api._dashboard_design_response)."
        ),
    )
    cli_planner_exit_codes: dict[str, int] = Field(
        default_factory=lambda: {
            "refused": 2,
            "validation_failed": 2,
            "execution_failed": 4,
            "provider_failed": 5,
        },
        description=(
            "Process exit code returned by `cs2-agent ask` for each non-answered/"
            "non-clarification PlannerRunResult.status (interfaces.cli._planner_exit_code). "
            "Any status not present in this map falls back to cli_planner_default_exit_code."
        ),
    )
    cli_planner_default_exit_code: int = Field(
        default=1,
        description="Fallback CLI exit code for any planner status not in cli_planner_exit_codes.",
    )

    @model_validator(mode="after")
    def _validate_status_maps_complete(self) -> InterfaceSettings:
        missing_planner = _REQUIRED_PLANNER_STATUS_KEYS - self.planner_status_codes.keys()
        if missing_planner:
            raise ValueError(
                "interfaces.planner_status_codes is missing required status keys: "
                f"{sorted(missing_planner)}"
            )
        missing_dashboard = _REQUIRED_DASHBOARD_STATUS_KEYS - self.dashboard_status_codes.keys()
        if missing_dashboard:
            raise ValueError(
                "interfaces.dashboard_status_codes is missing required status keys: "
                f"{sorted(missing_dashboard)}"
            )
        return self


# ---------------------------------------------------------------------------
# Session context retention and disable settings
# ---------------------------------------------------------------------------


class SessionContextSettings(SettingsGroup):
    """Visible session / follow-up context contract configuration.

    Context injected into planner prompts is stateless and request-scoped:
    the client passes prior turns explicitly in each request; nothing is stored
    server-side between requests.  These settings govern bounds and the global
    disable switch.

    Retention:  context lives only for the duration of a single ``/ask`` call.
    The server does NOT persist turns between requests.  Clients that want
    multi-turn behaviour must pass ``prior_context`` in each request explicitly.

    Reset:      send ``clear_session=true`` (or omit ``prior_context``) to
    start a fresh interaction with no inherited context.

    Disable:    set ``CS2_AGENT_SESSION_CONTEXT__ENABLED=false`` to refuse any
    ``prior_context`` supplied by clients.  The planner will receive only the
    current question and the registry context, with no session turns at all.
    """

    enabled: bool = True
    # Maximum number of prior turns the server will accept from a client request.
    # Turns beyond this limit are silently dropped (oldest-first) so that prompt
    # size remains bounded regardless of what the client sends.
    max_turns_per_request: int = Field(
        default=5, gt=0, le=20, description="Maximum prior turns accepted per /ask request."
    )
    # Maximum total characters of turn content (summed across all accepted turns)
    # that will be forwarded to the planner prompt.  Individual turns are already
    # bounded by MAX_QUESTION_LEN (2000 chars) via SessionTurn.content_redacted;
    # this is an additional ceiling on the aggregate injected into a single prompt.
    max_total_context_chars: int = Field(
        default=4000,
        gt=0,
        le=40000,
        description="Maximum aggregate characters of prior-turn content forwarded to the planner.",
    )


class Settings(SettingsGroup):
    app_name: str = "cs2-analytics-agent"
    environment: Literal["local", "test", "staging", "production"] = "local"
    provider: ProviderSettings = Field(default_factory=ProviderSettings)
    dashboard_provider: DashboardProviderSettings = Field(
        default_factory=DashboardProviderSettings
    )
    query_engine: QueryEngineSettings = Field(default_factory=QueryEngineSettings)
    cache: CacheSettings = Field(default_factory=CacheSettings)
    memory_findings: MemoryFindingsSettings = Field(default_factory=MemoryFindingsSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)
    security: SecuritySettings = Field(default_factory=SecuritySettings)
    semantic_registry: SemanticRegistrySettings = Field(default_factory=SemanticRegistrySettings)
    # Session context retention / disable settings
    session_context: SessionContextSettings = Field(default_factory=SessionContextSettings)
    # Metric validation policy, two profiles: query (planner/compiler) + dashboard
    # (design/preview, require_time_window=False).
    validation: ValidationSettings = Field(default_factory=ValidationSettings)
    # Policy-strategy profile selection (ContextSelector / AnswerComposer).
    policy: PolicySettings = Field(default_factory=PolicySettings)
    # Metric-match scoring + scoped-context size knobs.
    retrieval: RetrievalSettings = Field(default_factory=RetrievalSettings)
    # Answer-composition fallback suggestion lists.
    answer_composition: AnswerCompositionSettings = Field(
        default_factory=AnswerCompositionSettings
    )
    # HTTP status-code maps + CLI exit-code map for interface responses.
    interfaces: InterfaceSettings = Field(default_factory=InterfaceSettings)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Wire an optional YAML config file into the settings source chain.

        Precedence (highest to lowest): ``init_settings`` (explicit constructor
        kwargs) > ``env_settings`` (``CS2_AGENT_*`` / aliased env vars) >
        ``dotenv_settings`` (``.env`` file) > YAML file > ``file_secret_settings``
        > code-level field defaults. This matches pydantic-settings' standard
        "earlier source wins" convention -- sources are tried in the returned
        order and the first source to supply a given field wins.

        The YAML file path is read from the ``CS2_AGENT_CONFIG_FILE`` environment
        variable, defaulting to ``config/agent.yaml`` (relative to the process
        working directory). The file is entirely optional: when it does not
        exist, ``YamlConfigSettingsSource`` returns an empty mapping and every
        field falls through to the next source / code default -- booting without
        a YAML file is a no-op, not an error. An out-of-bounds value *in* the
        YAML file still fails Settings construction with the same pydantic
        ``ValidationError`` any other source would raise (e.g. a
        ``retrieval.scoped_context_limit`` of 0 or a validation profile limit
        outside its Field bounds).
        """
        config_file = os.environ.get("CS2_AGENT_CONFIG_FILE", "config/agent.yaml")
        yaml_settings = YamlConfigSettingsSource(settings_cls, yaml_file=config_file)
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            yaml_settings,
            file_secret_settings,
        )

    @model_validator(mode="after")
    def _validate_non_trino_engine_in_production(self) -> Settings:
        """Reject non-Trino engines in staging/production without accepted-profile evidence.

        DuckDB and ClickHouse are not validated production query engines.  They are
        permitted for local/benchmark/experimental work but MUST NOT be selected in
        staging or production unless:
          1. ``query_engine.accepted_non_trino_profile`` is explicitly set to True, AND
          2. ``query_engine.non_trino_mapping_manifest`` points to an evidence file.

        Both conditions must be met together.  Either one alone is insufficient.
        This mirrors the pattern: fail-fast at Settings construction so that a
        misconfigured deployment is rejected before any governed query executes.

        Local and test environments are never blocked — benchmark scripts and
        development workflows continue to work without additional configuration.
        """
        qe = self.query_engine
        blocked, missing = qe.non_trino_production_gate(self.environment)
        if blocked:
            raise ValueError(
                f"engine={qe.engine!r} is not an accepted production query engine in "
                f"{self.environment!r}. "
                "Trino is the validated production baseline. "
                "To promote a non-Trino engine to production you must supply: "
                f"{', '.join(missing)}. "
                "See docs/reports/query_engine_evaluation.md for the acceptance criteria "
                "and required W01-W08 parity evidence."
            )
        return self

    @model_validator(mode="after")
    def _validate_production_auth(self) -> Settings:
        """Reject insecure auth modes and weak/placeholder API keys in staging/production.

        In staging and production only auth_mode='local' and auth_mode='api_key' are
        permitted.  Both 'disabled' and 'trusted_local' are rejected unconditionally —
        they are local/test-only convenience modes and must not reach a production
        deployment regardless of local_only.
        """
        if self.environment not in _PRODUCTION_ENVIRONMENTS:
            return self
        sec = self.security
        # 'disabled' is not permitted in staging/production — it removes the auth
        # guard entirely. Reject it unconditionally, regardless of local_only.
        if sec.auth_mode == "disabled":
            raise ValueError(
                f"auth_mode='disabled' is not permitted in {self.environment!r}. "
                "Use auth_mode='api_key' with a strong randomly generated key."
            )
        # 'trusted_local' is not permitted in staging/production; it is a
        # local/test-only convenience mode.
        if sec.auth_mode == "trusted_local":
            raise ValueError(
                f"auth_mode='trusted_local' is not permitted in {self.environment!r}. "
                "Use auth_mode='api_key' with a strong randomly generated key."
            )
        # In staging/production the deployment must always require an API key
        # unless local_only is True AND auth_mode is explicitly 'local' — but
        # even then, local_only can only protect a localhost-bound listener, not
        # an externally-reachable one. We therefore validate the key whenever
        # api_key is present or auth would be enforced.
        key_required = sec.auth_mode == "api_key" or not sec.local_only
        if not key_required:
            # local_only=True with auth_mode='local' in production:
            # no API key is formally required by the auth guard, so we skip key
            # strength checks (the guard itself still applies the local_only
            # host-check). This matches the existing local-proxy pattern.
            return self
        configured = sec.api_key
        if configured is None:
            raise ValueError(
                f"CS2_AGENT_SECURITY__API_KEY must be set in {self.environment!r} when "
                "API key auth is required. Generate one with: "
                "python -c \"import secrets; print(secrets.token_urlsafe(32))\""
            )
        raw = configured.get_secret_value()
        if raw.lower() in _KNOWN_PLACEHOLDER_API_KEYS:
            raise ValueError(
                f"CS2_AGENT_SECURITY__API_KEY contains a known placeholder value in "
                f"{self.environment!r}. Generate a real secret with: "
                "python -c \"import secrets; print(secrets.token_urlsafe(32))\""
            )
        if len(raw) < _MIN_API_KEY_LENGTH:
            raise ValueError(
                f"CS2_AGENT_SECURITY__API_KEY is too short ({len(raw)} chars) for "
                f"{self.environment!r}. Use at least {_MIN_API_KEY_LENGTH} characters. "
                "Generate one with: "
                "python -c \"import secrets; print(secrets.token_urlsafe(32))\""
            )
        return self

    @model_validator(mode="after")
    def _validate_debug_prompt_capture_not_in_production(self) -> Settings:
        """Reject debug prompt capture in staging/production.

        ``memory_findings.debug_prompt_capture_enabled`` persists raw prompt
        payloads to disk for local debugging. Enabling it in staging or
        production would capture (and retain) potentially sensitive governed
        query traffic outside the normal audit/redaction path. Fail fast at
        Settings construction rather than allowing it to be silently enabled
        in a deployed environment.
        """
        if (
            self.environment in _PRODUCTION_ENVIRONMENTS
            and self.memory_findings.debug_prompt_capture_enabled
        ):
            raise ValueError(
                "memory_findings.debug_prompt_capture_enabled=True is not "
                f"permitted in {self.environment!r}. Debug prompt capture is a "
                "local/test-only diagnostic aid and must not be enabled in "
                "staging or production."
            )
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
