"""Operational health and storage status helpers for the VPS runtime."""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from pydantic import Field

from cs2_analytics_agent.health_cache import (  # noqa: F401
    build_health_cache_key,
    get_health_cache,
    reset_health_cache,
)
from cs2_analytics_agent.logging_config import AppVersionProvenance, resolve_app_version
from cs2_analytics_agent.provider_metadata_cache import (  # noqa: F401
    build_provider_metadata_cache_key,
    get_provider_metadata_cache,
    reset_provider_metadata_cache,
)
from cs2_analytics_agent.query_engine import QueryEngineHealthResult, create_query_engine_executor
from cs2_analytics_agent.settings import ProviderSettings, Settings
from cs2_metric_contracts.contracts import BaseContract, CacheLayer, CacheMetadata, CacheStatus
from cs2_semantic_registry import get_registry

_logger = logging.getLogger(__name__)

# Short timeout (seconds) for the model-metadata live fetch.
# Kept tight so the health endpoint degrades gracefully when the provider is unreachable.
_PROVIDER_METADATA_FETCH_TIMEOUT: float = 5.0


class RegistryHealth(BaseContract):
    status: Literal["pass", "fail"]
    version: str | None = None
    checksum: str | None = None
    metric_count: int | None = None
    families: tuple[str, ...] = ()
    failure: str | None = None


class ProviderHealth(BaseContract):
    status: Literal["pass", "warn", "fail"]
    provider: str
    host: str
    model: str
    api_key_configured: bool
    ollama_cloud_configured: bool
    timeout_seconds: int
    streaming: bool
    failure: str | None = None
    # Non-sensitive model metadata fetched live from the provider (e.g. context_length,
    # parameter_size, quantization_level).  None when the fetch is unavailable, disabled,
    # or the provider is offline.  Secrets, prompts, and per-user data are NEVER stored here.
    model_metadata: dict[str, Any] | None = None


class QueryEngineHealth(BaseContract):
    status: Literal["pass", "fail", "not_run"]
    selected_engine: str
    dialect: str
    catalog: str
    schema_name: str
    host: str
    port: int
    timeout_seconds: int
    max_rows: int
    semantic_contract_surface: str
    external_check: QueryEngineHealthResult | None = None
    failure: str | None = None


class CacheHealth(BaseContract):
    status: Literal["pass", "warn", "disabled"]
    enabled: bool
    base_dir: str
    cleanup_interval_seconds: int
    total_disk_cap_mb: int
    result_row_cap: int
    layers: list[CacheMetadata] = Field(default_factory=list)


class StorageHealth(BaseContract):
    status: Literal["pass", "warn", "fail"]
    name: str
    path: str
    exists: bool
    writable: bool
    disk_cap_mb: int | None = None
    retention_days: int | None = None
    failure: str | None = None


class RedactionHealth(BaseContract):
    status: Literal["pass", "warn", "fail"]
    mode: str
    raw_prompt_capture_enabled: bool
    debug_prompt_ttl_seconds: int
    sensitive_key_pattern_count: int


class OperationalHealth(BaseContract):
    status: Literal["pass", "warn", "fail"]
    mode: str
    external_checks: Literal["run", "not_run"]
    # Plan Phase 4, D6: the running process's own app version and
    # its provenance discriminator. Defaulted so this additive field is safe
    # against `BaseContract`'s `extra="forbid"` (the single construction site
    # below always supplies both explicitly; the default only protects any
    # latent direct construction, e.g. in tests). The provenance MUST travel
    # alongside the version number -- a `dev` build's version string
    # (`0.1.1.dev3+gabcdef1`) can still *look* like a plausible release to an
    # operator skimming just the number, so `app_version` alone would be
    # insufficient for the "what am I actually running" question this
    # endpoint exists to answer.
    app_version: str = "unknown"
    app_version_provenance: AppVersionProvenance = "unknown"
    registry: RegistryHealth
    provider: ProviderHealth
    query_engine: QueryEngineHealth
    cache: CacheHealth
    storage: list[StorageHealth]
    redaction: RedactionHealth


QueryEngineHealthCheck = Callable[[], QueryEngineHealthResult]


def build_operational_health(
    settings: Settings,
    *,
    run_external_checks: bool = False,
    query_engine_health_check: QueryEngineHealthCheck | None = None,
) -> OperationalHealth:
    """Build redaction-safe operational health for API and CLI surfaces."""
    # Resolved here, at request/CLI-invocation time -- never
    # at import time. `resolve_app_version()` is itself `@cache`d (see
    # logging_config.py), so every call after the first is free; this
    # function is only ever invoked from a live `/health` request or a CLI
    # health command, never from module-import machinery.
    app_version = resolve_app_version()
    registry_health = _registry_health()
    provider_health, provider_meta = _provider_health(
        settings, run_external_checks=run_external_checks
    )
    query_engine_health, health_contract_meta = _query_engine_health(
        settings,
        run_external_checks=run_external_checks,
        query_engine_health_check=query_engine_health_check,
    )
    cache_health = _cache_health(
        settings,
        health_contract_meta=health_contract_meta,
        provider_meta=provider_meta,
    )
    storage_health = _storage_health(settings)
    redaction_health = _redaction_health(settings)
    statuses = [
        registry_health.status,
        provider_health.status,
        query_engine_health.status,
        cache_health.status,
        *(item.status for item in storage_health),
        redaction_health.status,
    ]
    if any(status == "fail" for status in statuses):
        status: Literal["pass", "warn", "fail"] = "fail"
    elif any(status in {"warn", "disabled", "not_run"} for status in statuses):
        status = "warn"
    else:
        status = "pass"
    return OperationalHealth(
        status=status,
        mode=settings.environment,
        external_checks="run" if run_external_checks else "not_run",
        app_version=app_version.version,
        app_version_provenance=app_version.provenance,
        registry=registry_health,
        provider=provider_health,
        query_engine=query_engine_health,
        cache=cache_health,
        storage=storage_health,
        redaction=redaction_health,
    )


def _registry_health() -> RegistryHealth:
    try:
        metadata = get_registry().metadata
    except Exception as exc:
        return RegistryHealth(status="fail", failure=exc.__class__.__name__)
    return RegistryHealth(
        status="pass",
        version=metadata.version,
        checksum=metadata.checksum,
        metric_count=metadata.metric_count,
        families=metadata.families,
    )


def _fetch_provider_model_metadata(
    *,
    host: str,
    model: str,
    api_key: str | None,
    timeout: float = _PROVIDER_METADATA_FETCH_TIMEOUT,
) -> dict[str, Any] | None:
    """Fetch non-sensitive model metadata from the provider via a live HTTP round-trip.

    Issues a POST to ``<host>/api/show`` (the Ollama REST endpoint that returns model
    details: context_length, parameter_size, quantization_level, etc.).  This is the
    genuine network call that the PROVIDER_METADATA cache is meant to amortize — a
    30-day TTL is appropriate because model capabilities change only on redeploy.

    Safe and bounded:
    - Short ``timeout`` (default 5 s); never blocks the health endpoint materially.
    - Never raises — returns None on any failure (timeout, connection error, auth,
      decode error, unsupported endpoint).  The caller degrades gracefully.
    - Secrets are used only for the Authorization header (Bearer token) — they are
      NEVER included in the returned dict or stored in the cache.

    Returned dict keys (subset of what the Ollama /api/show response may contain):
      context_length, parameter_size, quantization_level, format, family.
    Only non-sensitive, stable model-capability fields are extracted and returned.
    The raw response body is NOT cached; only the extracted safe subset is.

    Parameters
    ----------
    host:
        The provider base URL, e.g. "https://ollama.com".
    model:
        The model identifier, e.g. "gpt-oss:120b".
    api_key:
        Optional Bearer token for the Authorization header.  Not included in the
        returned metadata.
    timeout:
        HTTP request timeout in seconds.
    """
    try:
        url = f"{host.rstrip('/')}/api/show"
        payload = json.dumps({"name": model, "verbose": False}).encode()
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                **({"Authorization": f"Bearer {api_key}"} if api_key else {}),
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = json.loads(resp.read().decode("utf-8", errors="replace"))

        # Extract only stable, non-sensitive model-capability fields.
        # NEVER return credentials, prompts, template text, or per-user data.
        details: dict[str, Any] = raw.get("details", {}) if isinstance(raw, dict) else {}
        metadata: dict[str, Any] = {}

        for field in ("parameter_size", "quantization_level", "format", "family"):
            value = details.get(field)
            if isinstance(value, str) and value:
                metadata[field] = value

        # context_length lives at the top level in some Ollama versions.
        model_info = raw.get("model_info", {}) if isinstance(raw, dict) else {}
        ctx = model_info.get("llama.context_length") if isinstance(model_info, dict) else None
        if ctx is None and isinstance(raw, dict):
            params = raw.get("parameters")
            if isinstance(params, dict):
                ctx = params.get("num_ctx")
        if isinstance(ctx, int) and ctx > 0:
            metadata["context_length"] = ctx

        return metadata if metadata else None
    except Exception as exc:
        # Any failure degrades gracefully — the health endpoint must never break
        # when the provider is unreachable, offline, or returns an unexpected response.
        _logger.debug(
            "provider_metadata_fetch_failed host=%s model=%s cause=%s",
            host,
            model,
            type(exc).__name__,
        )
        return None


def _assess_provider_config(
    provider: ProviderSettings,
    environment: str,
) -> tuple[Literal["pass", "warn", "fail"], str | None, bool, bool]:
    """Assess provider configuration and return status, failure, and config flags.

    Extracted from the cheap path and live path of ``_provider_health`` to avoid
    duplicating the ~10-line assessment block.  Pure computation — no I/O.

    Returns
    -------
    (status, failure, api_key_configured, ollama_cloud_configured)
        status:
            "pass" when both Ollama Cloud and API key are configured.
            "fail" in production, "warn" in non-production when either is missing.
        failure:
            Human-readable reason string when status != "pass"; None otherwise.
        api_key_configured:
            True when the provider has a non-None api_key.
        ollama_cloud_configured:
            True when provider.provider == "ollama_cloud" and the host is the
            expected Ollama Cloud base URL.
    """
    api_key_configured: bool = provider.api_key is not None
    ollama_cloud_configured: bool = (
        provider.provider == "ollama_cloud"
        and provider.host.rstrip("/") == "https://ollama.com"
    )
    assessed_status: Literal["pass", "warn", "fail"] = "pass"
    assessed_failure: str | None = None
    if not ollama_cloud_configured:
        assessed_status = "fail" if environment == "production" else "warn"
        assessed_failure = (
            "Ollama Cloud host/provider is not configured for the selected baseline."
        )
    elif not api_key_configured:
        assessed_status = "fail" if environment == "production" else "warn"
        assessed_failure = "Ollama Cloud API key is not configured."
    return assessed_status, assessed_failure, api_key_configured, ollama_cloud_configured


def _provider_health(
    settings: Settings,
    *,
    run_external_checks: bool = True,
) -> tuple[ProviderHealth, CacheMetadata]:
    """Build provider health, serving from the PROVIDER_METADATA cache when valid.

    Returns a ``(ProviderHealth, CacheMetadata)`` pair.  The ``CacheMetadata``
    reflects the cache outcome (HIT / MISS / DISABLED / BYPASSED) and is
    forwarded to ``_cache_health`` so the layers list accurately reports the
    live status.

    When ``run_external_checks=True`` (the full health path):
      On a MISS (or when the cache is disabled), a live HTTP request is made to
      the provider's ``/api/show`` endpoint to fetch model metadata (context_length,
      parameter_size, etc.).  This round-trip is the genuine work that the
      PROVIDER_METADATA cache (30-day TTL) is meant to amortize.  A HIT skips
      the network call entirely and serves the previously-fetched metadata.

      Negative caching is suppressed: when the live fetch fails (returns None),
      the result is NOT stored in the cache so the next run_external_checks=True
      call retries the fetch.  Only a successful fetch (model_metadata is not
      None) is stored.

    When ``run_external_checks=False`` (the cheap path — liveness/readiness probes):
      No network call is made.  ``model_metadata`` is always ``None``.  The
      ``CacheMetadata`` reports ``CacheStatus.BYPASSED`` — consistent with how
      the HEALTH_CONTRACT layer behaves on the cheap path.

    Cache key: ``(provider, host, model)`` — the stable provider identity.
    Secrets (api_key), prompts, raw SQL, and per-user data are NEVER included
    in the key or stored in the cache (sensitive-data boundary).
    """
    provider = settings.provider
    cache = settings.cache
    ttl_seconds = cache.provider_metadata_ttl_seconds
    cache_enabled = cache.enabled

    # ------------------------------------------------------------------
    # Cheap path (liveness / readiness probes): run_external_checks=False
    #
    # No network call is made.  The PROVIDER_METADATA cache is not consulted
    # (a cache HIT/MISS label implies a real or potential network round-trip
    # occurred, which would be misleading here).  model_metadata is left as
    # None.  The layer is reported as BYPASSED — the same convention used by
    # _query_engine_health / _cache_health for the cheap path.
    # ------------------------------------------------------------------
    if not run_external_checks:
        cheap_status, cheap_failure, api_key_configured, ollama_cloud_configured = (
            _assess_provider_config(provider, settings.environment)
        )
        result = ProviderHealth(
            status=cheap_status,
            provider=provider.provider,
            host=provider.host,
            model=provider.model,
            api_key_configured=api_key_configured,
            ollama_cloud_configured=ollama_cloud_configured,
            timeout_seconds=provider.timeout_seconds,
            streaming=provider.streaming,
            failure=cheap_failure,
            model_metadata=None,
        )
        meta = CacheMetadata(
            layer=CacheLayer.PROVIDER_METADATA,
            status=CacheStatus.BYPASSED,
            ttl_seconds=ttl_seconds,
        )
        return result, meta

    key = build_provider_metadata_cache_key(
        provider=provider.provider,
        host=provider.host,
        model=provider.model,
    )
    pm_cache = get_provider_metadata_cache()

    # Consult the cache when enabled and TTL > 0.
    if cache_enabled and ttl_seconds > 0:
        cached = pm_cache.get(key, ttl_seconds=ttl_seconds)
        if cached is not None:
            age = pm_cache.age_seconds(key, ttl_seconds=ttl_seconds)
            meta = CacheMetadata(
                layer=CacheLayer.PROVIDER_METADATA,
                status=CacheStatus.HIT,
                cache_age_seconds=round(age) if age is not None else None,
                ttl_seconds=ttl_seconds,
            )
            return cached, meta

    # Build the live result (run_external_checks=True, cache MISS or disabled).
    live_status, live_failure, api_key_configured, ollama_cloud_configured = (
        _assess_provider_config(provider, settings.environment)
    )

    # Live fetch of model metadata — the genuine network round-trip that the
    # PROVIDER_METADATA cache (30-day TTL) is designed to amortize.
    # On a HIT the cache returns the previously-fetched metadata and this call
    # is skipped entirely.  On a MISS (or when caching is disabled) we fetch
    # now; if the fetch fails we degrade gracefully (model_metadata=None) and
    # the health endpoint continues to return a valid ProviderHealth.
    # The api_key is used ONLY for the Authorization header — it is NEVER
    # included in the returned metadata or stored in the cache.
    api_key_value = provider.api_key.get_secret_value() if provider.api_key is not None else None
    model_metadata = _fetch_provider_model_metadata(
        host=provider.host,
        model=provider.model,
        api_key=api_key_value,
    )

    result = ProviderHealth(
        status=live_status,
        provider=provider.provider,
        host=provider.host,
        model=provider.model,
        api_key_configured=api_key_configured,
        ollama_cloud_configured=ollama_cloud_configured,
        timeout_seconds=provider.timeout_seconds,
        streaming=provider.streaming,
        failure=live_failure,
        model_metadata=model_metadata,
    )

    # Store in cache only when enabled, TTL > 0, AND the fetch succeeded.
    #
    # Negative caching is suppressed: a transient fetch failure (model_metadata
    # is None) must NOT be cached — pinning None for a 30-day TTL would prevent
    # the feature from recovering after the provider comes back online.  Only a
    # successful fetch (model_metadata is not None) warrants a cache store so
    # that subsequent HIT calls avoid redundant network round-trips.
    #
    # In all cases (success or failure) the status is labeled:
    #   MISS     — live attempt was made (cache enabled/TTL > 0), regardless of
    #              whether the fetch succeeded and was stored.
    #   DISABLED — cache disabled (cache.enabled=False or TTL <= 0).
    if cache_enabled and ttl_seconds > 0:
        if model_metadata is not None:
            pm_cache.set(key, result)
        miss_status = CacheStatus.MISS
    else:
        miss_status = CacheStatus.DISABLED

    meta = CacheMetadata(
        layer=CacheLayer.PROVIDER_METADATA,
        status=miss_status,
        ttl_seconds=ttl_seconds,
    )
    return result, meta


def _query_engine_health(
    settings: Settings,
    *,
    run_external_checks: bool,
    query_engine_health_check: QueryEngineHealthCheck | None,
) -> tuple[QueryEngineHealth, CacheMetadata]:
    query_settings = settings.query_engine
    status: Literal["pass", "fail", "not_run"] = "not_run"
    external_check: QueryEngineHealthResult | None = None
    failure: str | None = None

    # Non-Trino engines require accepted-profile evidence in staging/production.
    # Report fail-safe immediately — before any external check — so that a
    # misconfigured production deployment cannot execute governed queries.
    # (The primary guard is the Settings construction-time validator; this check
    # protects any code path that builds an operations.py health report without
    # going through a full Settings construction, e.g. in integration tests that
    # inject QueryEngineSettings directly.)
    blocked, _missing = query_settings.non_trino_production_gate(settings.environment)
    if blocked:
        status = "fail"
        failure = (
            f"engine={query_settings.engine!r} is not an accepted production query "
            f"engine in {settings.environment!r}. "
            "Trino is the validated production baseline. "
            "Set accepted_non_trino_profile=True and supply a non_trino_mapping_manifest "
            "to enable a non-Trino production profile."
        )
        # Gate fires before any cache interaction — always BYPASSED.
        _gated_meta = CacheMetadata(
            layer=CacheLayer.HEALTH_CONTRACT,
            status=CacheStatus.BYPASSED,
            ttl_seconds=settings.cache.health_ttl_seconds,
            invalidation_reason="engine/settings change or failed check retry",
        )
        return (
            QueryEngineHealth(
                status=status,
                selected_engine=query_settings.engine,
                dialect=query_settings.dialect.value,
                catalog=query_settings.catalog,
                schema_name=query_settings.schema_name,
                host=query_settings.host,
                port=query_settings.port,
                timeout_seconds=query_settings.timeout_seconds,
                max_rows=query_settings.max_rows,
                semantic_contract_surface=query_settings.semantic_contract_surface,
                external_check=None,
                failure=failure,
            ),
            _gated_meta,
        )

    if run_external_checks:
        # ------------------------------------------------------------------
        # HEALTH_CONTRACT cache layer
        #
        # Cache sits AFTER the non-Trino production gate (above) so that a
        # gated engine is never served a cached PASS.
        #
        # TTL semantics: health_ttl_seconds <= 0 means "do not cache" (always
        # live-check).  Caching also requires cache.enabled=True.
        # ------------------------------------------------------------------
        cache_settings = settings.cache
        ttl = cache_settings.health_ttl_seconds
        cache_enabled = cache_settings.enabled and ttl > 0

        health_cache = get_health_cache()
        profile_key = build_health_cache_key(
            engine=query_settings.engine,
            host=query_settings.host,
            port=query_settings.port,
            catalog=query_settings.catalog,
            schema_name=query_settings.schema_name,
        )

        # Probe cache before running live check.
        cached_result = health_cache.get(profile_key, ttl_seconds=ttl) if cache_enabled else None

        if cached_result is not None:
            # HIT: return cached result; check_health() is NOT invoked.
            external_check = cached_result
            status = external_check.status
            age = health_cache.age_seconds(profile_key, ttl_seconds=ttl)
            cache_meta_status = CacheStatus.HIT
            cache_age = int(age) if age is not None else None
        else:
            # MISS: run live check, store result if cache is enabled.
            try:
                check = query_engine_health_check
                if check is None:
                    check = create_query_engine_executor(
                        query_settings,
                        health_diagnostic_max_len=settings.observability.health_diagnostic_max_len,
                    ).check_health
                external_check = check()
                status = external_check.status
                if cache_enabled:
                    health_cache.set(profile_key, external_check)
            except Exception as exc:
                status = "fail"
                failure = exc.__class__.__name__
            cache_meta_status = CacheStatus.MISS if cache_enabled else CacheStatus.DISABLED
            cache_age = None
    else:
        cache_meta_status = CacheStatus.BYPASSED
        cache_age = None
        ttl = settings.cache.health_ttl_seconds

    # Build the HEALTH_CONTRACT CacheMetadata for the external_check path.
    # When run_external_checks=False, we still produce a BYPASSED marker
    # (consistent with the _cache_health() layer summary).
    health_contract_meta = CacheMetadata(
        layer=CacheLayer.HEALTH_CONTRACT,
        status=cache_meta_status if run_external_checks else CacheStatus.BYPASSED,
        ttl_seconds=settings.cache.health_ttl_seconds,
        cache_age_seconds=cache_age,
        invalidation_reason="engine/settings change or failed check retry",
    )

    return (
        QueryEngineHealth(
            status=status,
            selected_engine=query_settings.engine,
            dialect=query_settings.dialect.value,
            catalog=query_settings.catalog,
            schema_name=query_settings.schema_name,
            host=query_settings.host,
            port=query_settings.port,
            timeout_seconds=query_settings.timeout_seconds,
            max_rows=query_settings.max_rows,
            semantic_contract_surface=query_settings.semantic_contract_surface,
            external_check=external_check,
            failure=failure,
        ),
        health_contract_meta,
    )


def _cache_health(
    settings: Settings,
    *,
    health_contract_meta: CacheMetadata | None = None,
    provider_meta: CacheMetadata | None = None,
) -> CacheHealth:
    """Build the cache health report.

    Parameters
    ----------
    health_contract_meta:
        The HEALTH_CONTRACT CacheMetadata emitted by ``_query_engine_health``.
        When supplied (HIT/MISS/DISABLED), it replaces the default BYPASSED
        placeholder so the layers list accurately reflects the cache outcome.
        When None (e.g. callers that do not pass it), falls back to BYPASSED.
    provider_meta:
        The PROVIDER_METADATA CacheMetadata emitted by ``_provider_health``.
        When supplied (HIT/MISS/DISABLED), it replaces the default BYPASSED
        placeholder so the layers list accurately reflects the cache outcome.
        When None (e.g. callers that do not pass it), falls back to BYPASSED.
    """
    cache = settings.cache
    if not cache.enabled:
        status: Literal["pass", "warn", "disabled"] = "disabled"
    elif cache.result_disk_cap_mb > cache.total_disk_cap_mb:
        status = "warn"
    else:
        status = "pass"

    # Use the live health-contract metadata if available, otherwise BYPASSED.
    resolved_health_meta = health_contract_meta or CacheMetadata(
        layer=CacheLayer.HEALTH_CONTRACT,
        status=CacheStatus.BYPASSED,
        ttl_seconds=cache.health_ttl_seconds,
        disk_cap_mb=cache.health_disk_cap_mb,
        invalidation_reason="engine/settings change or failed check retry",
    )

    # Use the live provider-metadata cache outcome if available, otherwise BYPASSED.
    resolved_provider_meta = provider_meta or CacheMetadata(
        layer=CacheLayer.PROVIDER_METADATA,
        status=CacheStatus.BYPASSED,
        ttl_seconds=cache.provider_metadata_ttl_seconds,
        invalidation_reason="findings retention cleanup",
    )

    return CacheHealth(
        status=status,
        enabled=cache.enabled,
        base_dir=str(cache.base_dir),
        cleanup_interval_seconds=cache.cleanup_interval_seconds,
        total_disk_cap_mb=cache.total_disk_cap_mb,
        result_row_cap=cache.result_row_cap,
        layers=[
            CacheMetadata(
                layer=CacheLayer.SEMANTIC_REGISTRY,
                status=CacheStatus.BYPASSED,
                ttl_seconds=cache.semantic_registry_ttl_seconds,
                disk_cap_mb=cache.semantic_registry_disk_cap_mb,
                invalidation_reason="registry checksum/app version change",
            ),
            CacheMetadata(
                layer=CacheLayer.SCOPED_CONTEXT,
                status=CacheStatus.BYPASSED,
                ttl_seconds=cache.scoped_context_ttl_seconds,
                disk_cap_mb=cache.semantic_registry_disk_cap_mb,
                invalidation_reason="registry checksum or session clear",
            ),
            CacheMetadata(
                layer=CacheLayer.COMPILED_QUERY,
                status=CacheStatus.BYPASSED,
                ttl_seconds=cache.compiled_query_ttl_seconds,
                disk_cap_mb=cache.compiled_query_disk_cap_mb,
                invalidation_reason="registry/compiler/dialect/engine profile change",
            ),
            CacheMetadata(
                layer=CacheLayer.RESULT,
                status=CacheStatus.BYPASSED,
                ttl_seconds=cache.result_ttl_seconds,
                disk_cap_mb=cache.result_disk_cap_mb,
                invalidation_reason="data snapshot, semantic contract, auth scope, or manual clear",
            ),
            resolved_health_meta,
            resolved_provider_meta,
        ],
    )


def _storage_health(settings: Settings) -> list[StorageHealth]:
    return [
        _path_health(
            "cache",
            settings.cache.base_dir,
            disk_cap_mb=settings.cache.total_disk_cap_mb,
            retention_days=None,
        ),
        _path_health(
            "findings",
            settings.memory_findings.findings_dir,
            disk_cap_mb=settings.memory_findings.findings_disk_cap_mb,
            retention_days=settings.memory_findings.findings_retention_days,
        ),
        _path_health(
            "logs",
            settings.observability.log_dir,
            disk_cap_mb=settings.observability.log_disk_cap_mb,
            retention_days=settings.observability.log_retention_days,
        ),
    ]


def _path_health(
    name: str,
    path: Path,
    *,
    disk_cap_mb: int | None,
    retention_days: int | None,
) -> StorageHealth:
    try:
        exists = path.exists()
        probe_path = path if exists else path.parent
        writable = probe_path.exists() and _is_writable(probe_path)
        if exists and not path.is_dir():
            return StorageHealth(
                status="fail",
                name=name,
                path=str(path),
                exists=exists,
                writable=False,
                disk_cap_mb=disk_cap_mb,
                retention_days=retention_days,
                failure="path exists but is not a directory",
            )
        status: Literal["pass", "warn", "fail"] = "pass" if exists and writable else "warn"
        failure = None if status == "pass" else "directory missing or not writable"
        return StorageHealth(
            status=status,
            name=name,
            path=str(path),
            exists=exists,
            writable=writable,
            disk_cap_mb=disk_cap_mb,
            retention_days=retention_days,
            failure=failure,
        )
    except OSError as exc:
        return StorageHealth(
            status="fail",
            name=name,
            path=str(path),
            exists=False,
            writable=False,
            disk_cap_mb=disk_cap_mb,
            retention_days=retention_days,
            failure=exc.__class__.__name__,
        )


def _is_writable(path: Path) -> bool:
    if not (path.exists() and path.is_dir()):
        return False
    probe_path = path / f".cs2-agent-write-probe-{uuid4().hex}"
    try:
        with probe_path.open("xb") as probe_file:
            probe_file.write(b"")
        probe_path.unlink()
    except OSError:
        with suppress(OSError):
            probe_path.unlink()
        return False
    return True


def _redaction_health(settings: Settings) -> RedactionHealth:
    status: Literal["pass", "warn", "fail"] = (
        "warn" if settings.memory_findings.debug_prompt_capture_enabled else "pass"
    )
    return RedactionHealth(
        status=status,
        mode=settings.memory_findings.redaction_mode,
        raw_prompt_capture_enabled=settings.memory_findings.debug_prompt_capture_enabled,
        debug_prompt_ttl_seconds=settings.memory_findings.debug_prompt_ttl_seconds,
        sensitive_key_pattern_count=len(settings.observability.sensitive_key_patterns),
    )
