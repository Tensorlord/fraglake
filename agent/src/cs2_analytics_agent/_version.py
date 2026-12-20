"""Hand-maintained MAJOR.MINOR for cs2-analytics-agent.

The full distribution version is ``VERSION_BASE.<PATCH>`` where PATCH is
auto-assigned by CI from the commit count of this package's shipped source
tree (``agent/src``) -- never edit a patch component here. Bump VERSION_BASE
deliberately when this distribution's PUBLIC API changes (the api-surface
gate fails the PR otherwise): MINOR for additions/backward-compatible
changes, MAJOR once the API is declared stable enough to leave 0.x.

Bumped 0.1 -> 0.2 for Phase 9, which adds the public
``registry_expectation`` module and the boot-time registry-drift assertion
that every governed surface now runs.

Bumped 0.2 -> 0.3 for the merge (origin/main into
the integration branch): the merge brings the additive public surface
into L4 -- ``logging_config.AppVersion`` / ``AppVersionProvenance`` /
``resolve_app_version`` / ``enforce_release_boot_guard``,
``ObservabilitySettings.require_released_app_version``, and
``operations.OperationalHealth``'s ``app_version`` /
``app_version_provenance`` fields.

Bumped 0.3 -> 0.4: the DuckDB client's lake connection moves to
the shared ``OVH_S3_*`` contract (cs-platform-common). The eight
``QueryEngineSettings.minio_*`` fields are removed (no aliases) and
``settings.lake_settings_from_environment`` is added.

Bumped 0.4 -> 0.5: the safety-gate profiles (``policy.SAFETY_GATES``,
``composition.build_safety_gate``, the ``safety_gate`` constructor arguments
and the three ``PolicySettings.*_safety_gate`` settings), the shared
unsafe-question patterns and the ``suspicious_question`` audit event are
removed.
"""

VERSION_BASE = "0.5"
