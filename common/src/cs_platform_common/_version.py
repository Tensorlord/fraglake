"""Hand-maintained MAJOR.MINOR for cs-platform-common.

The full distribution version is ``VERSION_BASE.<PATCH>`` where PATCH is
auto-assigned by the agent release generator (``agent/scripts/release``) from
the commit count of ``common/src``. Never edit a patch component here. Bump
VERSION_BASE deliberately when the package's PUBLIC API changes (the agent
api-surface gate fails the PR otherwise); a metadata-only change that does not
move PATCH (for example an extras edit) also needs a bump.
"""

VERSION_BASE = "0.7"
