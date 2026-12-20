"""Hand-maintained MAJOR.MINOR for cs2-metric-compiler.

The full distribution version is ``VERSION_BASE.<PATCH>`` where PATCH is
auto-assigned by CI from the commit count of this package's shipped source
tree -- never edit a patch component here. Bump VERSION_BASE deliberately
when this distribution's PUBLIC API changes (the api-surface gate fails the
PR otherwise): MINOR for additions/backward-compatible changes, MAJOR once
the API is declared stable enough to leave 0.x.

Bumped 0.1 -> 0.2 for the merge (origin/main into
the integration branch): the merge adds ``COMPILER_VERSION`` and the
``version=`` parameter on ``compute_compiler_source_checksum`` (the
label mechanism, ported from the deleted L4-side module).
"""

VERSION_BASE = "0.2"
