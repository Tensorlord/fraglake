"""Hand-maintained MAJOR.MINOR for cs2-metric-contracts.

The full distribution version is ``VERSION_BASE.<PATCH>`` where PATCH is
auto-assigned by CI from the commit count of this package's shipped source
tree -- never edit a patch component here. Bump VERSION_BASE deliberately
when this distribution's PUBLIC API changes (the api-surface gate fails the
PR otherwise): MINOR for additions/backward-compatible changes, MAJOR once
the API is declared stable enough to leave 0.x.
"""

VERSION_BASE = "0.1"
