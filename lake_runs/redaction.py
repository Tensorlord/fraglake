"""Replace the run's secret values in text before it is written anywhere.

The values are known exactly (they are in the environment of the container), so this is an exact
string replacement: raw, quoted for a SQL literal, and the password inside the database URL.
"""

from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import unquote, urlsplit

REDACTED = "***"
SECRET_VARIABLES = (
    "OVH_S3_ACCESS_KEY_ID",
    "OVH_S3_SECRET_ACCESS_KEY",
    "PLATFORM_PG_PASSWORD",
    "IDENTITY_RESOLUTION_POSTGRES_DSN",
)
_DSN_VARIABLE = "IDENTITY_RESOLUTION_POSTGRES_DSN"


class Redactor:
    def __init__(self, environ: Mapping[str, str]) -> None:
        values = [environ.get(name, "") for name in SECRET_VARIABLES]
        password = urlsplit(environ.get(_DSN_VARIABLE, "")).password
        if password:
            values += [password, unquote(password)]
        variants = {variant for v in values for variant in (v, v.strip(), v.replace("'", "''"))}
        # Longest first: a value that contains another one is replaced whole.
        self._values = sorted(filter(None, variants), key=len, reverse=True)

    def __call__(self, text: str) -> str:
        for value in self._values:
            text = text.replace(value, REDACTED)
        return text

    def __repr__(self) -> str:
        return "Redactor()"
