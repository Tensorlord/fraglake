"""Where the artifact store is and the key that reaches it.

The endpoint and the bucket come from the consumer's configuration file and are passed in; the
two key variables come from the environment (on the home server the secret file
``/etc/cs-platform/ml-artifacts.env``). Nothing has a default: a missing or malformed value fails
closed naming the variable or the setting, never a value. Keys are held as ``Secret``.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

from cs_platform_common.redaction import EnvironmentView, Secret

__all__ = [
    "ACCESS_KEY_ID_VAR",
    "REQUIRED_VARS",
    "SECRET_ACCESS_KEY_VAR",
    "StoreSettings",
    "StoreSettingsError",
]

ACCESS_KEY_ID_VAR = "ML_ARTIFACTS_ACCESS_KEY_ID"
SECRET_ACCESS_KEY_VAR = "ML_ARTIFACTS_SECRET_ACCESS_KEY"
REQUIRED_VARS = (ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR)
_SCHEMES = frozenset({"http", "https"})
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_KEY = re.compile(r"[\x21-\x7e]+")


class StoreSettingsError(RuntimeError):
    """A store setting or key variable is missing or malformed; the message never holds a value."""


def _endpoint(value: object) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise StoreSettingsError("store endpoint is missing or has surrounding whitespace")
    parts = urlsplit(value.rstrip("/"))
    try:
        port_ok = parts.port is None or parts.port > 0
    except ValueError:
        port_ok = False
    if (
        parts.scheme not in _SCHEMES
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or parts.path
        or parts.query
        or parts.fragment
        or not port_ok
    ):
        raise StoreSettingsError(
            "store endpoint must be http(s)://HOST[:PORT] without path, query or user-info"
        )
    return f"{parts.scheme}://{parts.netloc.lower()}"


def _bucket(value: object) -> str:
    if not isinstance(value, str) or _BUCKET.fullmatch(value) is None:
        raise StoreSettingsError("store bucket is not 3-63 characters of a-z, 0-9, '.' and '-'")
    return value


@dataclass(frozen=True)
class StoreSettings:
    """Endpoint, bucket and key of the artifact store; no default for any of them."""

    endpoint_url: str
    bucket: str
    access_key_id: Secret
    secret_access_key: Secret

    @classmethod
    def from_environment(
        cls,
        *,
        endpoint_url: str,
        bucket: str,
        environ: Mapping[str, str] | None = None,
    ) -> StoreSettings:
        """Settings from the configured endpoint and bucket and the two key variables.

        ``environ`` defaults to ``os.environ``; tests pass an explicit mapping.

        Raises:
            StoreSettingsError: naming every missing variable, or the malformed setting.
        """
        view = EnvironmentView(os.environ if environ is None else environ)
        endpoint, name = _endpoint(endpoint_url), _bucket(bucket)
        missing = [variable for variable in REQUIRED_VARS if not view.get(variable, "").strip()]
        if missing:
            raise StoreSettingsError(
                "Missing required artifact store environment variable(s): " + ", ".join(missing)
            )
        malformed = [
            variable for variable in REQUIRED_VARS if _KEY.fullmatch(view[variable]) is None
        ]
        if malformed:
            raise StoreSettingsError(
                "Artifact store key variable(s) hold whitespace or control characters: "
                + ", ".join(malformed)
            )
        return cls(
            endpoint_url=endpoint,
            bucket=name,
            access_key_id=Secret(view[ACCESS_KEY_ID_VAR]),
            secret_access_key=Secret(view[SECRET_ACCESS_KEY_VAR]),
        )
