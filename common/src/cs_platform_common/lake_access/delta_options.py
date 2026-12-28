"""delta-rs (``deltalake``) storage options derived from validated lake settings.

``storage_options(settings, allow_unsafe_rename=...)`` returns the option mapping for
``deltalake.DeltaTable`` / ``write_deltalake`` / ``DeltaTable.optimize`` etc. against the OVH
Object Storage bucket described by ``LakeSettings``.

Keys (upper-case ``AWS_*``, the shape of the gold resolver's ``get_ovh_storage_options``):

    AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION
    AWS_ALLOW_HTTP                 always ``"false"``: ``LakeSettings`` guarantees an https endpoint
    AWS_S3_ALLOW_UNSAFE_RENAME     ``"true"`` only when ``allow_unsafe_rename`` is set

The mapping is a ``RedactedOptions``: ``repr``/``str`` mask the two credential values, item access,
iteration, ``**options`` and equality see the real values.

Unsafe rename: the flag is an explicit keyword argument without a default, so every caller states
its choice (read-only access and ``DeltaTable`` loading do not need it). With or without it,
deltalake 1.5.1 and 1.7.0 create each log entry with ``If-None-Match: *``; OVH has no DynamoDB lock
client. Several writers may therefore commit to one table where the object store honours that
conditional put and they replace disjoint dates, or each commits against the version it read, with
delta-rs's own commit retries off. Anywhere else a table takes a single writer: of two that replace
the same date, the later can silently replace the earlier one's rows.

Lower-case keys (``endpoint_url``, ``region``, ``allow_http`` ...) are not provided: delta-rs
resolves option names case-insensitively, and path-style addressing is its default. Both spellings
send an identical first request, region and signing scope (checked against a recording
endpoint).
"""

from __future__ import annotations

from cs_platform_common.lake_access.settings import LakeSettings
from cs_platform_common.redaction import RedactedOptions

__all__ = [
    "ACCESS_KEY_ID_KEY",
    "ALLOW_HTTP_KEY",
    "ENDPOINT_URL_KEY",
    "REGION_KEY",
    "SECRET_ACCESS_KEY_KEY",
    "SECRET_OPTION_KEYS",
    "UNSAFE_RENAME_KEY",
    "storage_options",
]

ENDPOINT_URL_KEY = "AWS_ENDPOINT_URL"
ACCESS_KEY_ID_KEY = "AWS_ACCESS_KEY_ID"
SECRET_ACCESS_KEY_KEY = "AWS_SECRET_ACCESS_KEY"
REGION_KEY = "AWS_REGION"
ALLOW_HTTP_KEY = "AWS_ALLOW_HTTP"
UNSAFE_RENAME_KEY = "AWS_S3_ALLOW_UNSAFE_RENAME"

# Values that display paths mask (the access key id is masked too, like the gold resolver does).
SECRET_OPTION_KEYS = frozenset({ACCESS_KEY_ID_KEY, SECRET_ACCESS_KEY_KEY})


def storage_options(settings: LakeSettings, *, allow_unsafe_rename: bool) -> RedactedOptions:
    """Return the delta-rs storage options for ``settings``.

    Args:
        settings: validated lake settings (an invalid instance cannot exist).
        allow_unsafe_rename: add ``AWS_S3_ALLOW_UNSAFE_RENAME=true``. When several writers may
            share a table: see the module docstring.
    """
    if not isinstance(settings, LakeSettings):
        # The type name only: the object might be a duck-typed stand-in holding secrets.
        raise TypeError(f"settings must be a LakeSettings, got {type(settings).__name__}")
    options = {
        ENDPOINT_URL_KEY: settings.endpoint_url,
        ACCESS_KEY_ID_KEY: settings.access_key_id.reveal(),
        SECRET_ACCESS_KEY_KEY: settings.secret_access_key.reveal(),
        REGION_KEY: settings.region,
        # https is guaranteed by LakeSettings, so this is a constant, not a decision.
        ALLOW_HTTP_KEY: "false",
    }
    if allow_unsafe_rename:
        options[UNSAFE_RENAME_KEY] = "true"
    return RedactedOptions(options, secret_keys=SECRET_OPTION_KEYS)
