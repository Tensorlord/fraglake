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

Unsafe rename: delta-rs refuses a commit on an S3 store without a DynamoDB lock client unless this
flag is set, and OVH has no lock client. Setting it removes the only guard against two concurrent
writers on one table, so it is an explicit keyword argument without a default: every writer states
that it is the single writer (read-only access and ``DeltaTable`` loading do not need it).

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
        allow_unsafe_rename: add ``AWS_S3_ALLOW_UNSAFE_RENAME=true``. Required for commits to an
            existing OVH table; the caller must be the only writer of that table.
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
