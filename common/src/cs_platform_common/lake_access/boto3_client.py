"""boto3 S3 client arguments derived from validated lake settings.

``boto3_client_kwargs(settings)`` returns the keyword arguments for
``boto3.client("s3", **boto3_client_kwargs(settings))``:

    endpoint_url, aws_access_key_id, aws_secret_access_key, region_name
    config  botocore ``Config(signature_version="s3v4", s3={"addressing_style": "path"})``

SigV4 is what OVH Object Storage accepts; path addressing keeps the bucket in the URL path, so the
client never needs a ``<bucket>.<endpoint>`` DNS name (delta-rs and DuckDB use path style too).

The mapping is a ``RedactedOptions``: ``repr``/``str`` mask the two credential values; item
access and ``**kwargs`` unpacking see the real values. ``botocore`` is an optional extra and is
imported inside the function, so importing this module needs neither boto3 nor botocore.
"""

from __future__ import annotations

from typing import Any

from cs_platform_common.lake_access.settings import LakeSettings
from cs_platform_common.redaction import RedactedOptions

__all__ = ["BOTO3_SECRET_KEYS", "boto3_client_kwargs"]

BOTO3_SECRET_KEYS = frozenset({"aws_access_key_id", "aws_secret_access_key"})

_SIGNATURE_VERSION = "s3v4"
_ADDRESSING_STYLE = "path"


def boto3_client_kwargs(settings: LakeSettings) -> RedactedOptions:
    """Return keyword arguments for ``boto3.client("s3", ...)`` built from ``settings``.

    Raises:
        ImportError: ``botocore`` is not installed (install the ``boto3`` extra).
    """
    if not isinstance(settings, LakeSettings):
        raise TypeError(f"settings must be a LakeSettings, got {type(settings).__name__}")
    try:
        from botocore.config import Config
    except ImportError as exc:
        raise ImportError(
            "boto3_client_kwargs needs botocore: install cs-platform-common[boto3]"
        ) from exc
    kwargs: dict[str, Any] = {
        "endpoint_url": settings.endpoint_url,
        "aws_access_key_id": settings.access_key_id.reveal(),
        "aws_secret_access_key": settings.secret_access_key.reveal(),
        "region_name": settings.region,
        "config": Config(
            signature_version=_SIGNATURE_VERSION, s3={"addressing_style": _ADDRESSING_STYLE}
        ),
    }
    return RedactedOptions(kwargs, secret_keys=BOTO3_SECRET_KEYS)
