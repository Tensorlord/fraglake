"""Validated settings for the OVH Object Storage (S3-compatible) lake.

OVH is the only target. The contract is five environment variables, read in exactly one place
(``LakeSettings.from_environment``):

    OVH_S3_ENDPOINT_URL        required  host[:port] with or without the ``https://`` scheme
    OVH_S3_ACCESS_KEY_ID       required  secret
    OVH_S3_SECRET_ACCESS_KEY   required  secret
    OVH_S3_BUCKET              required  bucket name (3-63 chars of a-z 0-9 . -)
    OVH_S3_REGION              required  lowercase region id (letters, digits, '-')

All five are required. There is no default for any of them (the region included), no ``http``
endpoint, and no legacy variable alias. The secret
store and the runbook are in ``docs/development.md#configuration-and-secrets`` (AC4).

Endpoint rule (one way, normalised once at construction): the value is either ``https://HOST[:PORT]``
or a bare ``HOST[:PORT]``; one trailing ``/`` is tolerated. Any other scheme (``http://`` included),
a path, query, fragment, user-info, IPv6 literal or a malformed port is rejected. The stored
``endpoint_url`` is always ``https://`` + the lower-cased ``HOST[:PORT]``.

Fail-closed and no leaks: an invalid ``LakeSettings`` cannot be constructed (directly, through
``dataclasses.replace`` or through ``from_environment``). Errors name the variable and the defect
category only, never a value. Secrets are ``Secret`` objects, redacted in ``repr``/``str``/logs, and
the construction path never keeps a raw secret in a frame that can still be on the stack when it
raises (so ``traceback.TracebackException(..., capture_locals=True)`` shows none). "Valid" means
"not malformed", not "accepted by the live endpoint".

Not covered: ``dataclasses.asdict``/``vars`` still give the ``Secret`` objects (whose text is
masked); anything a *caller's* frame holds (for example the environment mapping it passed in) is
outside this module.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from cs_platform_common.redaction import EnvironmentView, Secret

__all__ = [
    "ACCESS_KEY_ID_VAR",
    "BUCKET_VAR",
    "CONTRACT_VARS",
    "ENDPOINT_URL_VAR",
    "REGION_VAR",
    "REQUIRED_VARS",
    "SECRET_ACCESS_KEY_VAR",
    "LakeSettings",
    "LakeSettingsError",
    "describe_configured_variables",
]

ENDPOINT_URL_VAR = "OVH_S3_ENDPOINT_URL"
ACCESS_KEY_ID_VAR = "OVH_S3_ACCESS_KEY_ID"
SECRET_ACCESS_KEY_VAR = "OVH_S3_SECRET_ACCESS_KEY"
BUCKET_VAR = "OVH_S3_BUCKET"
REGION_VAR = "OVH_S3_REGION"

REQUIRED_VARS = (ENDPOINT_URL_VAR, ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR, BUCKET_VAR, REGION_VAR)
# Every contract variable is required; the second name is kept for callers that mean "the whole
# contract" (for example presence reports).
CONTRACT_VARS = REQUIRED_VARS

_RUNBOOK = "docs/development.md#configuration-and-secrets"

_PLACEHOLDER_RE = re.compile(r"<[^>]*>")
_QUOTED_RE = re.compile(r"""^(['"]).*\1$""", re.DOTALL)
_BUCKET_RE = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_REGION_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
_HOST_PORT_RE = re.compile(rf"(?P<host>{_LABEL}(?:\.{_LABEL})*)(?::(?P<port>[0-9]{{1,5}}))?")
_MAX_PORT = 65535


class LakeSettingsError(RuntimeError):
    """A contract variable is missing, or a value is malformed.

    The message names the variable(s) and the defect category only, never a value.
    """


def _blank(value: str) -> bool:
    return not value.strip()


def _common_reasons(name: str, value: str) -> list[str]:
    """Defects shared by every field. Returns text that never contains ``value``."""
    if _blank(value):
        return [f"{name} is blank or whitespace-only"]
    reasons: list[str] = []
    if _PLACEHOLDER_RE.search(value):
        reasons.append(
            f"{name} still contains an unsubstituted '<...>' runbook placeholder "
            "(a copy-paste step was skipped)"
        )
    if _QUOTED_RE.match(value.strip()):
        reasons.append(
            f"{name} is wrapped in quote characters (strip them -- quoting is "
            "EnvironmentFile/shell syntax, not part of the value)"
        )
    if value != value.strip():
        reasons.append(
            f"{name} has leading or trailing whitespace (strip it before setting the variable)"
        )
    return reasons


def _secret_reasons(name: str, value: str) -> list[str]:
    reasons = _common_reasons(name, value)
    if not _blank(value) and any(c.isspace() or not c.isprintable() for c in value.strip()):
        reasons.append(f"{name} contains whitespace or control characters")
    return reasons


def _endpoint_check(name: str, value: str) -> tuple[str, list[str]]:
    """Return ``(normalised https URL or "", defects)`` for the endpoint value."""
    reasons = _common_reasons(name, value)
    if reasons and (
        _blank(value) or _PLACEHOLDER_RE.search(value) or _QUOTED_RE.match(value.strip())
    ):
        return "", reasons
    text = value.strip()
    scheme, separator, remainder = text.partition("://")
    if separator:
        if scheme.lower() != "https":
            reasons.append(
                f"{name} must use the https:// scheme (OVH S3 endpoints are HTTPS-only; "
                "http and every other scheme are rejected)"
            )
            return "", reasons
    else:
        remainder = text
    remainder = remainder.removesuffix("/")
    if not remainder:
        reasons.append(f"{name} has no host after the https:// scheme")
        return "", reasons
    match = _HOST_PORT_RE.fullmatch(remainder)
    if match is None:
        reasons.append(
            f"{name} must be a plain host[:port] (no user-info, path, query, fragment, "
            "IPv6 literal or stray characters)"
        )
        return "", reasons
    port = match.group("port")
    if port is not None and not 1 <= int(port) <= _MAX_PORT:
        reasons.append(f"{name} has a port outside 1-{_MAX_PORT}")
        return "", reasons
    if reasons:
        return "", reasons
    return f"https://{remainder.lower()}", []


def _bucket_reasons(name: str, value: str) -> list[str]:
    reasons = _common_reasons(name, value)
    if not _blank(value) and not _BUCKET_RE.fullmatch(value):
        reasons.append(
            f"{name} contains characters outside the S3 bucket-name charset or is shorter than 3 "
            "/ longer than 63 characters (lowercase letters, digits, '.', '-' only; no '/')"
        )
    return reasons


def _region_reasons(name: str, value: str) -> list[str]:
    reasons = _common_reasons(name, value)
    if not _blank(value) and not _REGION_RE.fullmatch(value):
        reasons.append(f"{name} is outside the region charset (lowercase letters, digits, '-')")
    return reasons


def _field_problems(
    endpoint_url: str, access_key_id: Secret, secret_access_key: Secret, bucket: str, region: str
) -> tuple[str, list[str]]:
    """Validate every field; return ``(normalised endpoint, defect descriptions)``.

    Returns normally (never raises for a malformed value), so the frame that holds the revealed
    secrets is gone before the caller decides to raise.
    """
    endpoint, problems = _endpoint_check(ENDPOINT_URL_VAR, endpoint_url)
    problems.extend(_secret_reasons(ACCESS_KEY_ID_VAR, access_key_id.reveal()))
    problems.extend(_secret_reasons(SECRET_ACCESS_KEY_VAR, secret_access_key.reveal()))
    problems.extend(_bucket_reasons(BUCKET_VAR, bucket))
    problems.extend(_region_reasons(REGION_VAR, region))
    return endpoint, problems


def _type_problems(
    endpoint_url: object,
    access_key_id: object,
    secret_access_key: object,
    bucket: object,
    region: object,
) -> list[str]:
    """Describe wrong-typed fields by variable name and type name; never by value."""
    checks: tuple[tuple[str, object, type | tuple[type, ...]], ...] = (
        (ENDPOINT_URL_VAR, endpoint_url, str),
        (ACCESS_KEY_ID_VAR, access_key_id, (str, Secret)),
        (SECRET_ACCESS_KEY_VAR, secret_access_key, (str, Secret)),
        (BUCKET_VAR, bucket, str),
        (REGION_VAR, region, str),
    )
    return [
        f"{name} must be a string, got {type(value).__name__}"
        for name, value, expected in checks
        if not isinstance(value, expected)
    ]


def _as_secret(value: object) -> Secret:
    """Wrap a str; pass a Secret through; give a wrong-typed value an empty placeholder."""
    if isinstance(value, Secret):
        return value
    return Secret(value if isinstance(value, str) else "")


@dataclass(frozen=True, init=False, repr=False)
class LakeSettings:
    """A validated OVH lake configuration. An instance that violates the contract cannot exist."""

    endpoint_url: str
    access_key_id: Secret = field(repr=False)
    secret_access_key: Secret = field(repr=False)
    bucket: str
    region: str

    def __init__(
        self,
        *,
        endpoint_url: str,
        access_key_id: str | Secret,
        secret_access_key: str | Secret,
        bucket: str,
        region: str,
    ) -> None:
        # Traceback safety: replace the raw secret parameters by Secret objects FIRST, so no
        # frame below this point (including this one) holds a raw secret under any name. Type
        # problems name only the type, never the value.
        wrong_types = _type_problems(endpoint_url, access_key_id, secret_access_key, bucket, region)
        access_key_id = _as_secret(access_key_id)
        secret_access_key = _as_secret(secret_access_key)
        if wrong_types:
            raise LakeSettingsError(
                "OVH S3 settings have a wrong-typed field: "
                + "; ".join(wrong_types)
                + f". See {_RUNBOOK} (AC4)."
            )

        normalised_endpoint, problems = _field_problems(
            endpoint_url, access_key_id, secret_access_key, bucket, region
        )
        if problems:
            raise LakeSettingsError(
                "OVH S3 settings are malformed: " + "; ".join(problems) + f". See {_RUNBOOK} (AC4)."
            )

        object.__setattr__(self, "endpoint_url", normalised_endpoint)
        object.__setattr__(self, "access_key_id", access_key_id)
        object.__setattr__(self, "secret_access_key", secret_access_key)
        object.__setattr__(self, "bucket", bucket)
        object.__setattr__(self, "region", region)

    def __repr__(self) -> str:
        # Hand-written (not the dataclass repr) for two reasons: the secrets are never listed, and
        # it must not raise on an instance whose __init__ is still running or failed (a traceback
        # captured with capture_locals=True calls repr(self) on that frame; Python 3.11 does not
        # guard that call).
        unset = "<unset>"
        return (
            f"{type(self).__name__}("
            f"endpoint_url={getattr(self, 'endpoint_url', unset)!r}, "
            f"bucket={getattr(self, 'bucket', unset)!r}, "
            f"region={getattr(self, 'region', unset)!r})"
        )

    @property
    def endpoint_host(self) -> str:
        """``host[:port]`` of the endpoint, without the scheme."""
        return self.endpoint_url.removeprefix("https://")

    @classmethod
    def from_environment(cls, environ: Mapping[str, str] | None = None) -> LakeSettings:
        """Build settings from the ``OVH_S3_*`` contract variables.

        This is the only place in the package that reads the process environment: ``environ``
        defaults to ``os.environ``; tests and callers pass an explicit mapping instead.
        Surrounding whitespace of each value is stripped; a blank variable counts as missing
        (``OVH_S3_REGION`` included: it has no default).

        Raises:
            LakeSettingsError: naming every missing required variable in one error, or every
                malformed variable (variable and defect category only, never a value).
        """
        # The mapping holds every secret and is a local of this frame for the whole call, so it
        # is hidden behind a view whose repr shows no content.
        environ = EnvironmentView(os.environ if environ is None else environ)
        missing = [name for name in REQUIRED_VARS if _is_blank(environ, name)]
        if missing:
            raise LakeSettingsError(
                "Missing required OVH S3 environment variable(s): "
                f"{', '.join(missing)}. They must be injected from the secret store documented in "
                f"{_RUNBOOK} (AC4), never from a repo-tracked file. VPS: "
                "`set -a; source /etc/cs-platform/ovh-s3.env; set +a`. Workstation: a user-scope "
                "environment variable."
            )
        # Values go straight from the view into the constructor call: no local of this frame ever
        # holds a raw secret.
        return cls(
            endpoint_url=_text(environ, ENDPOINT_URL_VAR),
            access_key_id=_text(environ, ACCESS_KEY_ID_VAR),
            secret_access_key=_text(environ, SECRET_ACCESS_KEY_VAR),
            bucket=_text(environ, BUCKET_VAR),
            region=_text(environ, REGION_VAR),
        )


def _is_blank(environ: Mapping[str, str], name: str) -> bool:
    value = environ.get(name)
    return value is None or (isinstance(value, str) and _blank(value))


def _text(environ: Mapping[str, str], name: str) -> str:
    """The stripped value, ``""`` when unset. A non-str value is passed through unchanged so the
    constructor reports it by variable name and type."""
    value = environ.get(name)
    if value is None:
        return ""
    return value.strip() if isinstance(value, str) else value


def describe_configured_variables(environ: Mapping[str, str]) -> dict[str, bool]:
    """Return ``{variable: is_set}`` for the five contract variables (presence only, no values).

    Always safe to log or print. The mapping is explicit: this function never reads the process
    environment.
    """
    return {name: not _is_blank(environ, name) for name in CONTRACT_VARS}
