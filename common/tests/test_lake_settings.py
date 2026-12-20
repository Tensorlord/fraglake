"""LakeSettings: validation, from_environment, endpoint normalisation and redaction.

Ported from the behaviour pinned by gold/tests/test_ovh_s3_credentials.py (OVH is the only
target; the storage-options adapters are a separate capability). Every value below is a fake.
Expected outcomes follow the contract in docs/planning/shared_platform_primitives_spec.md.
"""

from __future__ import annotations

import copy
import dataclasses
import logging
import traceback
from types import MappingProxyType

import pytest

from cs_platform_common.lake_access import (
    ACCESS_KEY_ID_VAR,
    BUCKET_VAR,
    CONTRACT_VARS,
    ENDPOINT_URL_VAR,
    REGION_VAR,
    REQUIRED_VARS,
    SECRET_ACCESS_KEY_VAR,
    LakeSettings,
    LakeSettingsError,
    describe_configured_variables,
)
from cs_platform_common.redaction import Secret

ENDPOINT = "https://s3.waw.io.cloud.ovh.net"
ACCESS_KEY = "FAKE-ACCESS-KEY-FOR-TEST-ONLY"
SECRET_KEY = "FAKE-SECRET-KEY-FOR-TEST-ONLY"
BUCKET = "example-lake-bucket"
REGION = "waw"


def _env(**overrides: str | None) -> dict[str, str]:
    """A valid contract environment; an override of None removes the variable."""
    env = {
        ENDPOINT_URL_VAR: ENDPOINT,
        ACCESS_KEY_ID_VAR: ACCESS_KEY,
        SECRET_ACCESS_KEY_VAR: SECRET_KEY,
        BUCKET_VAR: BUCKET,
        REGION_VAR: REGION,
    }
    for name, value in overrides.items():
        if value is None:
            env.pop(name, None)
        else:
            env[name] = value
    return env


def _kwargs(**overrides: object) -> dict[str, object]:
    """Valid constructor arguments; each negative case changes exactly one."""
    kwargs: dict[str, object] = {
        "endpoint_url": ENDPOINT,
        "access_key_id": ACCESS_KEY,
        "secret_access_key": SECRET_KEY,
        "bucket": BUCKET,
        "region": REGION,
    }
    kwargs.update(overrides)
    return kwargs


def _build(**overrides: object) -> LakeSettings:
    return LakeSettings(**_kwargs(**overrides))  # type: ignore[arg-type]


def _everything_visible_about(exc: BaseException) -> str:
    rendered = "".join(
        traceback.TracebackException.from_exception(exc, capture_locals=True).format()
    )
    return " ".join([str(exc), repr(exc), repr(exc.args), rendered])


# --- contract --------------------------------------------------------------------------------


def test_contract_variable_names_are_the_ovh_s3_names():
    assert REQUIRED_VARS == (
        "OVH_S3_ENDPOINT_URL",
        "OVH_S3_ACCESS_KEY_ID",
        "OVH_S3_SECRET_ACCESS_KEY",
        "OVH_S3_BUCKET",
        "OVH_S3_REGION",
    )
    assert CONTRACT_VARS == REQUIRED_VARS
    assert REGION_VAR == "OVH_S3_REGION"


# --- from_environment: missing ---------------------------------------------------------------


def test_from_environment_names_all_five_when_nothing_is_set():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment({})

    message = str(excinfo.value)
    for name in REQUIRED_VARS:
        assert name in message
    # Names the runbook, so a human knows where to act.
    assert "docs/development.md" in message


def test_from_environment_names_only_the_missing_variable():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{ACCESS_KEY_ID_VAR: None}))

    message = str(excinfo.value)
    assert ACCESS_KEY_ID_VAR in message
    for other in (ENDPOINT_URL_VAR, SECRET_ACCESS_KEY_VAR, BUCKET_VAR, REGION_VAR):
        assert other not in message


@pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
@pytest.mark.parametrize("name", REQUIRED_VARS)
def test_from_environment_treats_blank_as_missing(name, blank):
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{name: blank}))

    assert name in str(excinfo.value)
    assert "missing" in str(excinfo.value).lower()


def test_missing_message_never_contains_a_configured_value():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{BUCKET_VAR: None}))

    visible = _everything_visible_about(excinfo.value)
    assert not any(v in visible for v in (ENDPOINT, ACCESS_KEY, SECRET_KEY))


# --- from_environment: malformed -------------------------------------------------------------


def test_from_environment_rejects_unsubstituted_placeholder_category_only():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{ACCESS_KEY_ID_VAR: "<from step 3>"}))

    message = str(excinfo.value)
    assert ACCESS_KEY_ID_VAR in message
    assert "placeholder" in message
    assert "<from step 3>" not in message


def test_from_environment_rejects_http_endpoint():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{ENDPOINT_URL_VAR: "http://s3.waw.io.cloud.ovh.net"}))

    message = str(excinfo.value)
    assert ENDPOINT_URL_VAR in message
    assert "https://" in message
    assert "http://s3.waw" not in message


def test_from_environment_rejects_bucket_with_slash():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{BUCKET_VAR: "example-lake-bucket/nested"}))

    message = str(excinfo.value)
    assert BUCKET_VAR in message
    assert "bucket-name charset" in message
    assert "nested" not in message


def test_from_environment_rejects_quoted_secret_from_environment_file_paste():
    # The shape produced by pasting a quoted value into a systemd EnvironmentFile.
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{SECRET_ACCESS_KEY_VAR: f'"{SECRET_KEY}"'}))

    message = str(excinfo.value)
    assert SECRET_ACCESS_KEY_VAR in message
    assert "quote" in message
    assert SECRET_KEY not in message


def test_from_environment_rejects_quoted_region():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{REGION_VAR: '"waw"'}))

    message = str(excinfo.value)
    assert REGION_VAR in message
    assert "quote" in message
    assert '"waw"' not in message


def test_from_environment_rejects_region_placeholder():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{REGION_VAR: "<from step 3>"}))

    assert REGION_VAR in str(excinfo.value)
    assert "placeholder" in str(excinfo.value)


def test_from_environment_names_every_malformed_variable_in_one_error():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(
            _env(**{ENDPOINT_URL_VAR: "http://x.invalid", BUCKET_VAR: "Bad_Bucket"})
        )

    message = str(excinfo.value)
    assert ENDPOINT_URL_VAR in message
    assert BUCKET_VAR in message


# --- from_environment: success ---------------------------------------------------------------


def test_from_environment_builds_settings():
    settings = LakeSettings.from_environment(_env())

    assert settings == _build()
    assert settings.region == REGION
    assert settings.endpoint_url == ENDPOINT
    assert settings.bucket == BUCKET
    assert settings.access_key_id.reveal() == ACCESS_KEY
    assert settings.secret_access_key.reveal() == SECRET_KEY


@pytest.mark.parametrize("blank_region", [None, "", "   ", "\t\n"])
def test_region_is_required_and_a_missing_or_blank_region_fails_closed(blank_region):
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{REGION_VAR: blank_region}))

    message = str(excinfo.value)
    assert "missing" in message.lower()
    assert REGION_VAR in message
    # Only the region is named, and no region value (in particular no former default) is offered.
    for other in (ENDPOINT_URL_VAR, ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR, BUCKET_VAR):
        assert other not in message
    assert "waw" not in message


def test_constructor_requires_the_region():
    arguments = _kwargs()
    del arguments["region"]

    with pytest.raises(TypeError):
        LakeSettings(**arguments)  # type: ignore[arg-type]


def test_there_is_no_default_region_in_the_public_api():
    import cs_platform_common.lake_access as lake_access

    assert not hasattr(lake_access, "DEFAULT_REGION")
    assert "DEFAULT_REGION" not in lake_access.__all__


def test_from_environment_honours_region_override():
    assert LakeSettings.from_environment(_env(**{REGION_VAR: "sbg"})).region == "sbg"


def test_from_environment_strips_surrounding_whitespace_of_every_value():
    padded = {name: f"  {value}\n" for name, value in _env(**{REGION_VAR: "gra"}).items()}

    assert LakeSettings.from_environment(padded) == _build(region="gra")


def test_from_environment_reads_the_process_environment_only_without_a_mapping(monkeypatch):
    for name in CONTRACT_VARS:
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(LakeSettingsError):
        LakeSettings.from_environment()

    for name, value in _env().items():
        monkeypatch.setenv(name, value)
    assert LakeSettings.from_environment() == LakeSettings.from_environment(_env())

    # An explicit mapping wins and the process environment is not consulted.
    with pytest.raises(LakeSettingsError):
        LakeSettings.from_environment({})


def test_from_environment_accepts_any_mapping():
    assert LakeSettings.from_environment(MappingProxyType(_env())).bucket == BUCKET


def test_from_environment_non_str_value_names_the_variable_and_type_only():
    with pytest.raises(LakeSettingsError) as excinfo:
        LakeSettings.from_environment(_env(**{BUCKET_VAR: 5}))  # type: ignore[dict-item]

    assert BUCKET_VAR in str(excinfo.value)
    assert "int" in str(excinfo.value)


def test_describe_configured_variables_reports_presence_only():
    sentinel = "SUPER-SECRET-SENTINEL-VALUE-456"

    result = describe_configured_variables({ACCESS_KEY_ID_VAR: sentinel, REGION_VAR: "  "})

    assert result == {
        ENDPOINT_URL_VAR: False,
        ACCESS_KEY_ID_VAR: True,
        SECRET_ACCESS_KEY_VAR: False,
        BUCKET_VAR: False,
        REGION_VAR: False,
    }
    assert sentinel not in repr(result) + str(result)


# --- construction: an invalid object cannot exist --------------------------------------------

# Bad values that are also a fragment of the fixed message text ("https:// scheme", paths); for
# these the "value is not echoed" check would test the wording, not a leak.
_TEXT_OF_THE_MESSAGE_ITSELF = {"https://", "https:///", "/"}

_INVALID_CONSTRUCTION = [
    # (field changed, bad value, variable named, category word in the message)
    ("endpoint_url", "http://example.invalid", ENDPOINT_URL_VAR, "https://"),
    ("endpoint_url", "https://", ENDPOINT_URL_VAR, "host"),
    ("endpoint_url", f"{ENDPOINT} ", ENDPOINT_URL_VAR, "whitespace"),
    ("endpoint_url", "", ENDPOINT_URL_VAR, "blank"),
    ("access_key_id", "<from step 3>", ACCESS_KEY_ID_VAR, "placeholder"),
    ("access_key_id", "", ACCESS_KEY_ID_VAR, "blank"),
    ("access_key_id", "has a space", ACCESS_KEY_ID_VAR, "whitespace"),
    ("secret_access_key", '"explicit-secret"', SECRET_ACCESS_KEY_VAR, "quote"),
    ("secret_access_key", "   ", SECRET_ACCESS_KEY_VAR, "blank"),
    ("secret_access_key", "line1\nline2", SECRET_ACCESS_KEY_VAR, "whitespace"),
    ("bucket", "explicit-bucket/nested", BUCKET_VAR, "bucket-name charset"),
    ("bucket", "ab", BUCKET_VAR, "bucket-name charset"),
    ("bucket", "Upper-Case", BUCKET_VAR, "bucket-name charset"),
    ("bucket", "a" * 64, BUCKET_VAR, "bucket-name charset"),
    ("region", "", REGION_VAR, "blank"),
    ("region", "<region>", REGION_VAR, "placeholder"),
    ("region", "WAW", REGION_VAR, "region charset"),
]


@pytest.mark.parametrize(("field", "bad", "variable", "category"), _INVALID_CONSTRUCTION)
def test_construction_rejects_malformed_value_naming_variable_and_category_only(
    field, bad, variable, category
):
    with pytest.raises(LakeSettingsError) as excinfo:
        _build(**{field: bad})

    message = str(excinfo.value)
    assert variable in message
    assert category in message
    if bad.strip() and bad not in _TEXT_OF_THE_MESSAGE_ITSELF:
        assert bad not in message


_VARIABLE_OF_FIELD = {
    "endpoint_url": ENDPOINT_URL_VAR,
    "access_key_id": ACCESS_KEY_ID_VAR,
    "secret_access_key": SECRET_ACCESS_KEY_VAR,
    "bucket": BUCKET_VAR,
    "region": REGION_VAR,
}


@pytest.mark.parametrize("field", list(_VARIABLE_OF_FIELD))
def test_construction_rejects_none_naming_the_variable_and_type(field):
    with pytest.raises(LakeSettingsError) as excinfo:
        _build(**{field: None})

    assert "NoneType" in str(excinfo.value)
    assert _VARIABLE_OF_FIELD[field] in str(excinfo.value)


def test_replace_with_a_malformed_value_raises():
    with pytest.raises(LakeSettingsError) as excinfo:
        dataclasses.replace(_build(), endpoint_url="http://evil.invalid")

    assert ENDPOINT_URL_VAR in str(excinfo.value)
    assert "https://" in str(excinfo.value)


def test_replace_with_a_blank_secret_raises():
    with pytest.raises(LakeSettingsError) as excinfo:
        dataclasses.replace(_build(), secret_access_key="")

    assert SECRET_ACCESS_KEY_VAR in str(excinfo.value)
    assert "blank" in str(excinfo.value)


def test_replace_with_a_valid_value_keeps_the_other_secrets():
    changed = dataclasses.replace(_build(), bucket="another-bucket")

    assert changed.bucket == "another-bucket"
    assert changed.secret_access_key.reveal() == SECRET_KEY


def test_settings_are_immutable():
    settings = _build()

    with pytest.raises(dataclasses.FrozenInstanceError):
        settings.bucket = "other-bucket"  # type: ignore[misc]


def test_constructor_takes_keywords_only():
    with pytest.raises(TypeError):
        LakeSettings(ENDPOINT, ACCESS_KEY, SECRET_KEY, BUCKET)  # type: ignore[misc]


# --- endpoint normalisation ------------------------------------------------------------------

_OVH_HOST = "s3.waw.io.cloud.ovh.net"
_NORMALISATION_TABLE = [
    # (given, normalised, host part)
    (f"https://{_OVH_HOST}", f"https://{_OVH_HOST}", _OVH_HOST),
    (_OVH_HOST, f"https://{_OVH_HOST}", _OVH_HOST),
    (f"HTTPS://{_OVH_HOST.upper()}", f"https://{_OVH_HOST}", _OVH_HOST),
    (f"https://{_OVH_HOST}/", f"https://{_OVH_HOST}", _OVH_HOST),
    (f"{_OVH_HOST}/", f"https://{_OVH_HOST}", _OVH_HOST),
    ("https://example.invalid:9443", "https://example.invalid:9443", "example.invalid:9443"),
    ("example.invalid:9443", "https://example.invalid:9443", "example.invalid:9443"),
    ("127.0.0.1:8443", "https://127.0.0.1:8443", "127.0.0.1:8443"),
]


@pytest.mark.parametrize(("given", "normalised", "host"), _NORMALISATION_TABLE)
def test_endpoint_is_normalised_once_to_https_host_port(given, normalised, host):
    from_arguments = _build(endpoint_url=given)
    from_environment = LakeSettings.from_environment(_env(**{ENDPOINT_URL_VAR: given}))

    for settings in (from_arguments, from_environment):
        assert settings.endpoint_url == normalised
        assert settings.endpoint_host == host
    # Idempotent: normalising an already normalised value changes nothing.
    again = dataclasses.replace(from_arguments)
    assert again.endpoint_url == normalised
    assert again == from_arguments


_REJECTED_ENDPOINTS = [
    f"http://{_OVH_HOST}",
    f"HTTP://{_OVH_HOST}",
    f"ftp://{_OVH_HOST}",
    f"s3://{_OVH_HOST}",
    f"://{_OVH_HOST}",
    "https://",
    "https:///",
    "/",
    f"//{_OVH_HOST}",
    f"https:/{_OVH_HOST}",
    f"https://{_OVH_HOST}/path",
    f"https://{_OVH_HOST}//",
    f"https://{_OVH_HOST}?x=1",
    f"https://{_OVH_HOST}#frag",
    f"https://LEAKUSER:LEAKPW@{_OVH_HOST}",
    f"https://{_OVH_HOST}:",
    f"https://{_OVH_HOST}:0",
    f"https://{_OVH_HOST}:65536",
    f"https://{_OVH_HOST}:80abc",
    "https://s3 .waw.io.cloud.ovh.net",
    "https://s3..waw.io.cloud.ovh.net",
    f"https://-{_OVH_HOST}",
    "https://[::1]:9000",
    f'"https://{_OVH_HOST}"',
    f"'{_OVH_HOST}'",
    "<endpoint>",
    "https://<host>",
]


@pytest.mark.parametrize("bad", _REJECTED_ENDPOINTS)
def test_endpoint_fail_closed_table(bad):
    with pytest.raises(LakeSettingsError) as excinfo:
        _build(endpoint_url=bad)

    assert ENDPOINT_URL_VAR in str(excinfo.value)
    if bad not in _TEXT_OF_THE_MESSAGE_ITSELF:
        assert bad not in str(excinfo.value)
    assert "LEAKPW" not in str(excinfo.value)


def test_no_http_endpoint_is_ever_accepted_or_produced():
    for given, _normalised, _host in _NORMALISATION_TABLE:
        assert _build(endpoint_url=given).endpoint_url.startswith("https://")


# --- field charsets --------------------------------------------------------------------------


@pytest.mark.parametrize("bucket", ["abc", "a.b-c", "example-lake-bucket", "a" * 63, "1bucket1"])
def test_valid_bucket_names_are_accepted(bucket):
    assert _build(bucket=bucket).bucket == bucket


@pytest.mark.parametrize("region", ["waw", "sbg", "gra", "eu-west-par", "us-east-1"])
def test_valid_regions_are_accepted(region):
    assert _build(region=region).region == region


# --- redaction -------------------------------------------------------------------------------


def test_repr_and_str_never_expose_secret_or_access_key():
    settings = _build(
        access_key_id="LEAKPROBE-ACCESS-KEY-ABC",
        secret_access_key="LEAKPROBE-SECRET-VALUE-XYZ",
        bucket="leakprobe-bucket",
    )

    for rendered in (repr(settings), str(settings), f"{settings}", f"{settings!r}"):
        assert "LEAKPROBE-SECRET-VALUE-XYZ" not in rendered
        assert "LEAKPROBE-ACCESS-KEY-ABC" not in rendered
    # Non-secret fields still show up, so the repr stays useful for debugging.
    assert "leakprobe-bucket" in repr(settings)
    assert ENDPOINT in repr(settings)


def test_secret_fields_declare_repr_false_and_hold_secret_objects():
    flags = {
        f.name: f.repr
        for f in dataclasses.fields(LakeSettings)
        if f.name in ("access_key_id", "secret_access_key")
    }
    assert flags == {"access_key_id": False, "secret_access_key": False}
    settings = _build()
    assert isinstance(settings.access_key_id, Secret)
    assert isinstance(settings.secret_access_key, Secret)


def test_secret_fields_accept_an_existing_secret_object():
    settings = _build(secret_access_key=Secret(SECRET_KEY))

    assert settings.secret_access_key.reveal() == SECRET_KEY
    assert settings == _build()


def test_asdict_and_copies_keep_secrets_redacted():
    settings = _build()

    assert SECRET_KEY not in repr(dataclasses.asdict(settings))
    assert SECRET_KEY not in repr(copy.deepcopy(settings)) + repr(copy.copy(settings))
    assert copy.deepcopy(settings) == settings


def test_logged_settings_never_contain_the_secret(caplog):
    settings = _build(
        access_key_id="LEAKPROBE-ACCESS-KEY-DEF", secret_access_key="LEAKPROBE-SECRET-VALUE-UVW"
    )

    with caplog.at_level(logging.DEBUG):
        logging.getLogger("test.lake_settings").info("resolved %s / %r", settings, settings)

    assert "LEAKPROBE-SECRET-VALUE-UVW" not in caplog.text
    assert "LEAKPROBE-ACCESS-KEY-DEF" not in caplog.text


def test_from_environment_never_prints_or_logs_values(capsys, caplog):
    with caplog.at_level(logging.DEBUG):
        LakeSettings.from_environment(_env())
        describe_configured_variables(_env())

    captured = capsys.readouterr()
    for stream in (captured.out, captured.err, caplog.text):
        assert SECRET_KEY not in stream
        assert ACCESS_KEY not in stream


# --- traceback safety (capture_locals) -------------------------------------------------------
# Each case builds its input inline (never in a local of the test frame) so that a leak can only
# come from a frame inside the module under test.


def test_construction_traceback_does_not_expose_secrets_via_init_frame_locals():
    try:
        LakeSettings(
            endpoint_url="http://evil.invalid",  # malformed
            access_key_id="LEAKPROBE-ACCESS-KEY-GHI",
            secret_access_key="LEAKPROBE-SECRET-VALUE-RST",
            bucket="leakprobe-bucket",
            region="waw",
        )
        pytest.fail("expected LakeSettingsError")
    except LakeSettingsError as exc:
        rendered = _everything_visible_about(exc)

    assert "LEAKPROBE-SECRET-VALUE-RST" not in rendered
    assert "LEAKPROBE-ACCESS-KEY-GHI" not in rendered


def test_construction_type_error_traceback_does_not_expose_the_other_secret():
    try:
        LakeSettings(
            endpoint_url=ENDPOINT,
            access_key_id=None,  # type: ignore[arg-type]
            secret_access_key="LEAKPROBE-SECRET-VALUE-TYPEERR",
            bucket="leakprobe-bucket",
            region="waw",
        )
        pytest.fail("expected LakeSettingsError")
    except LakeSettingsError as exc:
        rendered = _everything_visible_about(exc)
    assert "LEAKPROBE-SECRET-VALUE-TYPEERR" not in rendered

    try:
        LakeSettings(
            endpoint_url=ENDPOINT,
            access_key_id="LEAKPROBE-ACCESS-KEY-TYPEERR",
            secret_access_key=None,  # type: ignore[arg-type]
            bucket="leakprobe-bucket",
            region="waw",
        )
        pytest.fail("expected LakeSettingsError")
    except LakeSettingsError as exc:
        rendered = _everything_visible_about(exc)
    assert "LEAKPROBE-ACCESS-KEY-TYPEERR" not in rendered


def test_from_environment_malformed_traceback_does_not_expose_any_value():
    # The mapping handed to from_environment is itself a local of that frame: it must not be
    # rendered with its contents.
    try:
        LakeSettings.from_environment(
            _env(
                **{
                    ENDPOINT_URL_VAR: "http://s3.waw.io.cloud.ovh.net",
                    ACCESS_KEY_ID_VAR: "LEAKPROBE-ACCESS-KEY-ENV",
                    SECRET_ACCESS_KEY_VAR: "LEAKPROBE-SECRET-VALUE-ENV",
                }
            )
        )
        pytest.fail("expected LakeSettingsError")
    except LakeSettingsError as exc:
        rendered = _everything_visible_about(exc)

    assert "LEAKPROBE-SECRET-VALUE-ENV" not in rendered
    assert "LEAKPROBE-ACCESS-KEY-ENV" not in rendered


def test_from_environment_missing_traceback_does_not_expose_any_value():
    try:
        LakeSettings.from_environment(
            _env(**{BUCKET_VAR: None, SECRET_ACCESS_KEY_VAR: "LEAKPROBE-SECRET-VALUE-MISSING"})
        )
        pytest.fail("expected LakeSettingsError")
    except LakeSettingsError as exc:
        rendered = _everything_visible_about(exc)

    assert "LEAKPROBE-SECRET-VALUE-MISSING" not in rendered


def test_from_environment_with_process_environment_traceback_is_value_free(monkeypatch):
    for name, value in _env(
        **{ENDPOINT_URL_VAR: "http://x.invalid", SECRET_ACCESS_KEY_VAR: "LEAKPROBE-SECRET-VALUE-OS"}
    ).items():
        monkeypatch.setenv(name, value)
    try:
        LakeSettings.from_environment()
        pytest.fail("expected LakeSettingsError")
    except LakeSettingsError as exc:
        rendered = _everything_visible_about(exc)

    assert "LEAKPROBE-SECRET-VALUE-OS" not in rendered


def test_repr_of_a_not_yet_initialised_instance_does_not_raise():
    # Tracebacks captured with capture_locals=True repr `self` of a failed __init__ frame.
    assert "<unset>" in repr(object.__new__(LakeSettings))
