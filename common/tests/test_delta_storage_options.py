"""delta-rs storage options: equality with the repository's current OVH resolvers, flags, redaction.

The golden file ``golden/gold_storage_options.json`` is the recorded output of the pre-existing
gold and silver code on a fixed fake environment (regenerate it with the command stored inside
it). Every other expectation below is written from the contract: the option names delta-rs reads,
the always-https rule, and the single-writer unsafe-rename flag.
"""

from __future__ import annotations

import copy
import http.server
import json
import logging
import pickle
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from cs_platform_common.lake_access import LakeSettings
from cs_platform_common.lake_access.delta_options import (
    SECRET_OPTION_KEYS,
    UNSAFE_RENAME_KEY,
    storage_options,
)
from cs_platform_common.redaction import REDACTED_TEXT, RedactedOptions

GOLDEN = json.loads(
    (Path(__file__).parent / "golden" / "gold_storage_options.json").read_text("utf-8")
)
ENVIRONMENT = GOLDEN["environment"]
ACCESS_KEY = ENVIRONMENT["OVH_S3_ACCESS_KEY_ID"]
SECRET_KEY = ENVIRONMENT["OVH_S3_SECRET_ACCESS_KEY"]


def _settings() -> LakeSettings:
    return LakeSettings.from_environment(ENVIRONMENT)


def test_read_options_equal_the_gold_resolver_output():
    options = storage_options(_settings(), allow_unsafe_rename=False)

    assert dict(options) == GOLDEN["gold_get_ovh_storage_options"]


def test_write_options_equal_the_silver_ovh_target_output():
    options = storage_options(_settings(), allow_unsafe_rename=True)

    assert dict(options) == GOLDEN["silver_ovh_delta_target_storage_options"]


def test_unsafe_rename_flag_is_present_only_when_requested():
    without = storage_options(_settings(), allow_unsafe_rename=False)
    with_flag = storage_options(_settings(), allow_unsafe_rename=True)

    assert UNSAFE_RENAME_KEY not in without
    assert with_flag[UNSAFE_RENAME_KEY] == "true"
    assert {k: v for k, v in with_flag.items() if k != UNSAFE_RENAME_KEY} == dict(without)


def test_the_unsafe_rename_decision_has_no_default():
    with pytest.raises(TypeError):
        storage_options(_settings())  # type: ignore[call-arg]


def test_options_are_plain_strings_for_the_client_library():
    options = storage_options(_settings(), allow_unsafe_rename=True)

    assert all(type(k) is str and type(v) is str for k, v in options.items())


def test_a_non_settings_argument_is_rejected_without_echoing_it():
    class Impostor:
        endpoint_url = "https://x.invalid"
        access_key_id = ACCESS_KEY
        secret_access_key = SECRET_KEY
        bucket = "b"
        region = "waw"

        def __repr__(self) -> str:
            return f"Impostor({SECRET_KEY})"

    with pytest.raises(TypeError) as caught:
        storage_options(Impostor(), allow_unsafe_rename=False)  # type: ignore[arg-type]

    assert "Impostor" in str(caught.value)
    assert SECRET_KEY not in str(caught.value)


# ----------------------------------------------------------------------------- redaction


def _display_forms(options: RedactedOptions) -> list[str]:
    return [
        repr(options),
        str(options),
        f"{options}",
        "%s" % (options,),  # noqa: UP031 - the %-format path is under test
        repr(options.copy()),
        repr(options | {"EXTRA": "1"}),
        repr({"EXTRA": "1"} | options),
        repr(copy.deepcopy(options)),
        repr(pickle.loads(pickle.dumps(options))),
    ]


@pytest.mark.parametrize("allow_unsafe_rename", [False, True])
def test_display_forms_mask_both_credentials_and_show_the_rest(allow_unsafe_rename: bool):
    options = storage_options(_settings(), allow_unsafe_rename=allow_unsafe_rename)

    for text in _display_forms(options):
        assert ACCESS_KEY not in text
        assert SECRET_KEY not in text
        assert text.count(REDACTED_TEXT) == 2
        assert ENVIRONMENT["OVH_S3_ENDPOINT_URL"] in text
        assert "AWS_REGION" in text


def test_logging_the_options_does_not_leak(caplog: pytest.LogCaptureFixture):
    options = storage_options(_settings(), allow_unsafe_rename=True)

    with caplog.at_level(logging.DEBUG):
        logging.getLogger("lake").info("options: %s / %r", options, options)

    assert ACCESS_KEY not in caplog.text
    assert SECRET_KEY not in caplog.text
    assert REDACTED_TEXT in caplog.text


def test_real_values_stay_available_to_the_client():
    options = storage_options(_settings(), allow_unsafe_rename=False)

    assert options["AWS_ACCESS_KEY_ID"] == ACCESS_KEY
    assert options["AWS_SECRET_ACCESS_KEY"] == SECRET_KEY
    assert dict(**options)["AWS_SECRET_ACCESS_KEY"] == SECRET_KEY
    assert options.secret_keys == SECRET_OPTION_KEYS
    assert {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} == SECRET_OPTION_KEYS


# --------------------------------------------------------- what delta-rs actually reads


@contextmanager
def _recording_endpoint() -> Iterator[tuple[str, list[tuple[str, str]]]]:
    """A local HTTP endpoint that answers 404 and records (path, Authorization) per request."""
    seen: list[tuple[str, str]] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def _answer(self) -> None:
            seen.append((self.path, self.headers.get("Authorization") or ""))
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = do_HEAD = do_PUT = _answer  # noqa: N815

        def log_message(self, format: str, *args: object) -> None:
            return None

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", seen
    finally:
        server.shutdown()
        server.server_close()


def _first_delta_request(options: dict[str, str]) -> tuple[str, str]:
    deltalake = pytest.importorskip("deltalake")
    with _recording_endpoint() as (endpoint, seen):
        # Only the endpoint is redirected to the recording server (plain http, so allow_http on).
        # The replacement keeps each key's own spelling: two spellings of one option in a single
        # mapping would leave the winner undefined and could send the request to the real host.
        overrides = {"aws_endpoint_url": endpoint, "aws_allow_http": "true"}
        redirected = {k: overrides.get(k.lower(), v) for k, v in options.items()}
        assert {k.lower() for k in redirected} == {k.lower() for k in options}
        assert endpoint in redirected.values()
        with pytest.raises(OSError) as caught:
            deltalake.DeltaTable("s3://some-bucket/some_table", storage_options=redirected)
    assert seen, f"delta-rs sent no request: {caught.value!r}"
    return seen[0]


def test_delta_rs_uses_the_option_names_path_style_and_the_region():
    options = storage_options(_settings(), allow_unsafe_rename=True)

    path, authorization = _first_delta_request(dict(options))

    assert path.startswith("/some-bucket/some_table/_delta_log/")  # path-style addressing
    assert f"Credential={ACCESS_KEY}/" in authorization
    assert "/waw/s3/aws4_request" in authorization  # signing region comes from AWS_REGION
    assert authorization.startswith("AWS4-HMAC-SHA256")


def test_delta_rs_treats_lower_case_option_names_the_same_so_no_second_variant_is_needed():
    # The silver base pipeline spells its options in lower case. If delta-rs resolves both
    # spellings to the same request, one upper-case builder serves silver as well.
    options = dict(storage_options(_settings(), allow_unsafe_rename=False))
    lower = {name.lower(): value for name, value in options.items()}

    first_upper = _first_delta_request(options)
    first_lower = _first_delta_request(lower)

    # The signing time differs by a second at most; compare the credential scope and the path.
    assert first_upper[0] == first_lower[0]
    assert first_upper[1].split(", Signature=")[0] == first_lower[1].split(", Signature=")[0]
