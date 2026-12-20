"""Secret and RedactedOptions: display-only redaction that keeps values usable."""

from __future__ import annotations

import copy
import logging
import pickle
import traceback

import pytest

from cs_platform_common.redaction import REDACTED_TEXT, EnvironmentView, RedactedOptions, Secret

SENTINEL = "SENTINEL-SECRET-VALUE-1"


def test_secret_repr_str_and_format_are_redacted():
    secret = Secret(SENTINEL)

    assert repr(secret) == REDACTED_TEXT
    assert str(secret) == REDACTED_TEXT
    assert f"{secret}" == REDACTED_TEXT
    assert f"{secret!r}" == REDACTED_TEXT
    assert "%s %r" % (secret, secret) == f"{REDACTED_TEXT} {REDACTED_TEXT}"  # noqa: UP031
    assert SENTINEL not in repr([secret]) + repr({"k": secret}) + repr((secret,))


def test_secret_reveal_returns_a_plain_str():
    revealed = Secret(SENTINEL).reveal()

    assert type(revealed) is str
    assert revealed == SENTINEL


def test_secret_logging_never_contains_the_value(caplog):
    with caplog.at_level(logging.DEBUG):
        logging.getLogger("test.redaction").info(
            "secret=%s repr=%r", Secret(SENTINEL), Secret(SENTINEL)
        )

    assert SENTINEL not in caplog.text
    assert REDACTED_TEXT in caplog.text


def test_secret_equality_and_hash_follow_the_value():
    assert Secret("a") == Secret("a")
    assert Secret("a") != Secret("b")
    assert hash(Secret("a")) == hash(Secret("a"))
    # A plain str never compares equal: comparing against a literal must go through reveal().
    assert Secret("a") != "a"


@pytest.mark.parametrize("bad", [None, 1, b"bytes", ["x"]])
def test_secret_rejects_non_str_naming_only_the_type(bad):
    with pytest.raises(TypeError) as excinfo:
        Secret(bad)

    assert type(bad).__name__ in str(excinfo.value)


def test_secret_survives_copy_and_pickle_still_redacted():
    secret = Secret(SENTINEL)

    for clone in (copy.copy(secret), copy.deepcopy(secret), pickle.loads(pickle.dumps(secret))):
        assert clone.reveal() == SENTINEL
        assert SENTINEL not in repr(clone)


def test_secret_in_a_frame_local_is_not_rendered_by_capture_locals():
    def raise_with_local() -> None:
        held = Secret(SENTINEL)  # noqa: F841
        raise RuntimeError("boom")

    try:
        raise_with_local()
    except RuntimeError as exc:
        rendered = "".join(
            traceback.TracebackException.from_exception(exc, capture_locals=True).format()
        )

    assert SENTINEL not in rendered


# --- RedactedOptions -------------------------------------------------------------------------


def _options() -> RedactedOptions:
    return RedactedOptions(
        {"HOST": "example.invalid", "TOKEN": SENTINEL, "OTHER": "visible"},
        secret_keys=("TOKEN",),
    )


def test_options_repr_and_str_mask_only_the_secret_keys():
    options = _options()

    for rendered in (repr(options), str(options), f"{options}"):
        assert SENTINEL not in rendered
        assert REDACTED_TEXT in rendered
        assert "example.invalid" in rendered
        assert "visible" in rendered


def test_options_stay_a_normal_mapping_for_consumers():
    options = _options()

    assert options["TOKEN"] == SENTINEL
    assert dict(**options)["TOKEN"] == SENTINEL
    assert options == {"HOST": "example.invalid", "TOKEN": SENTINEL, "OTHER": "visible"}


def test_options_copy_stays_masked():
    copied = _options().copy()

    assert type(copied) is RedactedOptions
    assert SENTINEL not in repr(copied)
    assert copied["TOKEN"] == SENTINEL


def test_options_or_and_ror_stay_masked():
    options = _options()
    left = options | {"EXTRA": "1"}
    right = {"EXTRA": "1"} | options

    for combined in (left, right):
        assert type(combined) is RedactedOptions
        assert SENTINEL not in repr(combined)
        assert combined["TOKEN"] == SENTINEL
        assert combined["EXTRA"] == "1"


def test_options_or_with_a_secret_key_keeps_the_key_set():
    combined = _options() | {"TOKEN": "NEW-" + SENTINEL}

    assert "NEW-" + SENTINEL not in repr(combined)


def test_options_inplace_or_stays_masked():
    options = _options()

    options |= {"EXTRA": "1"}

    assert type(options) is RedactedOptions
    assert SENTINEL not in repr(options)
    assert options["EXTRA"] == "1"


def test_options_or_with_a_non_mapping_is_not_implemented():
    with pytest.raises(TypeError):
        _options() | 1  # type: ignore[operator]


def test_options_copy_module_functions_keep_the_mask():
    options = _options()

    for clone in (copy.copy(options), copy.deepcopy(options)):
        assert type(clone) is RedactedOptions
        assert SENTINEL not in repr(clone)
        assert clone["TOKEN"] == SENTINEL


def test_options_logging_never_contains_the_value(caplog):
    with caplog.at_level(logging.DEBUG):
        logging.getLogger("test.redaction").info("options=%s", _options())

    assert SENTINEL not in caplog.text


def test_environment_view_reads_through_but_never_renders_its_content():
    view = EnvironmentView({"PLATFORM_PG_PASSWORD": SENTINEL})

    assert view["PLATFORM_PG_PASSWORD"] == SENTINEL
    assert view.get("MISSING") is None
    assert list(view) == ["PLATFORM_PG_PASSWORD"]
    assert len(view) == 1
    assert SENTINEL not in repr(view) + str(view) + repr([view])
