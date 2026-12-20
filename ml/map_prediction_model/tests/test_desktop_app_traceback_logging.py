"""P0.6 / Phase 3.2: assert the swallowed desktop traceback is now logged.

Covers both `desktop_app/presenter.py` (`V2DesktopPresenter.predict`'s generic
`except Exception` branch) and `desktop_app/main.py` (`_PredictionWorker.run`'s
generic `except Exception` branch), while asserting the returned
`UserVisibleError` object is UNCHANGED (still `code="prediction_failed"`).

This file EXTENDS coverage of `test_desktop_app_presenter.py` and does not
modify it.
"""

from pathlib import Path
import logging
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from desktop_app.presenter import DesktopFormInput, UserVisibleError, V2DesktopPresenter


def _form(mode: str = "leftover_v2") -> DesktopFormInput:
    return DesktopFormInput(
        mode=mode,
        match_datetime="2026-03-01 18:00:00",
        best_of="3",
        match_format="Online",
        team_x_hltv_id="6665",
        team_y_hltv_id="4608",
        starting_team="team_x",
    )


class _GenericExceptionClient:
    """A client whose `predict` raises a plain, non-contract exception.

    This exercises the generic `except Exception` fallback path in
    `V2DesktopPresenter.predict`, which previously swallowed the traceback.
    """

    def __init__(self, _config) -> None:
        pass

    def predict(self, target, request, *, starting_team=None):
        raise RuntimeError("boom: unexpected client-internal failure")

    def close(self) -> None:
        pass


def test_presenter_generic_exception_logs_traceback_and_returns_unchanged_error(caplog) -> None:
    """(a) return object is unchanged; (b) the traceback IS now logged."""
    presenter = V2DesktopPresenter(client_factory=_GenericExceptionClient)

    with caplog.at_level(logging.ERROR, logger="desktop_app.presenter"):
        outcome = presenter.predict(_form())

    # (a) Returned object contract is UNCHANGED: still a UserVisibleError with
    # the same generic code/title/message as before the logging fix.
    assert isinstance(outcome, UserVisibleError)
    assert outcome.code == "prediction_failed"
    assert outcome.title == "Prediction failed"
    assert (
        outcome.message
        == "The prediction could not be completed. Check the service URL and runtime configuration."
    )
    assert outcome.field is None

    # (b) The traceback IS now logged (previously swallowed entirely).
    exception_records = [record for record in caplog.records if record.exc_info is not None]
    assert exception_records, "expected an error-level record with exc_info (traceback) to be logged"
    logged_record = exception_records[0]
    assert logged_record.levelno == logging.ERROR
    assert logged_record.exc_info is not None
    exc_type, exc_value, _exc_tb = logged_record.exc_info
    assert exc_type is RuntimeError
    assert "boom: unexpected client-internal failure" in str(exc_value)

    # The log record's formatted traceback text is available (proves the
    # traceback, not just the exception message, was captured).
    formatted = caplog.text
    assert "RuntimeError" in formatted
    assert "boom: unexpected client-internal failure" in formatted


def test_desktop_worker_generic_exception_logs_traceback_and_returns_unchanged_error(
    monkeypatch, caplog
) -> None:
    """Same guarantee for the `_PredictionWorker.run` fallback in main.py."""
    monkeypatch.setenv("QT_QPA_PLATFORM", "offscreen")

    from desktop_app.main import _PredictionWorker

    class _RaisingPresenter:
        def predict(self, _form):
            raise ValueError("boom: unexpected presenter-internal failure")

    worker = _PredictionWorker(_RaisingPresenter(), _form())

    captured: list[object] = []
    worker.finished.connect(lambda outcome: captured.append(outcome))

    with caplog.at_level(logging.ERROR, logger="desktop_app.main"):
        worker.run()

    assert len(captured) == 1
    outcome = captured[0]

    # (a) Returned/emitted object contract is UNCHANGED.
    assert isinstance(outcome, UserVisibleError)
    assert outcome.code == "prediction_failed"
    assert outcome.title == "Prediction failed"
    assert (
        outcome.message
        == "The prediction could not be completed. Check the service URL and runtime configuration."
    )

    # (b) The traceback IS now logged before the fallback UserVisibleError is emitted.
    exception_records = [record for record in caplog.records if record.exc_info is not None]
    assert exception_records, "expected an error-level record with exc_info (traceback) to be logged"
    logged_record = exception_records[0]
    assert logged_record.levelno == logging.ERROR
    exc_type, exc_value, _exc_tb = logged_record.exc_info
    assert exc_type is ValueError
    assert "boom: unexpected presenter-internal failure" in str(exc_value)
    assert "ValueError" in caplog.text
