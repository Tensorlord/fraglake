"""PySide6 desktop entrypoint for v2 map predictions."""

from __future__ import annotations

import logging
import sys
from typing import Mapping

from ._bootstrap import ensure_map_prediction_path

ensure_map_prediction_path()

from PySide6.QtCore import QDateTime, QObject, QThread, Qt, Signal, Slot
from PySide6.QtGui import QAction, QCloseEvent
from PySide6.QtWidgets import (
    QApplication,
    QComboBox,
    QDateTimeEdit,
    QDoubleSpinBox,
    QFormLayout,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPushButton,
    QSpinBox,
    QStatusBar,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from .config import BuildMetadata, DesktopConfigError, DesktopRuntimeConfig, load_runtime_config
from .presenter import (
    AVAILABLE_MODES,
    DesktopFormInput,
    PredictionViewModel,
    UserVisibleError,
    V2DesktopPresenter,
)

logger = logging.getLogger(__name__)
# NOTE: a rotating file handler could be wired up in main() at app entry
# (e.g. logging.handlers.RotatingFileHandler) so these logged tracebacks
# persist across desktop sessions; not implemented here.


class _PredictionWorker(QObject):
    finished = Signal(object)

    def __init__(self, presenter: V2DesktopPresenter, form_input: DesktopFormInput) -> None:
        super().__init__()
        self._presenter = presenter
        self._form_input = form_input

    @Slot()
    def run(self) -> None:
        try:
            outcome = self._presenter.predict(self._form_input)
        except Exception:
            logger.exception("Unhandled exception during desktop prediction worker run.")
            outcome = UserVisibleError(
                "Prediction failed",
                "The prediction could not be completed. Check the service URL and runtime configuration.",
                code="prediction_failed",
            )
        self.finished.emit(outcome)


class MapPredictorWindow(QMainWindow):
    def __init__(
        self,
        presenter: V2DesktopPresenter | None = None,
        runtime_config: DesktopRuntimeConfig | None = None,
        build_metadata: BuildMetadata | None = None,
    ) -> None:
        super().__init__()
        self._presenter = presenter or V2DesktopPresenter()
        self._runtime_config = runtime_config or DesktopRuntimeConfig()
        self._build_metadata = build_metadata or BuildMetadata.load()
        self._prediction_thread: QThread | None = None
        self._prediction_worker: _PredictionWorker | None = None
        self.setWindowTitle("CS Map Predictor")
        self.resize(1080, 720)
        self.setMinimumSize(860, 560)

        central = QWidget()
        self.setCentralWidget(central)
        layout = QGridLayout(central)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setHorizontalSpacing(16)
        layout.setVerticalSpacing(12)

        layout.addWidget(self._build_request_group(), 0, 0)
        layout.addWidget(self._build_metadata_group(), 1, 0)
        layout.addWidget(self._build_support_group(), 2, 0)
        layout.addWidget(self._build_results_group(), 0, 1, 2, 1)
        layout.setColumnStretch(0, 1)
        layout.setColumnStretch(1, 2)

        self.setStatusBar(QStatusBar())
        self.statusBar().showMessage("Ready")

        quit_action = QAction("Quit", self)
        quit_action.triggered.connect(self.close)
        self.addAction(quit_action)
        self._sync_mode_fields()

    def _build_request_group(self) -> QGroupBox:
        group = QGroupBox("Prediction request")
        outer = QVBoxLayout(group)
        form = QFormLayout()
        form.setFieldGrowthPolicy(QFormLayout.FieldGrowthPolicy.AllNonFixedFieldsGrow)

        self.mode_combo = QComboBox()
        self.mode_combo.addItems(AVAILABLE_MODES)
        self.mode_combo.currentTextChanged.connect(self._sync_mode_fields)
        form.addRow("Mode", self.mode_combo)

        self.base_url_input = QLineEdit(self._runtime_config.service_base_url)
        form.addRow("Service URL", self.base_url_input)

        self.timeout_input = QDoubleSpinBox()
        self.timeout_input.setRange(0.5, 120.0)
        self.timeout_input.setSingleStep(0.5)
        self.timeout_input.setValue(self._runtime_config.timeout_seconds)
        self.timeout_input.setSuffix(" s")
        form.addRow("Timeout", self.timeout_input)

        self.match_datetime_input = QDateTimeEdit()
        self.match_datetime_input.setDisplayFormat("yyyy-MM-dd HH:mm:ss")
        self.match_datetime_input.setCalendarPopup(True)
        self.match_datetime_input.setDateTime(QDateTime.currentDateTime())
        form.addRow("Match time", self.match_datetime_input)

        self.match_format_input = QLineEdit()
        self.match_format_input.setPlaceholderText("Online")
        form.addRow("Match format", self.match_format_input)

        self.best_of_input = QComboBox()
        self.best_of_input.addItems(["1", "3", "5"])
        self.best_of_input.setCurrentText("3")
        form.addRow("Best of", self.best_of_input)

        self.team_x_input = QSpinBox()
        self.team_x_input.setRange(1, 9999999)
        self.team_x_input.setValue(6665)
        form.addRow("Team X HLTV ID", self.team_x_input)

        self.team_y_input = QSpinBox()
        self.team_y_input.setRange(1, 9999999)
        self.team_y_input.setValue(4608)
        form.addRow("Team Y HLTV ID", self.team_y_input)

        self.starting_team_combo = QComboBox()
        self.starting_team_combo.addItems(["team_x", "team_y"])
        self.starting_team_label = QLabel("Starting team")
        form.addRow(self.starting_team_label, self.starting_team_combo)

        outer.addLayout(form)

        self.error_label = QLabel()
        self.error_label.setWordWrap(True)
        self.error_label.setStyleSheet("color: #9f1239; font-weight: 600;")
        self.error_label.hide()
        outer.addWidget(self.error_label)

        button_row = QHBoxLayout()
        button_row.addStretch(1)
        self.predict_button = QPushButton("Run prediction")
        self.predict_button.clicked.connect(self._run_prediction)
        button_row.addWidget(self.predict_button)
        outer.addLayout(button_row)
        return group

    def _build_support_group(self) -> QGroupBox:
        group = QGroupBox("Support")
        layout = QFormLayout(group)
        for label, value in (
            ("Version", self._build_metadata.version),
            ("Commit", self._build_metadata.commit),
            ("Built", self._build_metadata.build_time_utc),
            ("Config", str(self._runtime_config.config_path or "not loaded")),
            ("Service URL", self._runtime_config.service_base_url),
            ("Registry stage", self._runtime_config.registry_stage),
        ):
            value_label = QLabel(value)
            value_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
            value_label.setWordWrap(True)
            layout.addRow(label, value_label)
        return group

    def _build_results_group(self) -> QGroupBox:
        group = QGroupBox("Prediction results")
        layout = QVBoxLayout(group)
        self.results_table = QTableWidget(0, 4)
        self.results_table.setHorizontalHeaderLabels(["Team", "Rank", "Map", "Probability"])
        self.results_table.verticalHeader().hide()
        self.results_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.results_table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.results_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        layout.addWidget(self.results_table)

        self.invariants_label = QLabel("No prediction has been run.")
        self.invariants_label.setWordWrap(True)
        self.invariants_label.setAlignment(Qt.AlignmentFlag.AlignTop)
        layout.addWidget(self.invariants_label)
        return group

    def _build_metadata_group(self) -> QGroupBox:
        group = QGroupBox("Model metadata")
        layout = QFormLayout(group)
        self.metadata_labels: dict[str, QLabel] = {}
        for key, label in (
            ("target", "Target"),
            ("model_source", "Source"),
            ("registered_model_name", "Registered model"),
            ("resolved_version", "Version"),
            ("requested_alias", "Alias"),
            ("current_stage", "Stage"),
            ("model_uri", "URI"),
        ):
            value_label = QLabel("unreported")
            value_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
            value_label.setWordWrap(True)
            self.metadata_labels[key] = value_label
            layout.addRow(label, value_label)
        return group

    def _sync_mode_fields(self) -> None:
        is_ordered = self.mode_combo.currentText() == "team_pick_ordered_v2"
        self.starting_team_label.setVisible(is_ordered)
        self.starting_team_combo.setVisible(is_ordered)

    def _form_input(self) -> DesktopFormInput:
        return DesktopFormInput(
            mode=self.mode_combo.currentText(),
            match_datetime=self.match_datetime_input.dateTime().toString("yyyy-MM-dd HH:mm:ss"),
            best_of=self.best_of_input.currentText(),
            team_x_hltv_id=self.team_x_input.value(),
            team_y_hltv_id=self.team_y_input.value(),
            match_format=self.match_format_input.text(),
            starting_team=self.starting_team_combo.currentText(),
            base_url=self.base_url_input.text(),
            timeout_seconds=self.timeout_input.value(),
        )

    def _run_prediction(self) -> None:
        if self._prediction_thread is not None and self._prediction_thread.isRunning():
            return

        self.error_label.hide()
        self.predict_button.setEnabled(False)
        self.statusBar().showMessage("Running prediction...")
        QApplication.setOverrideCursor(Qt.CursorShape.WaitCursor)

        thread = QThread(self)
        worker = _PredictionWorker(self._presenter, self._form_input())
        worker.moveToThread(thread)
        thread.started.connect(worker.run)
        worker.finished.connect(self._handle_prediction_outcome)
        worker.finished.connect(thread.quit)
        worker.finished.connect(worker.deleteLater)
        thread.finished.connect(thread.deleteLater)
        thread.finished.connect(self._clear_prediction_worker)
        self._prediction_thread = thread
        self._prediction_worker = worker
        thread.start()

    @Slot(object)
    def _handle_prediction_outcome(self, outcome: object) -> None:
        QApplication.restoreOverrideCursor()
        self.predict_button.setEnabled(True)

        if isinstance(outcome, UserVisibleError):
            self.error_label.setText(outcome.formatted())
            self.error_label.show()
            self.statusBar().showMessage(outcome.title)
            return

        self._render_prediction(outcome)
        self.statusBar().showMessage(f"{outcome.mode} completed")

    @Slot()
    def _clear_prediction_worker(self) -> None:
        self._prediction_thread = None
        self._prediction_worker = None

    def closeEvent(self, event: QCloseEvent) -> None:
        if self._prediction_thread is not None and self._prediction_thread.isRunning():
            QMessageBox.information(
                self,
                "Prediction running",
                "A prediction is still running. Wait for it to finish before closing the app.",
            )
            event.ignore()
            return
        super().closeEvent(event)

    def _render_prediction(self, view_model: PredictionViewModel) -> None:
        self.results_table.setRowCount(len(view_model.rows))
        for row_index, row in enumerate(view_model.rows):
            values = [
                row.team_role or "",
                str(row.rank),
                row.candidate_map,
                row.probability_percent,
            ]
            for column, value in enumerate(values):
                item = QTableWidgetItem(value)
                if column in (1, 3):
                    item.setTextAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
                self.results_table.setItem(row_index, column, item)

        metadata = view_model.metadata
        self.metadata_labels["target"].setText(metadata.target)
        self.metadata_labels["model_source"].setText(metadata.model_source)
        self.metadata_labels["registered_model_name"].setText(metadata.registered_model_name)
        self.metadata_labels["resolved_version"].setText(metadata.resolved_version)
        self.metadata_labels["requested_alias"].setText(metadata.requested_alias)
        self.metadata_labels["current_stage"].setText(metadata.current_stage)
        self.metadata_labels["model_uri"].setText(metadata.model_uri)
        self.invariants_label.setText(_format_invariants(view_model.invariants))


def _format_invariants(invariants: Mapping[str, object]) -> str:
    if not invariants:
        return "No invariants reported."
    return " | ".join(f"{key}: {value}" for key, value in sorted(invariants.items()))


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(sys.argv[1:] if argv is None else argv)
    try:
        runtime_config = load_runtime_config(config_path=args.config, require_config=args.require_config)
        runtime_config.apply_environment()
    except DesktopConfigError as exc:
        if args.check_config:
            print(str(exc), file=sys.stderr)
            return 2
        app = QApplication(sys.argv[:1])
        QMessageBox.critical(None, "Configuration needs attention", str(exc))
        return 2

    if args.check_config:
        metadata = BuildMetadata.load()
        print(f"config={runtime_config.config_path or 'not_loaded'}")
        print(f"service_base_url={runtime_config.service_base_url}")
        print(f"registry_stage={runtime_config.registry_stage}")
        print(f"build_version={metadata.version}")
        print(f"build_commit={metadata.commit}")
        return 0

    app = QApplication(sys.argv[:1])
    window = MapPredictorWindow(runtime_config=runtime_config, build_metadata=BuildMetadata.load())
    window.show()
    return app.exec()


def _parse_args(argv: list[str]) -> object:
    import argparse

    parser = argparse.ArgumentParser(description="CS map predictor desktop app.")
    parser.add_argument("--config", help="Path to desktop_app.config.json.")
    parser.add_argument("--check-config", action="store_true", help="Validate runtime config and exit.")
    parser.add_argument(
        "--require-config",
        action="store_true",
        help="Fail if no external runtime config is found.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(main())
