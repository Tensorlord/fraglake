"""The bronze_parser binary does not define a
``-match-id`` flag (Go flag package: exits 2 with ``flag provided but not
defined``), so the wrapper must not pass it through. The live VPS deploy
removed the flag after split-strict parses failed; these tests pin the exact
argv the wrapper would hand the parser so the flag cannot be reintroduced.
Mirrors the DAG-side pin in test_dag_parser_bash_command.py.
"""

import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WRAPPER_PATH = REPO_ROOT / "docker" / "parser_image" / "run_parser.py"
WRAPPER_SPEC = importlib.util.spec_from_file_location("parser_wrapper_module_invocation", WRAPPER_PATH)
wrapper = importlib.util.module_from_spec(WRAPPER_SPEC)
assert WRAPPER_SPEC is not None and WRAPPER_SPEC.loader is not None
WRAPPER_SPEC.loader.exec_module(wrapper)


def _invoke_and_capture_argv(monkeypatch, tmp_path: Path, **env) -> list:
    """Run run_parser() with subprocess.run stubbed; return the argv list."""
    captured: dict = {}

    class _FakeResult:
        returncode = 0
        stdout = ""
        stderr = ""

    def _fake_subprocess_run(cmd, **kwargs):
        captured["cmd"] = list(cmd)
        return _FakeResult()

    monkeypatch.setattr(wrapper.subprocess, "run", _fake_subprocess_run)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    wrapper.run_parser(
        demo_path=tmp_path / "2389331-map1.dem",
        output_dir=tmp_path / "output",
        match_id="2389331",
        parser_binary="/opt/parser/parser.exe",
        output_format="both",
    )
    return captured["cmd"]


def test_parser_invocation_omits_match_id_flag(monkeypatch, tmp_path: Path):
    cmd = _invoke_and_capture_argv(monkeypatch, tmp_path)
    # The flag the pinned binary rejects must not be rendered...
    assert "-match-id" not in cmd
    # ...and the match-id value must not leak into any other argument either.
    assert "2389331" not in cmd


def test_parser_invocation_passes_required_arguments(monkeypatch, tmp_path: Path):
    cmd = _invoke_and_capture_argv(monkeypatch, tmp_path)
    assert cmd[0] == "/opt/parser/parser.exe"
    assert "-demo" in cmd
    assert str(tmp_path / "2389331-map1.dem") in cmd
    assert "-output" in cmd
    assert str(tmp_path / "output") in cmd
    assert "-format" in cmd
    assert "both" in cmd
    assert "-sampling" in cmd
    assert "-weapon-fire-sample" in cmd


def test_parser_invocation_passes_the_configured_sampling_rate(monkeypatch, tmp_path: Path):
    cmd = _invoke_and_capture_argv(monkeypatch, tmp_path, PARSER_SAMPLING_RATE="64")
    assert cmd[cmd.index("-sampling") + 1] == "64"


def test_parser_invocation_fails_naming_an_unset_sampling_rate(monkeypatch, tmp_path: Path):
    monkeypatch.delenv("PARSER_SAMPLING_RATE", raising=False)
    with pytest.raises(ValueError, match="PARSER_SAMPLING_RATE is not set"):
        _invoke_and_capture_argv(monkeypatch, tmp_path)


def test_parser_invocation_feature_flags_follow_env(monkeypatch, tmp_path: Path):
    cmd = _invoke_and_capture_argv(monkeypatch, tmp_path)
    assert "-enable-economy-events" in cmd
    assert "-pretty" not in cmd

    cmd_toggled = _invoke_and_capture_argv(
        monkeypatch, tmp_path, PARSER_ENABLE_PRETTY="true", PARSER_ENABLE_ECONOMY_EVENTS="false"
    )
    assert "-pretty" in cmd_toggled
    assert "-enable-economy-events" not in cmd_toggled
