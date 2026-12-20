import json
import sys
import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WRAPPER_PATH = REPO_ROOT / "docker" / "parser_image" / "run_parser.py"
WRAPPER_SPEC = importlib.util.spec_from_file_location("parser_wrapper_module", WRAPPER_PATH)
wrapper = importlib.util.module_from_spec(WRAPPER_SPEC)
assert WRAPPER_SPEC is not None and WRAPPER_SPEC.loader is not None
WRAPPER_SPEC.loader.exec_module(wrapper)


def _parse_json_stdout(stdout_text: str) -> dict:
    lines = [line.strip() for line in stdout_text.splitlines() if line.strip()]
    return json.loads(lines[-1])


def test_resolve_output_format_rejects_invalid_value(monkeypatch):
    monkeypatch.setenv("PARSER_OUTPUT_FORMAT", "xml")
    with pytest.raises(ValueError, match="Invalid PARSER_OUTPUT_FORMAT"):
        wrapper.resolve_output_format()


def test_collect_output_files_matrix(tmp_path: Path):
    (tmp_path / "kill_events.json").write_text("{}", encoding="utf-8")
    (tmp_path / "kill_events.parquet").write_bytes(b"PAR1")

    json_files, parquet_files = wrapper.collect_output_files(tmp_path, "json")
    assert [p.name for p in json_files] == ["kill_events.json"]
    assert parquet_files == []

    json_files, parquet_files = wrapper.collect_output_files(tmp_path, "parquet")
    assert json_files == []
    assert [p.name for p in parquet_files] == ["kill_events.parquet"]

    json_files, parquet_files = wrapper.collect_output_files(tmp_path, "both")
    assert [p.name for p in json_files] == ["kill_events.json"]
    assert [p.name for p in parquet_files] == ["kill_events.parquet"]


@pytest.mark.parametrize(
    "output_format,expected_keys,unexpected_keys",
    [
        ("json", {"local_json_path", "files_created"}, {"local_parquet_path", "parquet_files_created"}),
        ("parquet", {"local_parquet_path", "parquet_files_created"}, {"local_json_path", "files_created"}),
        (
            "both",
            {"local_json_path", "files_created", "local_parquet_path", "parquet_files_created"},
            set(),
        ),
    ],
)
def test_main_local_mode_emits_expected_contract_keys(
    monkeypatch,
    tmp_path: Path,
    capsys,
    output_format: str,
    expected_keys: set[str],
    unexpected_keys: set[str],
):
    local_output_dir = tmp_path / "local-output"
    demo_file_path = tmp_path / "demo.dem"
    demo_file_path.write_bytes(b"demo")
    monkeypatch.setenv("DEMO_FILE_PATH", str(demo_file_path))
    monkeypatch.setenv("MATCH_ID", "2389331")
    monkeypatch.setenv("LOCAL_OUTPUT_DIR", str(local_output_dir))
    monkeypatch.setenv("PARSER_OUTPUT_FORMAT", output_format)

    wrapper.TEMP_DIR = tmp_path / "temp"
    monkeypatch.setattr(wrapper, "write_result_file", lambda result: None)

    def _fake_run_parser(
        demo_path: Path,
        output_dir: Path,
        match_id: str,
        parser_binary: str,
        format_value: str,
    ) -> None:
        output_dir.mkdir(parents=True, exist_ok=True)
        if format_value in ("json", "both"):
            (output_dir / "kill_events.json").write_text("{}", encoding="utf-8")
        if format_value in ("parquet", "both"):
            (output_dir / "kill_events.parquet").write_bytes(b"PAR1")

    monkeypatch.setattr(wrapper, "run_parser", _fake_run_parser)
    monkeypatch.setattr(sys, "exit", lambda code=0: (_ for _ in ()).throw(SystemExit(code)))

    with pytest.raises(SystemExit) as exc:
        wrapper.main()
    assert exc.value.code == 0

    payload = _parse_json_stdout(capsys.readouterr().out)
    for key in expected_keys:
        assert key in payload
    for key in unexpected_keys:
        assert key not in payload
