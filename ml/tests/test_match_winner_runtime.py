"""Production wiring of the match winner jobs: credentials from the environment only, the TLS rule of the platform
database, the Rill refresh as a warning (spec "Jobs", "Rill"), exit 1 when a credential is missing. The recorded
code commit: the git checkout's HEAD, or in a delivered release tree (no ``.git``) the commit of its release.json."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # platform_release, which writes release.json

from match_winner_jobs_support import write_config  # noqa: E402
from match_winner_model import runtime  # noqa: E402
from match_winner_model.__main__ import EXIT_RUN_FAILED, main  # noqa: E402
from match_winner_model.config import load_config  # noqa: E402
from platform_release.release_manifest import MANIFEST_FILE, ReleaseManifest  # noqa: E402

CREDENTIALS = {"PLATFORM_PG_USER": "reader", "PLATFORM_PG_PASSWORD": "secret-test-only"}


@pytest.fixture()
def config(tmp_path):
    return load_config(write_config(tmp_path))


@pytest.mark.parametrize("missing", sorted(CREDENTIALS))
def test_database_settings_need_both_variables(config, missing):
    environ = {k: v for k, v in CREDENTIALS.items() if k != missing}
    with pytest.raises(runtime.RuntimeSetupError, match=missing):
        runtime.database_settings(config, environ)


def test_database_settings_follow_the_config_and_mask_the_password(tmp_path):
    loopback = load_config(write_config(tmp_path, database={"host": "127.0.0.1", "port": 5433}))
    options = runtime.database_settings(loopback, CREDENTIALS).libpq_options()
    assert {k: options[k] for k in ("host", "port", "dbname", "user", "sslmode")} == {
        "host": "127.0.0.1", "port": 5433, "dbname": "cs_platform", "user": "reader", "sslmode": "disable"}
    assert "secret-test-only" not in repr(options)


def test_remote_database_requires_tls(tmp_path):
    remote = load_config(write_config(tmp_path, database={"host": "db.example.net"}))
    assert runtime.database_settings(remote, CREDENTIALS).libpq_options()["sslmode"] == "require"


@pytest.mark.parametrize("command", ["daily", "promote"])
def test_missing_store_keys_exit_1_before_reading_data(tmp_path, monkeypatch, command):
    monkeypatch.setattr(runtime, "process_environment", lambda: dict(CREDENTIALS))
    path = write_config(tmp_path)
    argv = [command, "--config", str(path)] + (["model-00000000", "--release", "1.0.0"] if command == "promote"
                                                else [])
    assert main(argv) == EXIT_RUN_FAILED


class _Recorder(BaseHTTPRequestHandler):
    requests: list = []
    status = 200

    def do_POST(self):  # noqa: N802 (http.server API)
        body = self.rfile.read(int(self.headers["Content-Length"]))
        type(self).requests.append((self.path, json.loads(body)))
        self.send_response(type(self).status)
        self.end_headers()

    def log_message(self, *args):
        pass


@pytest.fixture()
def rill():
    server = HTTPServer(("127.0.0.1", 0), _Recorder)
    _Recorder.requests = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server, _Recorder
    server.shutdown()


def test_rill_refresh_posts_the_trigger(rill):
    server, recorder = rill
    recorder.status = 200
    url = f"http://127.0.0.1:{server.server_port}/v1/instances/default/trigger"
    assert runtime.refresh_rill(url) is None
    # The literal body Rill accepts: it answers 200 to a field it does not know and refreshes nothing.
    assert recorder.requests == [("/v1/instances/default/trigger", {"all": True})]


def test_rill_refresh_failure_is_a_warning(rill):
    server, recorder = rill
    recorder.status = 500
    assert "500" in runtime.refresh_rill(f"http://127.0.0.1:{server.server_port}/trigger")
    server.shutdown()
    assert runtime.refresh_rill("http://127.0.0.1:9/trigger")  # nothing listens: a warning, no exception


RELEASE_COMMIT = "0123456789abcdef0123456789abcdef01234567"


@pytest.fixture()
def release_tree(tmp_path, monkeypatch):
    """The job package's directory in a release tree: no ``.git``, and git may not look above ``tmp_path``."""
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    package = tmp_path / "release" / "ml" / "match_winner_model"
    package.mkdir(parents=True)
    return package


def write_release_manifest(package: Path, text: str) -> None:
    (package.parents[1] / MANIFEST_FILE).write_text(text, encoding="utf-8")


def delivered_manifest() -> str:
    """``release.json`` as the delivery renders it."""
    return ReleaseManifest("20261215t101500z-0123456789ab", RELEASE_COMMIT).render()


def test_a_release_tree_reports_the_commit_of_its_release_json(release_tree):
    write_release_manifest(release_tree, delivered_manifest())
    assert runtime.git_commit(release_tree) == RELEASE_COMMIT


def test_a_release_tree_needs_no_git_command(release_tree, monkeypatch):
    def no_git(*args, **kwargs):
        raise FileNotFoundError("git")

    monkeypatch.setattr(runtime.subprocess, "run", no_git)
    write_release_manifest(release_tree, delivered_manifest())
    assert runtime.git_commit(release_tree) == RELEASE_COMMIT


def test_code_outside_a_checkout_and_a_release_tree_has_no_commit(release_tree):
    with pytest.raises(runtime.RuntimeSetupError, match="release.json"):
        runtime.git_commit(release_tree)


@pytest.mark.parametrize("text", [
    "not json",
    "[]",
    json.dumps({"version": 2}),
    json.dumps({"version": 2, "commit": RELEASE_COMMIT[:12]}),
    json.dumps({"version": 2, "commit": 1}),
], ids=["not-json", "not-an-object", "no-commit", "short-commit", "not-a-string"])
def test_a_release_json_without_a_full_commit_is_refused(release_tree, text):
    write_release_manifest(release_tree, text)
    with pytest.raises(runtime.RuntimeSetupError, match="release.json"):
        runtime.git_commit(release_tree)


@pytest.mark.skipif(shutil.which("git") is None, reason="needs git")
def test_a_git_checkout_reports_its_head_not_a_release_json(release_tree):
    checkout = release_tree.parents[1]
    identity = {f"GIT_{role}_{key}": value for role in ("AUTHOR", "COMMITTER")
                for key, value in (("NAME", "test"), ("EMAIL", "test@users.noreply.github.com"))}

    def git(*argv: str) -> str:
        return subprocess.run(["git", "-C", str(checkout), *argv], env={**os.environ, **identity},
                              capture_output=True, text=True, check=True).stdout.strip()

    git("init", "--quiet")
    git("-c", "commit.gpgsign=false", "commit", "--quiet", "--allow-empty", "-m", "code")
    write_release_manifest(release_tree, delivered_manifest())
    assert runtime.git_commit(release_tree) == git("rev-parse", "HEAD")
