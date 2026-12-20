"""The artifact store against a disposable SeaweedFS server: write-once is enforced by the server.

Opt-in (needs Docker): ``CS_COMMON_LIVE_SEAWEEDFS=1``. One container of the pinned image serves the
module; its keys are generated here, reach the container through ``docker cp`` from memory, and the
container is removed at the end. Only the S3 port is published, on 127.0.0.1.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import secrets
import subprocess
import tarfile
import threading
import time
import urllib.error
import urllib.request
from datetime import timedelta

import pytest

from artifact_store_support import NOW, facts, write
from cs_platform_common.artifact_store import (
    ACCESS_KEY_ID_VAR,
    SECRET_ACCESS_KEY_VAR,
    ArtifactStore,
    ArtifactStoreError,
    StoreSettings,
    collect,
    open_object_client,
    promote,
    resolve,
)

LIVE_FLAG = "CS_COMMON_LIVE_SEAWEEDFS"
# Pinned with its digest (2026-11-26).
IMAGE = (
    "chrislusf/seaweedfs:4.55"
    "@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9"
)
BUCKET = "cs-ml-artifacts"
S3_PORT = "8333/tcp"
CONFIG_PATH = "etc/seaweedfs/s3.json"
STARTUP_SECONDS = 90
RACING_WRITERS = 16
METRICS = {"evaluation_month": "2026-08", "log_loss": 0.633, "references": {"rank": 0.671}}

pytestmark = pytest.mark.skipif(
    os.environ.get(LIVE_FLAG) != "1",
    reason=f"opt-in: set {LIVE_FLAG}=1 (needs Docker and the pinned SeaweedFS image)",
)


def docker(*arguments: str, stdin: bytes | None = None) -> str:
    result = subprocess.run(
        ["docker", *arguments], input=stdin, capture_output=True, check=True, timeout=120
    )
    return result.stdout.decode("utf-8", "replace").strip()


def _config_archive(access: str, secret: str) -> bytes:
    identities = {
        "identities": [
            {
                "name": "artifact-store",
                "credentials": [{"accessKey": access, "secretKey": secret}],
                "actions": [f"Read:{BUCKET}", f"List:{BUCKET}", f"Write:{BUCKET}"],
            }
        ]
    }
    content = json.dumps(identities).encode()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        directory = tarfile.TarInfo("etc/seaweedfs")
        directory.type, directory.mode = tarfile.DIRTYPE, 0o755
        archive.addfile(directory)
        member = tarfile.TarInfo(CONFIG_PATH)
        member.size, member.mode = len(content), 0o644
        archive.addfile(member, io.BytesIO(content))
    return buffer.getvalue()


def _wait_for_s3(endpoint: str) -> None:
    deadline = time.monotonic() + STARTUP_SECONDS
    while time.monotonic() < deadline:
        try:
            urllib.request.urlopen(endpoint, timeout=2)
        except urllib.error.HTTPError as answer:
            if answer.code == 403:  # an unsigned request: the S3 gateway is up
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise TimeoutError("SeaweedFS S3 did not answer")


def _create_bucket(name: str) -> None:
    deadline = time.monotonic() + STARTUP_SECONDS
    shell = "weed shell -master=localhost:9333"
    while time.monotonic() < deadline:
        docker("exec", name, "sh", "-c", f"echo 's3.bucket.create -name {BUCKET}' | {shell}")
        if BUCKET in docker("exec", name, "sh", "-c", f"echo 's3.bucket.list' | {shell}"):
            return
        time.sleep(1)
    raise TimeoutError("SeaweedFS did not create the bucket")


@pytest.fixture(scope="module")
def settings():
    access, secret = secrets.token_hex(10), secrets.token_hex(20)
    name = f"cs-artifact-store-test-{secrets.token_hex(4)}"
    docker(
        "create", "--name", name, "-p", "127.0.0.1::8333", IMAGE,
        "server", "-dir=/data", "-s3", f"-s3.config=/{CONFIG_PATH}", "-master.telemetry=false",
        "-s3.port.iceberg=0", "-s3.port.lance=0",
    )  # fmt: skip
    try:
        docker("cp", "-", f"{name}:/", stdin=_config_archive(access, secret))
        docker("start", name)
        endpoint = "http://" + docker("port", name, S3_PORT).splitlines()[0]
        _wait_for_s3(endpoint)
        _create_bucket(name)
        yield StoreSettings.from_environment(
            endpoint_url=endpoint,
            bucket=BUCKET,
            environ={ACCESS_KEY_ID_VAR: access, SECRET_ACCESS_KEY_VAR: secret},
        )
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=120)


@pytest.fixture
def client(settings):
    return open_object_client(settings)


def test_the_server_refuses_to_replace_an_object_created_with_if_none_match(client):
    key = f"probe/{secrets.token_hex(8)}.json"
    first, second = b'{"first":1}', b'{"second":2}'

    assert client.create(key, first, sha256=_sha(first)) is True
    assert client.create(key, second, sha256=_sha(second)) is False
    assert client.read(key, 1024) == first


def test_of_racing_writers_of_one_new_key_exactly_one_wins(client):
    key = f"probe/{secrets.token_hex(8)}.json"
    bodies = [f'{{"writer":{index}}}'.encode() for index in range(RACING_WRITERS)]
    results: list[bool] = [False] * RACING_WRITERS
    start = threading.Barrier(RACING_WRITERS)

    def race(index: int) -> None:
        start.wait()
        results[index] = client.create(key, bodies[index], sha256=_sha(bodies[index]))

    threads = [threading.Thread(target=race, args=(index,)) for index in range(RACING_WRITERS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results.count(True) == 1
    assert client.read(key, 1024) == bodies[results.index(True)]


def test_the_server_refuses_bytes_that_do_not_match_their_sha256(client):
    key = f"probe/{secrets.token_hex(32)}"
    with pytest.raises(ArtifactStoreError) as refused:
        client.create(key, b"actual bytes", sha256=_sha(b"other bytes"))
    assert refused.value.name == "store_request_failed"
    assert client.size(key) is None


def test_put_pull_promote_resolve_and_gc_round_trip(client, tmp_path):
    store = ArtifactStore(client)
    registry = tmp_path / "checkout" / "registry"
    registry.parent.mkdir(parents=True)
    tag = secrets.token_hex(4).encode()
    snapshot = store.put_version(
        kind="input-snapshot", name="snapshot", files={"m.parquet": write(tmp_path, "m", tag)},
        inputs=[], facts=facts(), created_at=NOW,
    ).manifest  # fmt: skip
    model = store.put_version(
        kind="model", name="model", files={"coef.json": write(tmp_path, "c", tag + b"model")},
        inputs=[snapshot.as_input()], facts=facts(as_of="2026-09-01"), created_at=NOW,
    ).manifest  # fmt: skip
    again = store.put_version(
        kind="model", name="model rerun", files={"coef.json": tmp_path / "c"},
        inputs=[snapshot.as_input()], facts=facts(as_of="2026-09-01"),
        created_at=NOW + timedelta(days=1),
    )  # fmt: skip
    store.put_version(
        kind="gate-report", name="gates", files={"report.json": write(tmp_path, "g", tag + b"g")},
        inputs=[model.as_input()], facts=facts(passed=True, metrics=METRICS), created_at=NOW,
    )  # fmt: skip

    promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])
    entry = resolve(registry, "model@production")
    pulled = store.pull(entry.content_id, tmp_path / "pulled", expected_digest=entry.digest)

    assert not again.created and again.manifest == model
    assert pulled == model
    assert (tmp_path / "pulled" / "coef.json").read_bytes() == tag + b"model"
    report = collect(store, registry, now=NOW + timedelta(days=365), retention_days=90, apply=False)
    assert snapshot.content_id not in {manifest.content_id for manifest in report.plan.versions}


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()
