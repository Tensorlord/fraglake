"""Files by sha256, write-once version manifests, lineage and verified pulls, on an in-memory S3."""

from __future__ import annotations

import hashlib
from datetime import timedelta

import pytest

from artifact_store_support import NOW, FakeObjectClient, facts, write
from cs_platform_common.artifact_store import ArtifactStore, ArtifactStoreError, object_key
from cs_platform_common.artifact_store.manifest import encode_manifest


@pytest.fixture
def client():
    return FakeObjectClient()


@pytest.fixture
def store(client):
    return ArtifactStore(client)


def put(store, tmp_path, kind="prediction-set", contents=None, inputs=(), **changes):
    contents = contents or {"map.parquet": b"map rows", "nested/series.parquet": b"series rows"}
    files = {path: write(tmp_path / "src" / kind, path, data) for path, data in contents.items()}
    arguments = {
        "kind": kind,
        "name": f"{kind} test",
        "files": files,
        "inputs": list(inputs),
        "facts": facts(),
        "created_at": NOW,
        **changes,
    }
    return store.put_version(**arguments)


# ---------------------------------------------------------------- files by sha256


def test_a_file_is_stored_under_its_sha256_and_read_back(store, client, tmp_path):
    source = write(tmp_path, "f.bin", b"payload")
    sha = hashlib.sha256(b"payload").hexdigest()

    assert store.put_file(source) == sha
    assert client.objects == {f"objects/sha256/{sha[:2]}/{sha}": b"payload"}
    store.get_file(sha, 7, tmp_path / "out.bin")
    assert (tmp_path / "out.bin").read_bytes() == b"payload"


def test_the_same_content_is_stored_once(store, client, tmp_path):
    store.put_file(write(tmp_path, "a", b"same"))
    store.put_file(write(tmp_path, "b", b"same"))
    assert len(client.objects) == 1


def test_a_corrupted_object_is_refused_and_nothing_appears(store, client, tmp_path):
    sha = store.put_file(write(tmp_path, "f", b"payload"))
    client.objects[object_key(sha)] = b"paylaod"
    target = tmp_path / "out"

    with pytest.raises(ArtifactStoreError) as refused:
        store.get_file(sha, 7, target)

    assert refused.value.name == "object_digest_mismatch"
    assert list(tmp_path.iterdir()) == [tmp_path / "f"]


def test_a_missing_object_is_refused(store, tmp_path):
    with pytest.raises(ArtifactStoreError) as refused:
        store.get_file("0" * 64, 1, tmp_path / "out")
    assert refused.value.name == "object_missing"
    assert not (tmp_path / "out").exists()


# ---------------------------------------------------------------- versions


def test_a_version_stores_its_objects_then_its_manifest_last(store, client, tmp_path):
    stored = put(store, tmp_path)

    manifest = stored.manifest
    assert stored.created
    assert client.created[-1] == f"versions/prediction-set/{manifest.content_id}.json"
    assert sorted(client.created[:-1]) == sorted(object_key(e.sha256) for e in manifest.files)
    assert client.objects[client.created[-1]] == encode_manifest(manifest)
    assert store.read_version(manifest.content_id) == manifest


def test_a_rerun_keeps_the_first_manifest_unchanged(store, client, tmp_path):
    first = put(store, tmp_path).manifest
    stored_bytes = client.objects[first.key]

    again = put(store, tmp_path, created_at=NOW + timedelta(days=1), facts=facts(run=2))

    assert not again.created
    assert again.manifest == first
    assert client.objects[first.key] == stored_bytes


def test_a_manifest_is_never_replaced_by_other_bytes_at_its_key(store, client, tmp_path):
    manifest = put(store, tmp_path).manifest
    stored_bytes = client.objects[manifest.key]

    assert client.create(manifest.key, b"{}", sha256=hashlib.sha256(b"{}").hexdigest()) is False
    assert client.objects[manifest.key] == stored_bytes


def test_another_versions_manifest_at_the_key_is_refused(store, client, tmp_path):
    planted = put(store, tmp_path / "planted", contents={"x": b"other"}).manifest
    target = put(store, tmp_path / "probe").manifest
    del client.objects[target.key]
    client.objects[target.key] = client.objects[planted.key]

    with pytest.raises(ArtifactStoreError) as refused:
        put(store, tmp_path / "probe")

    assert refused.value.name == "version_manifest_invalid"
    assert client.objects[target.key] == client.objects[planted.key]


def test_lineage_inputs_are_recorded_and_must_be_stored(store, tmp_path):
    snapshot = put(store, tmp_path, "input-snapshot", {"matches.parquet": b"m"}).manifest
    ratings = put(
        store, tmp_path, "rating-history", {"r.parquet": b"r"}, inputs=[snapshot.as_input()]
    ).manifest

    assert ratings.inputs == (snapshot.as_input(),)
    assert store.read_version(ratings.content_id).inputs == (snapshot.as_input(),)


def test_an_input_the_store_does_not_hold_is_refused_before_anything_is_written(
    store, client, tmp_path
):
    other = ArtifactStore(FakeObjectClient())
    absent = put(other, tmp_path, "input-snapshot", {"m": b"m"}).manifest

    with pytest.raises(ArtifactStoreError) as refused:
        put(store, tmp_path, inputs=[absent.as_input()])

    assert refused.value.name == "input_unknown"
    assert client.objects == {}


def test_a_file_whose_bytes_do_not_match_the_sent_digest_is_refused_by_the_server(
    store, client, tmp_path
):
    class Corrupting(FakeObjectClient):
        def create(self, key, body, *, sha256):
            return super().create(key, b"changed in transit", sha256=sha256)

    with pytest.raises(ArtifactStoreError) as refused:
        put(ArtifactStore(Corrupting()), tmp_path)
    assert refused.value.name == "store_request_failed"


def test_versions_lists_every_manifest_by_kind_then_time(store, tmp_path):
    late = put(store, tmp_path, contents={"a": b"1"}, created_at=NOW + timedelta(hours=1))
    early = put(store, tmp_path, contents={"b": b"2"})
    model = put(store, tmp_path, "model", {"m": b"3"})

    listed = store.versions()

    assert [m.content_id for m in listed] == [
        early.manifest.content_id,
        late.manifest.content_id,
        model.manifest.content_id,
    ]
    assert store.versions(["model"]) == [model.manifest]


def test_a_stray_key_among_manifests_is_refused(store, client, tmp_path):
    put(store, tmp_path)
    client.objects["versions/prediction-set/notes.txt"] = b"x"
    with pytest.raises(ArtifactStoreError) as refused:
        store.versions()
    assert refused.value.name == "version_manifest_invalid"


def test_an_unknown_content_id_reads_as_none_and_is_refused_where_required(store):
    assert store.read_version("model-00000000") is None
    with pytest.raises(ArtifactStoreError) as refused:
        store.require_version("model-00000000")
    assert refused.value.name == "version_unknown"


# ---------------------------------------------------------------- pull


def test_pull_writes_every_file_verified(store, tmp_path):
    manifest = put(store, tmp_path).manifest
    destination = tmp_path / "pulled"

    pulled = store.pull(manifest.content_id, destination, expected_digest=manifest.digest)

    assert pulled == manifest
    assert (destination / "map.parquet").read_bytes() == b"map rows"
    assert (destination / "nested" / "series.parquet").read_bytes() == b"series rows"


def test_pull_refuses_a_file_whose_object_changed_and_never_writes_it(store, client, tmp_path):
    manifest = put(store, tmp_path).manifest
    entry = next(e for e in manifest.files if e.path == "map.parquet")
    client.objects[object_key(entry.sha256)] = b"map rowz"
    destination = tmp_path / "pulled"

    with pytest.raises(ArtifactStoreError) as refused:
        store.pull(manifest.content_id, destination, expected_digest=None)

    assert refused.value.name == "object_digest_mismatch"
    assert not (destination / "map.parquet").exists()
    assert not (destination / "map.parquet.partial").exists()


def test_pull_refuses_a_version_whose_digest_is_not_the_expected_one(store, tmp_path):
    manifest = put(store, tmp_path).manifest
    with pytest.raises(ArtifactStoreError) as refused:
        store.pull(manifest.content_id, tmp_path / "p", expected_digest="0" * 64)
    assert refused.value.name == "version_differs"
    assert not (tmp_path / "p").exists()


def test_pull_of_an_unknown_version_is_refused(store, tmp_path):
    with pytest.raises(ArtifactStoreError) as refused:
        store.pull("pred-00000000", tmp_path / "p", expected_digest=None)
    assert refused.value.name == "version_unknown"
