"""Canonical JSON, the identity digest, content ids and version manifests (spec: artifact store)."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime

import pytest

from artifact_store_support import CONFIG_HASH, GIT_COMMIT, NOW, facts
from cs_platform_common.artifact_store import (
    KINDS,
    ArtifactStoreError,
    FileEntry,
    InputRef,
    build_manifest,
    content_id,
    identity_digest,
    kind_of,
    parse_manifest,
)
from cs_platform_common.artifact_store.canonical import canonical_json, parse_strict_json
from cs_platform_common.artifact_store.manifest import encode_manifest

SHA_A = hashlib.sha256(b"a").hexdigest()
SHA_B = hashlib.sha256(b"b").hexdigest()
FILE_A = FileEntry("predictions/map.parquet", 1, SHA_A)
FILE_B = FileEntry("series.parquet", 1, SHA_B)


def an_input(kind: str = "feature-set", seed: bytes = b"input") -> InputRef:
    digest = hashlib.sha256(seed).hexdigest()
    return InputRef(kind, content_id(kind, digest), digest)


def manifest(**changes):
    arguments = {
        "kind": "prediction-set",
        "name": "daily 2026-09-20",
        "files": [FILE_A, FILE_B],
        "inputs": [an_input()],
        "facts": facts(),
        "created_at": NOW,
        **changes,
    }
    return build_manifest(**arguments)


# ---------------------------------------------------------------- canonical JSON


def test_canonical_json_sorts_keys_drops_whitespace_and_keeps_utf8():
    assert canonical_json({"b": 1, "a": ["ż", 2]}) == '{"a":["ż",2],"b":1}'.encode()


def test_canonical_json_is_the_same_for_any_member_order():
    assert canonical_json({"x": 1, "y": {"p": 1, "q": 2}}) == canonical_json(
        {"y": {"q": 2, "p": 1}, "x": 1}
    )


def test_canonical_json_refuses_nan():
    with pytest.raises(ArtifactStoreError) as refused:
        canonical_json({"x": float("nan")})
    assert refused.value.name == "value_not_json"


@pytest.mark.parametrize("text", [b'{"a": 1, "a": 2}', b'{"a": NaN}', b'{"a": Infinity}', b"\xff"])
def test_strict_reading_refuses_repeated_keys_non_numbers_and_non_utf8(text):
    with pytest.raises(ArtifactStoreError) as refused:
        parse_strict_json(text, "bad_document")
    assert refused.value.name == "bad_document"


# ---------------------------------------------------------------- identity and content id


def test_digest_is_sha256_of_canonical_identity_and_content_id_its_prefix():
    ref = an_input()
    expected_identity = {
        "kind": "prediction-set",
        "files": [
            {"path": "predictions/map.parquet", "bytes": 1, "sha256": SHA_A},
            {"path": "series.parquet", "bytes": 1, "sha256": SHA_B},
        ],
        "inputs": [{"kind": ref.kind, "content_id": ref.content_id, "digest": ref.digest}],
    }
    expected = hashlib.sha256(
        json.dumps(expected_identity, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()

    digest = identity_digest("prediction-set", [FILE_B, FILE_A], [ref])

    assert digest == expected
    assert content_id("prediction-set", digest) == f"pred-{expected[:8]}"


@pytest.mark.parametrize(
    ("kind", "prefix"),
    [
        ("input-snapshot", "snap"),
        ("rating-history", "rating"),
        ("feature-set", "feat"),
        ("prediction-set", "pred"),
        ("model", "model"),
        ("gate-report", "gate"),
    ],
)
def test_every_spec_kind_has_a_prefix_and_round_trips(kind, prefix):
    identifier = content_id(kind, SHA_A)

    assert identifier == f"{prefix}-{SHA_A[:8]}"
    assert kind_of(identifier) == kind


def test_the_kinds_are_exactly_the_spec_kinds():
    assert set(KINDS) == {
        "input-snapshot",
        "rating-history",
        "feature-set",
        "prediction-set",
        "model",
        "gate-report",
    }


@pytest.mark.parametrize(
    "identifier", ["pred-1234567", "pred-1234567G", "unknown-12345678", "pred12345678", None, ""]
)
def test_a_string_that_is_no_content_id_is_refused(identifier):
    with pytest.raises(ArtifactStoreError) as refused:
        kind_of(identifier)
    assert refused.value.name == "content_id_invalid"


def test_identity_ignores_listing_order():
    first, second = an_input(seed=b"1"), an_input("rating-history", b"2")
    assert identity_digest("model", [FILE_A, FILE_B], [first, second]) == identity_digest(
        "model", [FILE_B, FILE_A], [second, first]
    )


@pytest.mark.parametrize(
    ("files", "inputs", "kind"),
    [
        ([FILE_A, FileEntry("series.parquet", 2, SHA_B)], [an_input()], "prediction-set"),
        ([FILE_A, FileEntry("series.parquet", 1, SHA_A)], [an_input()], "prediction-set"),
        ([FILE_A, FileEntry("other.parquet", 1, SHA_B)], [an_input()], "prediction-set"),
        ([FILE_A, FILE_B], [an_input(seed=b"other")], "prediction-set"),
        ([FILE_A, FILE_B], [], "prediction-set"),
        ([FILE_A, FILE_B], [an_input()], "feature-set"),
    ],
)
def test_any_change_of_kind_files_or_inputs_is_another_identity(files, inputs, kind):
    reference = identity_digest("prediction-set", [FILE_A, FILE_B], [an_input()])
    assert identity_digest(kind, files, inputs) != reference


def test_name_time_and_facts_are_not_identity():
    first = manifest()
    second = manifest(
        name="rerun", created_at=datetime(2027, 1, 1, tzinfo=NOW.tzinfo), facts=facts(extra=1)
    )
    assert (first.digest, first.content_id) == (second.digest, second.content_id)


@pytest.mark.parametrize(
    "path", ["", "/abs", "../up", "a/../b", "a//b", ".hidden", "a\\b", "C:x", "a/", "a b"]
)
def test_a_file_path_that_could_leave_the_version_directory_is_refused(path):
    with pytest.raises(ArtifactStoreError) as refused:
        FileEntry(path, 1, SHA_A)
    assert refused.value.name == "file_entry_invalid"


def test_two_files_under_one_path_are_refused():
    with pytest.raises(ArtifactStoreError) as refused:
        identity_digest("model", [FILE_A, FileEntry(FILE_A.path, 1, SHA_B)], [])
    assert refused.value.name == "file_path_repeated"


def test_a_path_that_is_both_file_and_directory_is_refused():
    with pytest.raises(ArtifactStoreError) as refused:
        identity_digest("model", [FileEntry("a", 1, SHA_A), FileEntry("a/b", 1, SHA_B)], [])
    assert refused.value.name == "file_path_conflict"


def test_an_input_whose_content_id_is_not_its_digests_is_refused():
    with pytest.raises(ArtifactStoreError) as refused:
        InputRef("feature-set", content_id("feature-set", SHA_A), SHA_B)
    assert refused.value.name == "input_invalid"


# ---------------------------------------------------------------- manifests


def test_manifest_holds_the_spec_members_and_reads_back_unchanged():
    built = manifest()
    document = json.loads(encode_manifest(built))

    assert set(document) == {
        "schema_version",
        "kind",
        "content_id",
        "digest",
        "name",
        "created_at",
        "files",
        "inputs",
        "facts",
    }
    assert document["schema_version"] == 1
    assert document["created_at"] == "2026-12-01T12:00:00.000000Z"
    assert document["facts"] == {
        "config_hash": CONFIG_HASH,
        "as_of": "2026-09-20",
        "git_commit": GIT_COMMIT,
    }
    assert parse_manifest(encode_manifest(built)) == built


@pytest.mark.parametrize("missing", ["config_hash", "as_of", "git_commit"])
def test_a_manifest_without_a_required_fact_is_refused(missing):
    incomplete = facts()
    del incomplete[missing]
    with pytest.raises(ArtifactStoreError) as refused:
        manifest(facts=incomplete)
    assert refused.value.name == "version_manifest_invalid"


@pytest.mark.parametrize(
    "change",
    [
        {"config_hash": "C" * 64},
        {"config_hash": "c" * 63},
        {"as_of": "2026-02-30"},
        {"as_of": "20260920"},
        {"git_commit": "a" * 39},
        {"git_commit": 1},
        {"score": float("inf")},
    ],
)
def test_malformed_facts_are_refused(change):
    with pytest.raises(ArtifactStoreError):
        manifest(facts=facts(**change))


def test_a_naive_creation_time_is_refused():
    with pytest.raises(ArtifactStoreError) as refused:
        manifest(created_at=datetime(2026, 12, 1))
    assert refused.value.name == "timestamp_invalid"


def test_a_version_without_files_is_refused():
    with pytest.raises(ArtifactStoreError):
        manifest(files=[])


@pytest.mark.parametrize("name", ["", " padded", "two\nlines", "x" * 201])
def test_a_name_that_is_not_one_short_line_is_refused(name):
    with pytest.raises(ArtifactStoreError):
        manifest(name=name)


def _tampered(change):
    document = json.loads(encode_manifest(manifest()))
    change(document)
    return json.dumps(document).encode()


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d["files"][0].update(bytes=2),
        lambda d: d["files"][0].update(sha256="0" * 64),
        lambda d: d["inputs"].clear(),
        lambda d: d.update(digest="0" * 64),
        lambda d: d.update(content_id="pred-00000000"),
        lambda d: d.update(kind="feature-set"),
        lambda d: d.update(schema_version=1.0),
        lambda d: d.update(schema_version=2),
        lambda d: d.update(extra=1),
        lambda d: d.pop("name"),
        lambda d: d.update(created_at="2026-12-01T12:00:00Z"),
        lambda d: d["files"].reverse(),
    ],
)
def test_a_manifest_edited_by_hand_is_refused(change):
    with pytest.raises(ArtifactStoreError) as refused:
        parse_manifest(_tampered(change))
    assert refused.value.name == "version_manifest_invalid"
