"""The model registry: promote rules, alias moves, rollback and resolve (spec: registry)."""

from __future__ import annotations

import json
from datetime import timedelta

import pytest

from artifact_store_support import NOW, FakeObjectClient, facts, write
from cs_platform_common.artifact_store import (
    ArtifactStore,
    ArtifactStoreError,
    promote,
    read_registry,
    resolve,
)

METRICS = {
    "evaluation_month": "2026-08",
    "log_loss": 0.633,
    "references": {"elo": 0.652, "rank": 0.671},
}


@pytest.fixture
def store():
    return ArtifactStore(FakeObjectClient())


@pytest.fixture
def registry(tmp_path):
    return tmp_path / "checkout" / "registry"


@pytest.fixture(autouse=True)
def _checkout(registry):
    registry.parent.mkdir(parents=True)


def store_model(store, tmp_path, label):
    return store.put_version(
        kind="model",
        name=f"model {label}",
        files={"coefficients.json": write(tmp_path, label, label.encode())},
        inputs=[],
        facts=facts(as_of="2026-09-01"),
        created_at=NOW,
    ).manifest


def store_gate_report(store, tmp_path, model, *, passed=True, at=NOW, **fact_changes):
    report = write(
        tmp_path, f"gate-{model.content_id}-{at.isoformat()}".replace(":", ""), str(passed).encode()
    )
    extra = {"passed": passed, **({"metrics": METRICS} if passed else {}), **fact_changes}
    return store.put_version(
        kind="gate-report",
        name="monthly gates",
        files={"report.json": report},
        inputs=[model.as_input()],
        facts=facts(**extra),
        created_at=at,
    ).manifest


def candidate(store, tmp_path, label, **gate):
    model = store_model(store, tmp_path, label)
    store_gate_report(store, tmp_path, model, **gate)
    return model


# ---------------------------------------------------------------- first promotion


def test_promote_writes_one_registry_file_with_the_spec_members(store, tmp_path, registry):
    model = candidate(store, tmp_path, "a")

    result = promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])

    path = registry / f"{model.content_id}.json"
    assert result.files_changed == (path,)
    document = json.loads(path.read_text("utf-8"))
    gate = store.versions(["gate-report"])[0]
    assert document == {
        "schema_version": 1,
        "content_id": model.content_id,
        "digest": model.digest,
        "release": "1.0.0",
        "aliases": ["production"],
        "metrics": METRICS,
        "gate_report": {"content_id": gate.content_id, "passed": True},
    }
    assert resolve(registry, "model@production").content_id == model.content_id
    assert resolve(registry, "model@1.0.0").content_id == model.content_id


def test_promote_refuses_a_model_without_a_gate_report(store, tmp_path, registry):
    model = store_model(store, tmp_path, "a")
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])
    assert refused.value.name == "gate_report_missing"
    assert not registry.exists()


def test_promote_refuses_a_model_whose_gate_report_failed(store, tmp_path, registry):
    model = candidate(store, tmp_path, "a", passed=False)
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])
    assert refused.value.name == "gate_report_failed"
    assert not registry.exists()


def test_the_newest_gate_report_decides(store, tmp_path, registry):
    model = candidate(store, tmp_path, "a")
    store_gate_report(store, tmp_path, model, passed=False, at=NOW + timedelta(hours=1))
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, model.content_id, release="1.0.0", aliases=[])
    assert refused.value.name == "gate_report_failed"


def test_a_gate_report_of_another_model_does_not_count(store, tmp_path, registry):
    candidate(store, tmp_path, "judged")
    model = store_model(store, tmp_path, "unjudged")
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, model.content_id, release="1.0.0", aliases=[])
    assert refused.value.name == "gate_report_missing"


@pytest.mark.parametrize(
    "change",
    [
        {"passed": "yes"},
        {"metrics": {**METRICS, "log_loss": "low"}},
        {"metrics": {"log_loss": 0.6}},
    ],
)
def test_a_malformed_gate_report_is_refused(store, tmp_path, registry, change):
    model = candidate(store, tmp_path, "a", **change)
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, model.content_id, release="1.0.0", aliases=[])
    assert refused.value.name == "gate_report_invalid"


def test_promote_refuses_a_model_the_store_does_not_hold(store, registry):
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, "model-0000abcd", release="1.0.0", aliases=[])
    assert refused.value.name == "version_unknown"


@pytest.mark.parametrize(
    ("identifier", "release", "aliases", "name"),
    [
        ("pred-0000abcd", "1.0.0", [], "not_a_model"),
        ("model-0000abcd", "1.0", [], "release_invalid"),
        ("model-0000abcd", "01.0.0", [], "release_invalid"),
        ("model-0000abcd", "1.0.0", ["Production"], "alias_invalid"),
        ("model-0000abcd", "1.0.0", ["prod--a"], "alias_invalid"),
        ("model-0000abcd", "1.0.0", ["1st"], "alias_invalid"),
    ],
)
def test_promote_refuses_malformed_requests(store, registry, identifier, release, aliases, name):
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, identifier, release=release, aliases=aliases)
    assert refused.value.name == name


# ---------------------------------------------------------------- semver order


def test_a_release_must_follow_the_latest_in_semver_order(store, tmp_path, registry):
    first, second, third = (candidate(store, tmp_path, label) for label in "abc")
    promote(store, registry, first.content_id, release="1.9.0", aliases=[])

    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, second.content_id, release="1.8.9", aliases=[])
    assert refused.value.name == "release_not_after_latest"
    with pytest.raises(ArtifactStoreError) as used:
        promote(store, registry, second.content_id, release="1.9.0", aliases=[])
    assert used.value.name == "release_already_used"

    # 1.10.0 follows 1.9.0 numerically, though it sorts before it as text.
    promote(store, registry, second.content_id, release="1.10.0", aliases=[])
    with pytest.raises(ArtifactStoreError):
        promote(store, registry, third.content_id, release="1.9.1", aliases=[])
    assert set(read_registry(registry)) == {first.content_id, second.content_id}


# ---------------------------------------------------------------- aliases and rollback


def test_an_alias_moves_to_the_newly_promoted_model(store, tmp_path, registry):
    old, new = candidate(store, tmp_path, "old"), candidate(store, tmp_path, "new")
    promote(store, registry, old.content_id, release="1.0.0", aliases=["production"])

    result = promote(store, registry, new.content_id, release="1.1.0", aliases=["production"])

    assert set(result.files_changed) == {
        registry / f"{old.content_id}.json",
        registry / f"{new.content_id}.json",
    }
    assert result.previous_release == "1.0.0"
    entries = read_registry(registry)
    assert entries[old.content_id].aliases == ()
    assert entries[new.content_id].aliases == ("production",)
    assert resolve(registry, "model@production").content_id == new.content_id
    assert resolve(registry, "model@1.0.0").content_id == old.content_id


def test_rollback_promotes_an_earlier_model_again_under_its_own_release(store, tmp_path, registry):
    old, new = candidate(store, tmp_path, "old"), candidate(store, tmp_path, "new")
    promote(store, registry, old.content_id, release="1.0.0", aliases=["production"])
    promote(store, registry, new.content_id, release="1.1.0", aliases=["production"])

    promote(store, registry, old.content_id, release="1.0.0", aliases=["production"])

    assert resolve(registry, "model@production").content_id == old.content_id
    assert read_registry(registry)[new.content_id].aliases == ()
    with pytest.raises(ArtifactStoreError) as refused:
        promote(store, registry, old.content_id, release="2.0.0", aliases=["production"])
    assert refused.value.name == "version_already_promoted"


def test_promoting_again_with_nothing_new_changes_no_file(store, tmp_path, registry):
    model = candidate(store, tmp_path, "a")
    promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])
    assert (
        promote(store, registry, model.content_id, release="1.0.0", aliases=[]).files_changed == ()
    )


# ---------------------------------------------------------------- reading the registry


def test_a_missing_registry_directory_is_empty_but_a_missing_checkout_is_refused(
    tmp_path, registry
):
    assert read_registry(registry) == {}
    with pytest.raises(ArtifactStoreError) as refused:
        read_registry(tmp_path / "nowhere" / "registry")
    assert refused.value.name == "registry_unavailable"


def _promoted(store, tmp_path, registry):
    model = candidate(store, tmp_path, "a")
    promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])
    return model, registry / f"{model.content_id}.json"


def test_a_stray_file_in_the_registry_is_refused(store, tmp_path, registry):
    _promoted(store, tmp_path, registry)
    (registry / "notes.txt").write_text("x")
    with pytest.raises(ArtifactStoreError) as refused:
        read_registry(registry)
    assert refused.value.name == "registry_stray_entry"


def test_a_registry_file_under_another_name_is_refused(store, tmp_path, registry):
    _, path = _promoted(store, tmp_path, registry)
    path.rename(registry / "model-00000000.json")
    with pytest.raises(ArtifactStoreError) as refused:
        read_registry(registry)
    assert refused.value.name == "registry_file_name"


def test_an_alias_held_by_two_models_is_refused(store, tmp_path, registry):
    _, path = _promoted(store, tmp_path, registry)
    other = candidate(store, tmp_path, "b")
    document = json.loads(path.read_text())
    document.update(content_id=other.content_id, digest=other.digest, release="2.0.0")
    (registry / f"{other.content_id}.json").write_text(json.dumps(document))
    with pytest.raises(ArtifactStoreError) as refused:
        read_registry(registry)
    assert refused.value.name == "registry_alias_duplicate"


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d.update(digest="0" * 64),
        lambda d: d.update(release="v1"),
        lambda d: d.update(aliases=["production", "production"]),
        lambda d: d["gate_report"].update(passed=False),
        lambda d: d.pop("metrics"),
        lambda d: d.update(extra=1),
    ],
)
def test_a_registry_file_edited_out_of_shape_is_refused(store, tmp_path, registry, change):
    _, path = _promoted(store, tmp_path, registry)
    document = json.loads(path.read_text())
    change(document)
    path.write_text(json.dumps(document))
    with pytest.raises(ArtifactStoreError) as refused:
        read_registry(registry)
    assert refused.value.name == "registry_file_invalid"


@pytest.mark.parametrize(
    ("reference", "name"),
    [
        ("model@staging", "reference_unknown"),
        ("model@2.0.0", "reference_unknown"),
        ("feature-set@production", "reference_invalid"),
        ("model", "reference_invalid"),
    ],
)
def test_resolve_refuses_what_the_registry_does_not_name(
    store, tmp_path, registry, reference, name
):
    _promoted(store, tmp_path, registry)
    with pytest.raises(ArtifactStoreError) as refused:
        resolve(registry, reference)
    assert refused.value.name == name


def test_moving_aliases_needs_the_model_in_the_store(store, tmp_path, registry):
    model, path = _promoted(store, tmp_path, registry)
    other = ArtifactStore(FakeObjectClient())
    with pytest.raises(ArtifactStoreError) as refused:
        promote(other, registry, model.content_id, release="1.0.0", aliases=[])
    assert refused.value.name == "version_unknown"
    assert path.exists()
