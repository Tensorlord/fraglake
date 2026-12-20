"""Retention: old daily versions go, models stay, promoted inputs are kept (spec: retention)."""

from __future__ import annotations

from datetime import timedelta

import pytest

from artifact_store_support import NOW, FakeObjectClient, facts, write
from cs_platform_common.artifact_store import (
    ArtifactStore,
    ArtifactStoreError,
    collect,
    object_key,
    promote,
)

RETENTION_DAYS = 90
OLD = NOW - timedelta(days=RETENTION_DAYS + 1)
RECENT = NOW - timedelta(days=RETENTION_DAYS - 1)
METRICS = {"evaluation_month": "2026-08", "log_loss": 0.6, "references": {}}


@pytest.fixture
def client():
    return FakeObjectClient()


@pytest.fixture
def store(client):
    return ArtifactStore(client)


@pytest.fixture
def registry(tmp_path):
    (tmp_path / "checkout").mkdir()
    return tmp_path / "checkout" / "registry"


def put(store, tmp_path, kind, content, *, at, inputs=(), **fact_changes):
    source = write(tmp_path / "src", f"{kind}-{content.hex()}", content)
    return store.put_version(
        kind=kind,
        name=kind,
        files={"data.bin": source},
        inputs=[i.as_input() for i in inputs],
        facts=facts(**fact_changes),
        created_at=at,
    ).manifest


def run(store, registry, *, apply):
    return collect(store, registry, now=NOW, retention_days=RETENTION_DAYS, apply=apply)


def remaining(store):
    return {manifest.content_id for manifest in store.versions()}


def test_only_daily_versions_older_than_retention_are_collected(store, client, tmp_path, registry):
    old = put(store, tmp_path, "prediction-set", b"old", at=OLD)
    recent = put(store, tmp_path, "prediction-set", b"recent", at=RECENT)
    old_model = put(store, tmp_path, "model", b"model", at=OLD - timedelta(days=900))

    report = run(store, registry, apply=True)

    assert report.deleted_versions == (old.content_id,)
    assert remaining(store) == {recent.content_id, old_model.content_id}
    assert object_key(old.files[0].sha256) not in client.objects


@pytest.mark.parametrize(
    "kind", ["input-snapshot", "rating-history", "feature-set", "prediction-set", "gate-report"]
)
def test_every_daily_kind_is_subject_to_retention(store, tmp_path, registry, kind):
    old = put(store, tmp_path, kind, b"x", at=OLD)
    assert run(store, registry, apply=False).plan.versions == (old,)


def test_a_dry_run_deletes_nothing(store, client, tmp_path, registry):
    put(store, tmp_path, "prediction-set", b"old", at=OLD)
    before = dict(client.objects)

    report = run(store, registry, apply=False)

    assert not report.applied and len(report.plan.versions) == 1
    assert client.objects == before


def test_everything_a_promoted_model_was_made_from_is_kept(store, tmp_path, registry):
    snapshot = put(store, tmp_path, "input-snapshot", b"snap", at=OLD)
    ratings = put(store, tmp_path, "rating-history", b"rat", at=OLD, inputs=[snapshot])
    features = put(store, tmp_path, "feature-set", b"feat", at=OLD, inputs=[ratings])
    model = put(store, tmp_path, "model", b"model", at=OLD, inputs=[features])
    gate = put(
        store,
        tmp_path,
        "gate-report",
        b"gate",
        at=OLD,
        inputs=[model],
        passed=True,
        metrics=METRICS,
    )
    unrelated = put(store, tmp_path, "feature-set", b"unrelated", at=OLD)
    promote(store, registry, model.content_id, release="1.0.0", aliases=["production"])

    report = run(store, registry, apply=True)

    assert report.deleted_versions == (unrelated.content_id,)
    assert remaining(store) == {
        snapshot.content_id,
        ratings.content_id,
        features.content_id,
        model.content_id,
        gate.content_id,
    }


def test_a_version_named_to_keep_stays_but_its_inputs_do_not(store, client, tmp_path, registry):
    snapshot = put(store, tmp_path, "input-snapshot", b"snap", at=OLD)
    ratings = put(store, tmp_path, "rating-history", b"rat", at=OLD, inputs=[snapshot])

    report = collect(
        store,
        registry,
        now=NOW,
        retention_days=RETENTION_DAYS,
        apply=True,
        keep={ratings.content_id},
    )

    assert report.deleted_versions == (snapshot.content_id,)
    assert remaining(store) == {ratings.content_id}
    assert object_key(ratings.files[0].sha256) in client.objects


def test_inputs_of_a_model_that_was_never_promoted_are_collected(store, tmp_path, registry):
    features = put(store, tmp_path, "feature-set", b"feat", at=OLD)
    model = put(store, tmp_path, "model", b"model", at=OLD, inputs=[features])

    run(store, registry, apply=True)

    assert remaining(store) == {model.content_id}


def test_an_object_a_kept_version_lists_is_not_deleted(store, client, tmp_path, registry):
    old = put(store, tmp_path, "prediction-set", b"shared", at=OLD)
    kept = put(store, tmp_path, "feature-set", b"shared", at=RECENT)

    report = run(store, registry, apply=True)

    assert report.deleted_versions == (old.content_id,)
    assert report.plan.objects == {}
    assert object_key(kept.files[0].sha256) in client.objects
    assert ArtifactStore(client).pull(kept.content_id, tmp_path / "p", expected_digest=None)


def test_a_refused_object_delete_keeps_the_manifest_for_the_next_run(
    store, client, tmp_path, registry
):
    old = put(store, tmp_path, "prediction-set", b"old", at=OLD)
    client.refused_deletes.add(object_key(old.files[0].sha256))

    report = run(store, registry, apply=True)

    assert report.deleted_versions == ()
    assert report.problems == (f"AccessDenied: object {old.files[0].sha256}",)
    assert remaining(store) == {old.content_id}

    client.refused_deletes.clear()
    assert run(store, registry, apply=True).deleted_versions == (old.content_id,)


def test_an_unreadable_registry_refuses_before_any_delete(store, client, tmp_path, registry):
    put(store, tmp_path, "prediction-set", b"old", at=OLD)
    registry.mkdir()
    (registry / "stray.txt").write_text("x")
    before = dict(client.objects)

    with pytest.raises(ArtifactStoreError):
        run(store, registry, apply=True)
    assert client.objects == before


@pytest.mark.parametrize("days", [0, -1, 1.5])
def test_retention_must_be_a_positive_whole_number_of_days(store, registry, days):
    with pytest.raises(ArtifactStoreError) as refused:
        collect(store, registry, now=NOW, retention_days=days, apply=False)
    assert refused.value.name == "retention_invalid"
