"""The images a release builds on the host, tagged with the release id."""

from __future__ import annotations

from dataclasses import dataclass

from platform_release.release_manifest import is_commit

# Of a release named by its commit (delivered before release ids).
TAG_LENGTH = 12


@dataclass(frozen=True)
class ImageBuild:
    repository: str
    # Both relative to the release directory.
    dockerfile: str
    context: str


SILVER = ImageBuild("cs-lake-silver", "silver/docker/Dockerfile", "silver")
GOLD = ImageBuild("cs-lake-gold", "pipeline/docker/Dockerfile.gold-dbt", "gold")
AIRFLOW = ImageBuild("cs-airflow", "pipeline/docker/Dockerfile.airflow", "pipeline")
IMAGE_BUILDS = (SILVER, GOLD, AIRFLOW)


def image_tag(release_id: str) -> str:
    return release_id[:TAG_LENGTH] if is_commit(release_id) else release_id


def image_name(repository: str, release_id: str) -> str:
    return f"{repository}:{image_tag(release_id)}"
