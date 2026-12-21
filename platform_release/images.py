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
    # (build argument, earlier image of IMAGE_BUILDS): the build gets that image of its release.
    image_arguments: tuple[tuple[str, ImageBuild], ...] = ()


SILVER = ImageBuild("cs-lake-silver", "silver/docker/Dockerfile", "silver")
# The gold image carries the silver libraries too: a silver-gold lake run runs both in it.
GOLD = ImageBuild(
    "cs-lake-gold",
    "pipeline/docker/Dockerfile.gold-dbt",
    "gold",
    (("SILVER_IMAGE", SILVER),),
)
AIRFLOW = ImageBuild("cs-airflow", "pipeline/docker/Dockerfile.airflow", "pipeline")
IMAGE_BUILDS = (SILVER, GOLD, AIRFLOW)


def image_tag(release_id: str) -> str:
    return release_id[:TAG_LENGTH] if is_commit(release_id) else release_id


def image_name(repository: str, release_id: str) -> str:
    return f"{repository}:{image_tag(release_id)}"
