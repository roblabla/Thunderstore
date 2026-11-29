import logging

from celery import shared_task  # type: ignore
from django.core.cache import cache

from thunderstore.core.settings import CeleryQueues
from thunderstore.repository.api.experimental.views.package_index import (
    update_api_experimental_package_index,
)
from thunderstore.repository.api.v1.tasks import (
    update_api_v1_caches,
    update_api_v1_chunked_package_caches,
    update_community_chunked_package_cache,
)
from thunderstore.utils.decorators import run_after_commit

logger = logging.getLogger(__name__)

CHUNKED_CACHE_LOCK_KEY = "lock.update_chunked_community_package_caches"
# Caps how long a run that dies without releasing the lock can block later
# rebuilds. Runs that finish normally release the lock immediately.
CHUNKED_CACHE_LOCK_TIMEOUT = 60 * 60

# Changes to a community's listings within this window collapse into a single
# cache rebuild, so a batch upload doesn't queue one rebuild per package.
CHUNKED_CACHE_REBUILD_DEBOUNCE_SECONDS = 30


@shared_task(
    name="thunderstore.repository.tasks.update_api_caches",
    queue=CeleryQueues.BackgroundCache,
)
def update_api_caches():
    update_api_v1_caches()


@shared_task(
    name="thunderstore.repository.tasks.update_experimental_package_index",
    queue=CeleryQueues.BackgroundLongRunning,
    soft_time_limit=60 * 60 * 23,
    time_limit=60 * 60 * 24,
)
def update_experimental_package_index():
    update_api_experimental_package_index()


@shared_task(
    name="thunderstore.repository.tasks.update_chunked_package_caches",
    queue=CeleryQueues.BackgroundLongRunning,
    soft_time_limit=60 * 60 * 23,
    time_limit=60 * 60 * 24,
)
def update_chunked_community_package_caches():
    # Rebuilding every community can outlast the beat interval. Without this
    # guard the next tick would start a second, concurrent rebuild.
    if not cache.add(
        CHUNKED_CACHE_LOCK_KEY,
        "1",
        timeout=CHUNKED_CACHE_LOCK_TIMEOUT,
    ):
        logger.info("Chunked package cache rebuild already in progress, skipping")
        return

    try:
        update_api_v1_chunked_package_caches()
    finally:
        cache.delete(CHUNKED_CACHE_LOCK_KEY)


@shared_task(
    name="thunderstore.repository.tasks.update_community_chunked_package_cache",
    queue=CeleryQueues.BackgroundLongRunning,
    soft_time_limit=60 * 60 * 23,
    time_limit=60 * 60 * 24,
)
def update_community_chunked_package_cache_task(community_id: int):
    update_community_chunked_package_cache(community_id)


@run_after_commit
def schedule_chunked_cache_rebuild(community_id: int) -> None:
    """
    Queue a rebuild of a community's chunked package list cache once the
    current transaction commits.

    The v1 package-listing-index endpoint that mod managers poll reads this
    cache, so rebuilding it on change keeps newly uploaded packages visible
    without polling every community on a timer.
    """
    key = f"chunked_cache_rebuild_scheduled.{community_id}"
    if cache.add(key, "1", timeout=CHUNKED_CACHE_REBUILD_DEBOUNCE_SECONDS):
        update_community_chunked_package_cache_task.apply_async(
            args=[community_id],
            countdown=CHUNKED_CACHE_REBUILD_DEBOUNCE_SECONDS,
        )
