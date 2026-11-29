from unittest.mock import patch

import pytest
from django.core.cache import cache

from thunderstore.repository.api.v1.tasks import (
    update_community_chunked_package_cache,
)
from thunderstore.repository.models import APIV1ChunkedPackageCache
from thunderstore.repository.tasks.caches import (
    CHUNKED_CACHE_LOCK_KEY,
    CHUNKED_CACHE_REBUILD_DEBOUNCE_SECONDS,
    schedule_chunked_cache_rebuild,
    update_chunked_community_package_caches,
    update_community_chunked_package_cache_task,
)

REBUILD_TARGET = (
    "thunderstore.repository.tasks.caches.update_api_v1_chunked_package_caches"
)
REBUILD_TASK_TARGET = (
    "thunderstore.repository.tasks.caches.update_community_chunked_package_cache_task"
)
UPDATE_TARGET = (
    "thunderstore.repository.api.v1.tasks"
    ".APIV1ChunkedPackageCache.update_for_community"
)


def test_chunked_cache_rebuild_runs_and_releases_lock():
    with patch(REBUILD_TARGET) as rebuild:
        update_chunked_community_package_caches()

    rebuild.assert_called_once_with()
    assert cache.get(CHUNKED_CACHE_LOCK_KEY) is None


def test_chunked_cache_rebuild_skips_while_lock_is_held():
    cache.add(CHUNKED_CACHE_LOCK_KEY, "1", timeout=60)

    with patch(REBUILD_TARGET) as rebuild:
        update_chunked_community_package_caches()

    rebuild.assert_not_called()


def test_chunked_cache_rebuild_releases_lock_after_failure():
    with patch(REBUILD_TARGET, side_effect=RuntimeError):
        with pytest.raises(RuntimeError):
            update_chunked_community_package_caches()

    assert cache.get(CHUNKED_CACHE_LOCK_KEY) is None


def test_community_chunked_cache_task_delegates_to_service():
    with patch(
        "thunderstore.repository.tasks.caches.update_community_chunked_package_cache"
    ) as service:
        update_community_chunked_package_cache_task(42)

    service.assert_called_once_with(42)


@pytest.mark.django_db
def test_community_chunked_cache_builds_cache_for_community(community):
    with patch.object(APIV1ChunkedPackageCache, "update_for_community") as update:
        update_community_chunked_package_cache(community.pk)

    update.assert_called_once_with(community)


@pytest.mark.django_db
def test_community_chunked_cache_ignores_missing_community():
    with patch.object(APIV1ChunkedPackageCache, "update_for_community") as update:
        update_community_chunked_package_cache(999999)

    update.assert_not_called()


@pytest.mark.django_db
def test_schedule_chunked_cache_rebuild_coalesces_bursts(
    community,
    django_capture_on_commit_callbacks,
):
    with patch(REBUILD_TASK_TARGET) as task:
        with django_capture_on_commit_callbacks(execute=True):
            schedule_chunked_cache_rebuild(community.pk)
            schedule_chunked_cache_rebuild(community.pk)

    task.apply_async.assert_called_once_with(
        args=[community.pk],
        countdown=CHUNKED_CACHE_REBUILD_DEBOUNCE_SECONDS,
    )


@pytest.mark.django_db
def test_schedule_chunked_cache_rebuild_enqueues_again_after_debounce(
    community,
    django_capture_on_commit_callbacks,
):
    with patch(REBUILD_TASK_TARGET) as task:
        with django_capture_on_commit_callbacks(execute=True):
            schedule_chunked_cache_rebuild(community.pk)
        cache.delete(f"chunked_cache_rebuild_scheduled.{community.pk}")
        with django_capture_on_commit_callbacks(execute=True):
            schedule_chunked_cache_rebuild(community.pk)

    assert task.apply_async.call_count == 2
