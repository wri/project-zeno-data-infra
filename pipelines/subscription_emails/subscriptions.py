"""Dashboard subscriptions to alert emails: listing them, keeping one alert
type's, and grouping them."""

import re
from collections import defaultdict
from collections.abc import Collection
from dataclasses import replace

from prefect import task

from pipelines.aois.gadm import GADM_REVISION_SUFFIX
from pipelines.utils import get_secret
from pipelines.zeno_api import (
    ZENO_SUPERUSER_KEY_SECRET_ID,
    Subscription,
    ZenoApiClient,
)


@task
def list_subscriptions_task() -> list[Subscription]:
    # The key is fetched inside the task, so it's never a task parameter (which
    # Prefect would log and hash for its cache key).
    client = ZenoApiClient(token=get_secret(ZENO_SUPERUSER_KEY_SECRET_ID))
    return client.list_subscriptions()


def email_subscriptions(
    subscriptions: list[Subscription], dataset: str, aoi_types: Collection[str]
) -> tuple[list[Subscription], list[Subscription]]:
    """Split subscriptions into those an email handles (the dataset's, on the
    AOI types it covers) and the rest. The handled admin subscriptions' aoi_ids
    leave out the GADM GID's revision suffix (BRA.22.10_2 -> BRA.22.10), to
    match the GADM AOIs and the results."""
    handled, skipped = [], []
    for subscription in subscriptions:
        if subscription.dataset == dataset and subscription.aoi_type in aoi_types:
            if subscription.aoi_type == "admin":
                aoi_id = re.sub(GADM_REVISION_SUFFIX, "", subscription.aoi_id)
                subscription = replace(subscription, aoi_id=aoi_id)
            handled.append(subscription)
        else:
            skipped.append(subscription)
    return handled, skipped


def group_aoi_ids_by_type(subscriptions: list[Subscription]) -> dict[str, list[str]]:
    """Group the subscribed AOI ids by their AOI type."""
    aoi_ids_by_type: dict[str, set[str]] = defaultdict(set)
    for subscription in subscriptions:
        aoi_ids_by_type[subscription.aoi_type].add(subscription.aoi_id)
    return {aoi_type: sorted(ids) for aoi_type, ids in aoi_ids_by_type.items()}


def group_aoi_types_by_email(
    subscriptions: list[Subscription],
) -> dict[str, list[str]]:
    """Group the AOI types of each subscriber's dashboards by their email."""
    aoi_types_by_email: dict[str, set[str]] = defaultdict(set)
    for subscription in subscriptions:
        aoi_types_by_email[subscription.user_email].add(subscription.aoi_type)
    return {email: sorted(types) for email, types in aoi_types_by_email.items()}
