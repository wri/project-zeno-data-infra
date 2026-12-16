"""Sending an email flow's emails through SparkPost templates, recording each
one sent."""

import json
from collections import Counter
from typing import Optional

from prefect import task
from prefect.cache_policies import NO_CACHE
from prefect.logging import get_run_logger

from pipelines.sparkpost import (
    RejectedRecipientError,
    SparkPostClient,
    is_transient_error,
)
from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.subscription_emails.subscriptions import group_aoi_types_by_email
from pipelines.utils import get_secret
from pipelines.zeno_api import Subscription

SPARKPOST_API_KEY_SECRET_ID = "sparkpost/api-key"


def retry_if_transient(task, task_run, state) -> bool:
    """A Prefect retry condition: only retry a send that may succeed later (see
    is_transient_error), not e.g. one with a bad API key or template."""
    return isinstance(state.data, BaseException) and is_transient_error(state.data)


@task(
    retries=2,
    retry_delay_seconds=60,
    retry_condition_fn=retry_if_transient,
    # Every call must send.
    cache_policy=NO_CACHE,
)
def send_email_task(
    template_id: str,
    sent_markers: SentMarkers,
    run_id: str,
    email: str,
    aoi_types: list[str],
    substitution_data: dict,
    test_recipient: Optional[str],
) -> str:
    """Send one subscriber's email of the run, of their dashboards of these AOI
    types, and return "sent" or "rejected"."""
    logger = get_run_logger()
    client = SparkPostClient(api_key=get_secret(SPARKPOST_API_KEY_SECRET_ID))
    recipient = test_recipient or email
    try:
        results = client.send_template(template_id, substitution_data, [recipient])
        status = "sent"
        logger.info(f"Sent email, SparkPost transmission {results.get('id')}")
    except RejectedRecipientError as e:
        # Sending again won't help (e.g. an invalid address), so this is recorded
        # like a sent email, so that it doesn't keep the run from completing.
        results = {"rejected": str(e)}
        status = "rejected"
        logger.warning(f"SparkPost rejected recipient {recipient}: {e}")
    # Test sends aren't recorded, so they never stop the real email being sent.
    if test_recipient is None:
        sent_markers.mark_sent(run_id, email, aoi_types, results)
    return status


def select_unsent(
    sent_markers: SentMarkers,
    run_id: str,
    subscriptions: list[Subscription],
    test_recipient: Optional[str],
) -> list[Subscription]:
    """The subscriptions not yet sent in the run. Test sends aren't recorded, so
    they ignore what was sent."""
    if test_recipient is not None:
        return subscriptions
    return sent_markers.select_unsent(subscriptions, run_id)


def send_all(
    emails: dict[str, dict],
    subscriptions: list[Subscription],
    template_id: str,
    sent_markers: SentMarkers,
    run_id: str,
    send_emails: bool,
    test_recipient: Optional[str],
) -> None:
    """Send each email (its substitution data, by address) of the run with the
    template, marking it sent for its subscriber's dashboards' AOI types among
    subscriptions. Every email is sent even if some fail; then this raises if any
    did. Without send_emails, each email's data is only logged."""
    logger = get_run_logger()
    if not send_emails:
        for email, substitution_data in emails.items():
            print(f"{email}: {json.dumps(substitution_data, ensure_ascii=False)}")
        return

    aoi_types_by_email = group_aoi_types_by_email(subscriptions)
    futures = {
        email: send_email_task.submit(
            template_id,
            sent_markers,
            run_id,
            email,
            aoi_types_by_email[email],
            substitution_data,
            test_recipient,
        )
        for email, substitution_data in emails.items()
    }
    for future in futures.values():
        future.wait()
    failed = [email for email, future in futures.items() if future.state.is_failed()]
    if failed:
        raise RuntimeError(f"{len(failed)} of {len(emails)} emails failed to send")
    statuses = Counter(future.result() for future in futures.values())
    logger.info(f"Emails: {dict(statuses)}")
