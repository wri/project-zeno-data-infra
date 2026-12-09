import json
from collections import Counter
from datetime import date, datetime, timezone
from typing import Optional

import pandas as pd
from prefect import flow, task
from prefect.logging import get_run_logger
from pyiceberg.catalog import load_catalog

from pipelines.sparkpost import RejectedRecipientError, SparkPostClient
from pipelines.subscription_emails import stages as subscription_stages
from pipelines.subscription_emails.prefect_flows.subscription_emails_flow import (
    SPARKPOST_API_KEY_SECRET_ID,
    list_subscriptions_task,
    read_aoi_names_task,
    retry_if_transient,
)
from pipelines.utils import get_secret
from pipelines.viirs_fire_alerts import emails
from pipelines.viirs_fire_alerts.iceberg_alert_store import IcebergAlertStore
from pipelines.viirs_fire_alerts.prefect_flows.viirs_admin_counts_flow import (
    latest_uri,
    result_uri,
)
from pipelines.zeno_api import Subscription

# The SparkPost template's HTML is kept in ../templates/gnw_viirs_alerts.html.
# Its subject (set in SparkPost) is
#   New fire detections in {{dashboard_count}} of your areas
TEMPLATE_ID = "gnw-viirs-alerts"


@task
def count_detections_task(
    aoi_ids_by_type: dict[str, list[str]], detections: pd.DataFrame
) -> dict[str, pd.DataFrame]:
    geometries = emails.read_geometries(aoi_ids_by_type)
    return {
        aoi_type: emails.count_detections(detections, aois)
        for aoi_type, aois in geometries.items()
    }


@task(retries=2, retry_delay_seconds=60, retry_condition_fn=retry_if_transient)
def send_email_task(
    batch_id: str,
    email: str,
    substitution_data: dict,
    test_recipient: Optional[str],
) -> str:
    """Send one subscriber's email of the batch, and return "sent" or
    "rejected"."""
    logger = get_run_logger()
    client = SparkPostClient(api_key=get_secret(SPARKPOST_API_KEY_SECRET_ID))
    recipient = test_recipient or email
    try:
        results = client.send_template(TEMPLATE_ID, substitution_data, [recipient])
        status = "sent"
        logger.info(f"Sent email, SparkPost transmission {results.get('id')}")
    except RejectedRecipientError as e:
        # Sending again won't help (e.g. an invalid address), so this is recorded
        # like a sent email, so that it doesn't keep the batch from completing.
        results = {"rejected": str(e)}
        status = "rejected"
        logger.warning(f"SparkPost rejected recipient {recipient}: {e}")
    # Test sends aren't recorded, so they never stop the real email being sent.
    if test_recipient is None:
        emails.mark_sent(batch_id, email, results)
    return status


def count_new_detections(
    batch: emails.Batch, aoi_ids_by_type: dict[str, list[str]]
) -> dict[str, pd.DataFrame]:
    """Count the batch's new detections in each subscribed area: GADM areas at
    levels 0-2 from the new admin counts, the rest from the detection points
    within their geometries."""
    admin_ids = aoi_ids_by_type.get("admin", [])
    counted_ids = [i for i in admin_ids if emails.is_counted_admin_area(i)]
    point_ids_by_type = {
        aoi_type: [i for i in ids if i not in counted_ids]
        for aoi_type, ids in aoi_ids_by_type.items()
    }
    point_ids_by_type = {t: ids for t, ids in point_ids_by_type.items() if ids}
    counts = (
        count_detections_task(point_ids_by_type, batch.detections)
        if point_ids_by_type and not batch.detections.empty
        else {}
    )
    if counted_ids:
        new_admin = batch.new_admin_counts
        admin_counts = emails.summarize_admin_counts(
            new_admin[new_admin["aoi_id"].isin(counted_ids)]
        )
        counts["admin"] = pd.concat(
            [c for c in (counts.get("admin"), admin_counts) if c is not None],
            ignore_index=True,
        )
    return counts


def new_in_countries(new_admin_counts: pd.DataFrame) -> int:
    """New detections in some admin area: the total over the countries (each
    detection is also in its province's and district's counts)."""
    is_country = ~new_admin_counts["aoi_id"].str.contains(".", regex=False)
    return int(new_admin_counts["alert_count"][is_country].sum())


def email_batch(
    batch: emails.Batch,
    subscriptions: list[Subscription],
    send_emails: bool,
    test_recipient: Optional[str],
) -> int:
    """Email each subscriber not yet sent the batch the new detections in their
    dashboards' areas, and return how many emails there were. Raises if any
    email failed to send."""
    logger = get_run_logger()
    batch_id = batch.batch_id
    # Test sends aren't recorded, so they ignore what was sent.
    sent_markers = set() if test_recipient else emails.list_sent_markers(batch_id)
    unsent = emails.select_unsent_subscriptions(subscriptions, batch_id, sent_markers)
    batch_emails: dict[str, dict] = {}
    if unsent:
        aoi_ids_by_type = subscription_stages.group_aoi_ids_by_type(unsent)
        counts = count_new_detections(batch, aoi_ids_by_type)
        names = read_aoi_names_task(aoi_ids_by_type)
        batch_emails = emails.build_emails(unsent, counts, names)
    logger.info(
        f"Batch {batch_id}: {len(batch.detections)} new detections, "
        f"{new_in_countries(batch.new_admin_counts)} new in countries' admin "
        "counts, "
        f"{len(batch_emails)} emails for {len(unsent)} unsent subscriptions"
    )

    if not send_emails:
        for email, substitution_data in batch_emails.items():
            print(f"{email}: {json.dumps(substitution_data, ensure_ascii=False)}")
        return len(batch_emails)

    # Send every email even if some fail, then fail the flow if any did.
    futures = {
        email: send_email_task.submit(batch_id, email, data, test_recipient)
        for email, data in batch_emails.items()
    }
    for future in futures.values():
        future.wait()
    failed = [email for email, future in futures.items() if future.state.is_failed()]
    if failed:
        raise RuntimeError(
            f"{len(failed)} of {len(batch_emails)} emails failed to send"
        )
    statuses = Counter(future.result() for future in futures.values())
    logger.info(f"Emails: {dict(statuses)}")
    return len(batch_emails)


def read_subscriptions() -> list[Subscription]:
    """The Fires subscriptions, with the others logged and left out."""
    subscriptions, skipped = emails.email_subscriptions(list_subscriptions_task())
    if skipped:
        get_run_logger().info(
            f"{len(skipped)} subscriptions aren't Fires subscriptions"
        )
    return subscriptions


def complete_batch(
    batch: emails.Batch,
    emailed_detections: pd.DataFrame,
    lookback_date: date,
    record_alerts: bool,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return the emailed detections and admin counts once the batch's emails
    are all sent. With record_alerts, also save them and delete the pending
    batch."""
    emailed_detections = pd.concat([emailed_detections, batch.detections])
    if record_alerts:
        emails.write_emailed_detections(emailed_detections, lookback_date)
        emails.write_emailed_admin_counts(batch.admin_counts, lookback_date)
        emails.delete_pending_batch(batch.batch_id)
    return emailed_detections, batch.admin_counts


@flow(
    name="VIIRS fire alerts emails",
    log_prints=True,
    # Safe to retry: emails already sent are recorded and skipped.
    retries=2,
    retry_delay_seconds=600,
    description=(
        "Send each Fires subscriber an email of the high and nominal confidence "
        "VIIRS fire detections added in their dashboards' areas since the last "
        "emails"
    ),
)
def viirs_emails_flow(
    send_emails: bool = False,
    test_recipient: Optional[str] = None,
) -> int:
    """Email each Fires subscriber the high and nominal confidence detections
    appended to the alerts table since the last emails and acquired through
    the last complete day, within their subscribed dashboards' areas (see
    emails module docstring for how new detections are tracked). The last
    complete day is the date of the latest admin counts version, which
    viirs_fire_alerts_flow writes just before calling this flow; GADM areas at
    levels 0-2 are counted from that version. Subscribers whose areas have no
    new detections get no email.

    If a failed run left a batch unsent, its unsent emails are sent first (to
    the subscribers who didn't get it), then the detections appended since are
    sent as a new batch as usual. If the old batch fails again, the run fails
    before the new one.

    On the first run, the recent detections are only recorded as emailed, so
    emails start with the detections appended after it. Until then, dry runs and
    test sends use the last complete day's detections.

    Args:
        send_emails: Only if True are the emails sent and the detections
            recorded as emailed; otherwise each email's substitution data is
            logged instead.
        test_recipient: If set (with send_emails), send every email to this
            address instead of the subscriber's, and record nothing.

    Returns:
        The number of emails sent (or that would be sent, without send_emails).
    """
    # Imported here, since viirs_fire_alerts_flow imports this module.
    from pipelines.viirs_fire_alerts.prefect_flows.viirs_fire_alerts_flow import (
        ALERTS_CATALOG,
        ALERTS_TABLE,
    )

    logger = get_run_logger()
    record_alerts = send_emails and test_recipient is None
    viirs_store = IcebergAlertStore(
        load_catalog(ALERTS_CATALOG), ALERTS_TABLE, cell_level=13
    )
    last_day = emails.read_last_complete_day(latest_uri())
    if last_day is None:
        logger.info("No admin counts yet, so no emails")
        return 0
    logger.info(f"Emailing detections through {last_day}")
    lookback_date = emails.lookback_start(last_day)
    emailed_detections = emails.read_emailed_detections()
    emailed_admin_counts = emails.read_emailed_admin_counts()

    subscriptions: Optional[list[Subscription]] = None
    email_count = 0
    pending = emails.read_pending_batch()
    if pending is not None:
        batch_id, detections, admin_counts = pending
        if emailed_detections is None or emailed_admin_counts is None:
            raise RuntimeError(f"Batch {batch_id} is pending, but nothing emailed")
        logger.warning(f"Sending the rest of batch {batch_id}, left by a failed run")
        batch = emails.Batch(
            batch_id,
            detections,
            admin_counts,
            emails.new_admin_counts(admin_counts, emailed_admin_counts),
        )
        subscriptions = read_subscriptions()
        email_count += email_batch(batch, subscriptions, send_emails, test_recipient)
        # Then go on to the detections appended since the batch was made, as if
        # it had been sent with the last emails (also in dry runs and test
        # sends, so they don't show its detections again).
        emailed_detections, emailed_admin_counts = complete_batch(
            batch, emailed_detections, lookback_date, record_alerts
        )

    recent = emails.read_recent_detections(viirs_store.table(), lookback_date, last_day)
    admin_counts = emails.read_admin_counts(
        result_uri(f"v{last_day:%Y%m%d}"), lookback_date, last_day
    )
    if emailed_detections is None or emailed_admin_counts is None:
        if record_alerts:
            logger.info(
                f"First run: recording {len(recent)} detections and the admin "
                f"counts from {lookback_date} on as emailed, without sending them"
            )
            emails.write_emailed_detections(recent, lookback_date)
            emails.write_emailed_admin_counts(admin_counts, lookback_date)
            return 0
        # Before the first real run, dry runs and test sends treat the last
        # complete day's detections as new, to have something to show.
        emailed_detections = recent[recent["acq_date"] < last_day]
        emailed_admin_counts = admin_counts[admin_counts["alert_date"] < last_day]
    batch = emails.Batch(
        emails.new_batch_id(datetime.now(timezone.utc)),
        emails.new_detections(recent, emailed_detections),
        admin_counts,
        emails.new_admin_counts(admin_counts, emailed_admin_counts),
    )
    if batch.is_empty():
        logger.info("No new detections")
    else:
        if record_alerts:
            emails.write_pending_batch(batch)
        if subscriptions is None:
            subscriptions = read_subscriptions()
        email_count += email_batch(batch, subscriptions, send_emails, test_recipient)
        complete_batch(batch, emailed_detections, lookback_date, record_alerts)

    if record_alerts:
        deleted = emails.delete_old_sent_markers(date.today())
        logger.info(f"Deleted the sent markers of {deleted} old batches")
    return email_count
