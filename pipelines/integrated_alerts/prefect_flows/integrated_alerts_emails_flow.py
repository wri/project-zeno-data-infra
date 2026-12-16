from datetime import date
from typing import Optional

from prefect import flow, task
from prefect.logging import get_run_logger

from pipelines.integrated_alerts import emails
from pipelines.subscription_emails import sending
from pipelines.subscription_emails.aoi_names import read_aoi_names_task
from pipelines.subscription_emails.subscriptions import (
    group_aoi_ids_by_type,
    list_subscriptions_task,
)
from pipelines.zeno_api import Subscription

# The SparkPost template's HTML is kept in ../templates/gnw_weekly_alerts.html.
# Its subject (set in SparkPost) is
#   Your weekly alerts: {{total_area}} across {{dashboard_count}}
#   {{if dashboard_count == 1}}dashboard{{else}}dashboards{{end}}
TEMPLATE_ID = "gnw-weekly-alerts"


@task
def read_alert_areas_task(results_uris, aoi_ids, start_date, end_date):
    return emails.read_alert_areas(results_uris, aoi_ids, start_date, end_date)


def email_week(
    version: str,
    alerts_version_date: date,
    week_end: date,
    subscriptions: list[Subscription],
    send_emails: bool,
    test_recipient: Optional[str],
) -> tuple[int, bool]:
    """Email each subscriber the week's dashboards not yet sent to them whose AOI
    type has results in the version. Returns how many emails there were and
    whether any dashboards are left to send once their results exist."""
    logger = get_run_logger()
    start_date, end_date = emails.week_range(week_end)
    logger.info(f"Integrated alerts version {version}, week {start_date}-{end_date}")
    run_id = emails.week_run_id(week_end)
    unsent = sending.select_unsent(
        emails.SENT_MARKERS, run_id, subscriptions, test_recipient
    )
    missing_types = emails.list_aoi_types_without_results(version)
    ready_to_send = [s for s in unsent if s.aoi_type not in missing_types]
    waiting_count = len(unsent) - len(ready_to_send)
    if waiting_count:
        logger.warning(
            f"Not yet sending {waiting_count} dashboards of the week ending "
            f"{end_date}: version {version} has no results for "
            f"{sorted(missing_types)}. Later runs will send them once it has."
        )
    week_emails = {}
    if ready_to_send:
        aoi_ids_by_type = group_aoi_ids_by_type(ready_to_send)
        # One read per type, as ids are only unique within a type.
        areas = {
            aoi_type: read_alert_areas_task(
                emails.alert_results_uris(version, aoi_type),
                aoi_ids,
                start_date,
                end_date,
            )
            for aoi_type, aoi_ids in aoi_ids_by_type.items()
        }
        names = read_aoi_names_task(aoi_ids_by_type)
        week_emails = emails.build_emails(
            ready_to_send, areas, names, start_date, end_date, alerts_version_date
        )
    logger.info(f"{len(week_emails)} emails for {len(ready_to_send)} subscriptions")
    sending.send_all(
        week_emails,
        ready_to_send,
        TEMPLATE_ID,
        emails.SENT_MARKERS,
        run_id,
        send_emails,
        test_recipient,
    )
    return len(week_emails), waiting_count > 0


@flow(
    name="Integrated alerts emails",
    log_prints=True,
    # Safe to retry: emails already sent are recorded and skipped.
    retries=2,
    retry_delay_seconds=600,
    description=(
        "Send each dashboard subscriber a weekly email of the high and highest "
        "confidence integrated alerts in their dashboards' areas"
    ),
)
def integrated_alerts_emails_flow(
    send_emails: bool = False, test_recipient: Optional[str] = None
) -> int:
    """Email each subscriber a Wednesday to Tuesday week's integrated alerts in
    the admin and custom AOIs of their subscribed dashboards.

    The week is the one after the last week emailed, once the latest integrated
    alerts version is far enough past it (see emails.next_week_end); otherwise
    nothing is sent. Emails are sent through a SparkPost template (TEMPLATE_ID),
    filled in with the substitution data built by emails.build_emails. Each sent
    email is recorded in S3 per AOI type, so re-running the flow (e.g. after a
    failure) only sends the dashboards not yet sent. When an AOI type has no
    results in the version, the other types' dashboards are still sent; the week
    is recorded as skipped, and later runs send that type's dashboards in a
    separate email once its results exist.

    Args:
        send_emails: Only if True are the emails sent; otherwise each email's
            substitution data is logged instead, and nothing is recorded.
        test_recipient: If set (with send_emails), send every email to this
            address instead of the subscriber's, and don't record them or the
            week as sent.

    Returns:
        The number of emails sent (or that would be sent, without send_emails).
    """
    logger = get_run_logger()

    version = emails.read_latest_integrated_alerts_version()
    alerts_version_date = emails.version_date(version)
    last_sent_week_end = emails.read_last_sent_week_end()
    week_end = emails.next_week_end(last_sent_week_end, alerts_version_date)
    skipped_weeks = emails.read_skipped_weeks()
    if week_end is None:
        logger.info(
            f"The week after {last_sent_week_end} isn't ready yet in integrated "
            f"alerts version {version}"
        )
    elif week_end < emails.latest_ready_week_end(alerts_version_date):
        logger.warning("Later weeks are also ready; they'll be sent by later runs")
    week_ends = skipped_weeks + ([week_end] if week_end is not None else [])
    if not week_ends:
        return 0

    subscriptions, skipped = emails.email_subscriptions(list_subscriptions_task())
    if skipped:
        logger.warning(
            f"Skipping {len(skipped)} subscriptions that aren't integrated alerts "
            "on the AOI types the email covers"
        )
    email_count, still_skipped_weeks = 0, []
    for each_week_end in week_ends:
        count, has_waiting_dashboards = email_week(
            version,
            alerts_version_date,
            each_week_end,
            subscriptions,
            send_emails,
            test_recipient,
        )
        email_count += count
        if has_waiting_dashboards:
            still_skipped_weeks.append(each_week_end)

    if send_emails and test_recipient is None:
        if still_skipped_weeks != skipped_weeks:
            emails.write_skipped_weeks(still_skipped_weeks)
        if week_end is not None:
            emails.write_last_sent_week_end(week_end)
            deleted = emails.delete_old_sent_markers(date.today())
            logger.info(f"Deleted the sent markers of {deleted} old weeks")
    return email_count
