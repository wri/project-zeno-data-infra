"""Weekly integrated alerts emails: the alert areas in subscribers' dashboard
areas over a Wednesday to Tuesday week, as each week becomes ready in the
integrated alerts data."""

import json
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Optional

import boto3
import pandas as pd
import pyarrow.dataset as ds
from botocore.exceptions import ClientError

from pipelines.globals import ANALYTICS_BUCKET
from pipelines.integrated_alerts.results_files import results_file_name
from pipelines.subscription_emails import subscriptions as subscriptions_module
from pipelines.subscription_emails.aoi_names import s3_dataset
from pipelines.subscription_emails.formatting import (
    DASHBOARDS_URL,
    MANAGE_URL,
    MAX_DASHBOARDS,
    dashboard_url,
    format_date,
    format_date_range,
)
from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.utils import parse_s3_uri, s3_uri_exists
from pipelines.zeno_api import Subscription

INTEGRATED_ALERTS_PREFIX = f"s3://{ANALYTICS_BUCKET}/zonal-statistics/integrated-alerts"

# The subscriptions' dataset name for integrated alerts.
INTEGRATED_ALERTS_DATASET = "integrated_alerts"
# The email only counts high and highest confidence alerts.
EMAIL_CONFIDENCES = ["high", "highest"]
# SBTN natural lands classes (natural_lands_class in the admin parquet). Natural
# forests classes are natural forests, mangroves, wetland natural forests and natural
# peat forests. Natural lands classes are natural forests classes plus short
# vegetation, water, mangroves, bare, snow, and wetland/peat forests and short
# vegetation;
NATURAL_LANDS_CLASSES = list(range(2, 12))
NATURAL_FOREST_CLASSES = [2, 5, 8, 9]
# Each email covers a fixed Wednesday to Tuesday week.
WEEK_DAYS = 7
WEEK_END_WEEKDAY = 1  # Tuesday
# A week is only emailed once the integrated alerts version is at least this
# many days after its Tuesday, since alerts reach the data a few days after
# their alert date. (The version is usually Sunday's, 5 days after.)
MIN_DAYS_AFTER_WEEK = 4
# The last week emailed, the weeks whose emails some subscribers were skipped
# for, and a marker for each email sent, live here.
INTEGRATED_ALERTS_EMAILS_PREFIX = f"{INTEGRATED_ALERTS_PREFIX}/subscription-emails"
LAST_SENT_WEEK_URI = f"{INTEGRATED_ALERTS_EMAILS_PREFIX}/last_sent_week_end"
SKIPPED_WEEKS_URI = f"{INTEGRATED_ALERTS_EMAILS_PREFIX}/skipped_weeks"
# Each week's emails are marked sent per AOI type (with the week end as run id),
# since a type's dashboards wait for its results when they're missing.
SENT_MARKERS = SentMarkers(f"{INTEGRATED_ALERTS_EMAILS_PREFIX}/sent", by_aoi_type=True)
# The integrated alerts results files holding each AOI type's alerts, in each
# version's folder. A type's files share one schema, and an id is in one file at
# most. GADM areas below district are in a results file of their own.
RESULTS_NAMES = {
    "admin": ("admin", "admin_subdistrict"),
    "custom": ("custom",),
    "protected_area": ("protected_area",),
    "key_biodiversity_area": ("key_biodiversity_area",),
    "indigenous_land": ("indigenous_land",),
}


def read_latest_integrated_alerts_version() -> str:
    bucket, key = parse_s3_uri(f"{INTEGRATED_ALERTS_PREFIX}/latest")
    body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"]
    return body.read().decode("utf-8").strip()


def version_date(version: str) -> date:
    """The date of an integrated alerts version like v20261025."""
    return datetime.strptime(version, "v%Y%m%d").date()


def latest_ready_week_end(alerts_date: date) -> date:
    """The last Tuesday at least MIN_DAYS_AFTER_WEEK days before alerts_date (the
    integrated alerts version date)."""
    last_day = alerts_date - timedelta(days=MIN_DAYS_AFTER_WEEK)
    return last_day - timedelta(days=(last_day.weekday() - WEEK_END_WEEKDAY) % 7)


def next_week_end(
    last_sent_week_end: Optional[date], alerts_date: date
) -> Optional[date]:
    """The Tuesday ending the next week to email, or None if that week isn't
    ready yet in the integrated alerts version of alerts_date.

    The next week is always the one after the last week sent (or, on the first
    run, the latest ready week), so consecutive emails cover consecutive weeks
    with no gaps or overlaps, even if a run is late or a week's update fails.

    Each alert is meant to be emailed once, in the week of its alert date. That
    assumes all of a week's high and highest confidence alerts are in the data by
    the time the week is emailed. An alert that reaches the data later with an
    earlier alert date (integrated alerts merge sources with different delays),
    or that is only raised to high confidence later, is never emailed, since its
    week was already sent. MIN_DAYS_AFTER_WEEK is meant to make this rare.
    """
    ready_week_end = latest_ready_week_end(alerts_date)
    if last_sent_week_end is None:
        return ready_week_end
    week_end = last_sent_week_end + timedelta(days=WEEK_DAYS)
    return week_end if week_end <= ready_week_end else None


def read_last_sent_week_end() -> Optional[date]:
    bucket, key = parse_s3_uri(LAST_SENT_WEEK_URI)
    try:
        body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            return None
        raise
    return date.fromisoformat(body.read().decode("utf-8").strip())


def write_last_sent_week_end(week_end: date) -> None:
    bucket, key = parse_s3_uri(LAST_SENT_WEEK_URI)
    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=key,
        Body=week_end.isoformat().encode("utf-8"),
        ContentType="text/plain",
    )


def read_skipped_weeks() -> list[date]:
    """Read the ends of the weeks that some subscribers weren't yet emailed,
    because their dashboards' results were missing."""
    bucket, key = parse_s3_uri(SKIPPED_WEEKS_URI)
    try:
        body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            return []
        raise
    return [date.fromisoformat(day) for day in json.loads(body.read())]


def write_skipped_weeks(week_ends: list[date]) -> None:
    bucket, key = parse_s3_uri(SKIPPED_WEEKS_URI)
    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps([day.isoformat() for day in week_ends]).encode("utf-8"),
        ContentType="application/json",
    )


def week_range(end_date: date) -> tuple[date, date]:
    """The first and last days (inclusive) of the week ending on end_date."""
    return end_date - timedelta(days=WEEK_DAYS - 1), end_date


def email_subscriptions(
    subscriptions: list[Subscription],
) -> tuple[list[Subscription], list[Subscription]]:
    """Split subscriptions into the integrated alerts ones on the AOI types the
    email covers, and the rest (see subscriptions.email_subscriptions)."""
    return subscriptions_module.email_subscriptions(
        subscriptions, INTEGRATED_ALERTS_DATASET, RESULTS_NAMES
    )


def alert_results_uris(version: str, aoi_type: str) -> list[str]:
    """List the uris of the version's results files holding an AOI type's
    alerts."""
    return [
        f"{INTEGRATED_ALERTS_PREFIX}/{version}/{results_file_name(results_name)}"
        for results_name in RESULTS_NAMES[aoi_type]
    ]


def list_aoi_types_without_results(version: str) -> set[str]:
    """List the AOI types with a results file missing from the version, e.g.
    when that file's zonal statistics failed in the weekly update."""
    return {
        aoi_type
        for aoi_type in RESULTS_NAMES
        if not all(map(s3_uri_exists, alert_results_uris(version, aoi_type)))
    }


def read_alert_areas(
    results_uris: list[str], aoi_ids: list[str], start_date: date, end_date: date
) -> pd.DataFrame:
    """High and highest confidence alert areas (ha) of each AOI from start_date
    to end_date, as columns aoi_id, total_ha, natural_lands_ha and
    natural_forest_ha, read from all the results files in one scan. AOIs without
    alerts have no row."""
    table = s3_dataset(results_uris).to_table(
        columns=["aoi_id", "natural_lands_class", "area_ha"],
        filter=(
            ds.field("aoi_id").isin(aoi_ids)
            & (ds.field("alert_date") >= start_date)
            & (ds.field("alert_date") <= end_date)
            & ds.field("alert_confidence").isin(EMAIL_CONFIDENCES)
        ),
    )
    return summarize_alert_areas(table.to_pandas())


def summarize_alert_areas(alerts: pd.DataFrame) -> pd.DataFrame:
    """Sum rows of aoi_id, natural_lands_class and area_ha into total, natural
    lands and natural forest areas of each AOI."""
    land_class = alerts["natural_lands_class"]
    areas = pd.DataFrame(
        {
            "aoi_id": alerts["aoi_id"],
            "total_ha": alerts["area_ha"],
            "natural_lands_ha": alerts["area_ha"].where(
                land_class.isin(NATURAL_LANDS_CLASSES), 0.0
            ),
            "natural_forest_ha": alerts["area_ha"].where(
                land_class.isin(NATURAL_FOREST_CLASSES), 0.0
            ),
        }
    )
    return areas.groupby("aoi_id", as_index=False).sum()


def format_area(area_ha: float) -> str:
    """An area with its unit: thousands of hectares to one decimal (e.g.
    "48.0 kha") from 1,000 ha up, else whole hectares (e.g. "860 ha"), or
    "<1 ha" for a non-zero area under 1 ha."""
    if 0 < area_ha < 1:
        return "<1 ha"
    if round(area_ha) >= 1000:
        return f"{area_ha / 1000:,.1f} kha"
    return f"{round(area_ha)} ha"


def _bar_pct(area_ha: float, max_total_ha: float) -> int:
    return round(100 * area_ha / max_total_ha)


def build_emails(
    subscriptions: list[Subscription],
    areas: dict[str, pd.DataFrame],
    names: dict[str, dict[str, str]],
    start_date: date,
    end_date: date,
    latest_update: date,
) -> dict[str, dict]:
    """The SparkPost substitution_data of each subscriber's email, by email
    address, for the week from start_date to end_date, using the integrated
    alerts version of date latest_update. Areas and names are by AOI type, then
    aoi_id. Each dashboard (with one AOI) with alerts in the week is a row; rows
    are ranked by total area and only the top MAX_DASHBOARDS are shown.
    Subscribers whose dashboards have no alerts get no email."""
    areas_by_aoi = {
        aoi_type: type_areas.set_index("aoi_id")
        for aoi_type, type_areas in areas.items()
    }
    dashboards_by_email: dict[str, dict[str, dict]] = defaultdict(dict)
    for subscription in subscriptions:
        type_areas = areas_by_aoi.get(subscription.aoi_type)
        if type_areas is None or subscription.aoi_id not in type_areas.index:
            continue
        aoi_areas = type_areas.loc[subscription.aoi_id]
        if aoi_areas.total_ha <= 0:
            continue
        type_names = names.get(subscription.aoi_type, {})
        # Keyed by dashboard, so a dashboard subscribed twice is shown once.
        dashboards_by_email[subscription.user_email][subscription.dashboard_id] = {
            "dashboard_id": subscription.dashboard_id,
            "name": type_names.get(subscription.aoi_id, subscription.aoi_id),
            "total_ha": float(aoi_areas.total_ha),
            "natural_lands_ha": float(aoi_areas.natural_lands_ha),
            "natural_forest_ha": float(aoi_areas.natural_forest_ha),
        }

    emails = {}
    for email, dashboards in dashboards_by_email.items():
        ranked = sorted(dashboards.values(), key=lambda d: (-d["total_ha"], d["name"]))
        shown = ranked[:MAX_DASHBOARDS]
        max_total_ha = shown[0]["total_ha"]
        emails[email] = {
            "week_label": format_date_range(start_date, end_date),
            "latest_update": format_date(latest_update),
            "total_area": format_area(sum(d["total_ha"] for d in ranked)),
            "dashboard_count": len(ranked),
            "more_dashboard_count": len(ranked) - len(shown),
            "dashboards_url": DASHBOARDS_URL,
            "manage_url": MANAGE_URL,
            "dashboards": [
                {
                    "dashboard_id": d["dashboard_id"],
                    "name": d["name"],
                    "url": dashboard_url(d["dashboard_id"]),
                    "total_area": format_area(d["total_ha"]),
                    "natural_lands_area": format_area(d["natural_lands_ha"]),
                    "natural_forest_area": format_area(d["natural_forest_ha"]),
                    # Bar segment widths, as percents of the full bar width,
                    # which is the largest row's total.
                    "bar_natural_forest_pct": _bar_pct(
                        d["natural_forest_ha"], max_total_ha
                    ),
                    "bar_other_natural_pct": _bar_pct(
                        d["natural_lands_ha"] - d["natural_forest_ha"], max_total_ha
                    ),
                    "bar_outside_pct": _bar_pct(
                        d["total_ha"] - d["natural_lands_ha"], max_total_ha
                    ),
                }
                for d in shown
            ],
        }
    return emails


def week_run_id(week_end: date) -> str:
    """The run id of a week's sent markers."""
    return week_end.isoformat()


def delete_old_sent_markers(today: date) -> int:
    """Delete the sent markers of weeks that ended more than SENT_MARKER_DAYS
    days before today, and return how many weeks' markers were deleted."""
    return SENT_MARKERS.delete_old(today, date.fromisoformat)
