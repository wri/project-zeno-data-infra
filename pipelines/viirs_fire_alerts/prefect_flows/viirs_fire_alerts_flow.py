import os
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx
import pyarrow as pa
from prefect import flow
from prefect.logging import get_run_logger
from pyiceberg.catalog import load_catalog

from pipelines.viirs_fire_alerts.firms_area_api import (
    FirmsAreaApi,
    check_continuity,
    parse_feed,
    request_windows,
)
from pipelines.viirs_fire_alerts.iceberg_alert_store import IcebergAlertStore
from pipelines.viirs_fire_alerts.prefect_flows.viirs_admin_counts_flow import (
    viirs_admin_counts_flow,
)
from pipelines.viirs_fire_alerts.prefect_flows.viirs_emails_flow import (
    viirs_emails_flow,
)

# The FIRMS source of the alerts: NOAA-20 VIIRS near-real-time alerts.
FIRMS_SOURCE = "VIIRS_NOAA20_NRT"
# The VIIRS fire alerts table, in the S3 Tables catalog that terraform configures
# on deployed flows as PYICEBERG_CATALOG__AOIS__*.
ALERTS_CATALOG = "aois"
ALERTS_TABLE = "alerts.viirs_fire_alerts"


def connect_firms(source: str) -> FirmsAreaApi:
    """The FIRMS area API, authenticated with the FIRMS_MAP_KEY environment
    variable."""
    return FirmsAreaApi(
        httpx.Client(timeout=300, follow_redirects=True),
        os.environ["FIRMS_MAP_KEY"],
        source,
    )


@flow(name="VIIRS fire alerts table", retries=2, retry_delay_seconds=300)
def viirs_fire_alerts_flow(
    cell_level: int = 13,
    overwrite_admin_counts: bool = False,
    send_emails: bool = False,
) -> tuple[int, Optional[str]]:
    """Append, in one commit, FIRMS alerts (FIRMS_SOURCE) from the newest stored
    day through today that aren't already in the Iceberg alerts table
    (ALERTS_TABLE in ALERTS_CATALOG), so missed days are
    filled automatically. An empty table starts from the last five days. Safe
    to re-run or run concurrently: stored alerts are skipped, and a failed run
    commits nothing. Fails without writing if the missing days are older than
    the source keeps.

    Then counts the last year of alerts by admin area (viirs_admin_counts_flow).
    If the append succeeded but the counts failed, a re-run appends nothing (or
    only alerts FIRMS added since) and computes the counts again.

    With send_emails, finally emails Fires subscribers the detections appended
    since the last emails (viirs_emails_flow). A re-run after a failure there
    sends only the emails not yet sent.

    Args:
        cell_level: S2 level used to order rows within files.
        overwrite_admin_counts: Recompute the admin counts even if their
            version exists. They are also recomputed whenever alerts were
            appended, since late alerts can still arrive for the last complete
            day, which names the version, on a re-run the same day.
        send_emails: Send the Fires subscription emails at the end.

    Returns:
        The number of alerts appended, and the URI of the admin counts.
    """
    logger = get_run_logger()
    firms = connect_firms(FIRMS_SOURCE)
    store = IcebergAlertStore(load_catalog(ALERTS_CATALOG), ALERTS_TABLE, cell_level)
    latest = store.latest_date()
    check_continuity(latest, firms.first_available_date())
    today = datetime.now(timezone.utc).date()
    start = latest or today - timedelta(days=4)
    feeds = [
        parse_feed(firms.download(first_day, days))
        for first_day, days in request_windows(start, today)
    ]
    alerts = pa.concat_tables(feeds)
    appended = store.append_new(alerts)
    if appended == 0:
        logger.info("no new alerts")
    else:
        logger.info(f"Appended {appended} of {alerts.num_rows} feed alerts")
    counts_uri = viirs_admin_counts_flow(
        catalog_name=ALERTS_CATALOG,
        table_name=ALERTS_TABLE,
        cell_level=cell_level,
        overwrite=overwrite_admin_counts or appended > 0,
    )
    if send_emails:
        viirs_emails_flow(send_emails=True)
    return appended, counts_uri
