from datetime import date, timedelta
from pathlib import Path

import geopandas as gpd
import httpx
import pyarrow as pa
import pytest
from prefect.testing.utilities import prefect_test_harness
from pyiceberg.catalog.sql import SqlCatalog
from shapely.geometry import box

from pipelines.subscription_emails import sending
from pipelines.viirs_fire_alerts import admin_counts, emails
from pipelines.viirs_fire_alerts.iceberg_alert_store import IcebergAlertStore
from pipelines.viirs_fire_alerts.prefect_flows import viirs_emails_flow
from pipelines.viirs_fire_alerts.prefect_flows.viirs_fire_alerts_flow import (
    ALERTS_TABLE,
)
from pipelines.zeno_api import Subscription

# The finest admin units of the admin counts.
ADMIN_UNITS = gpd.GeoDataFrame(
    {"aoi_id": ["BRA.14.1", "IDN.26.1"]},
    geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)],
    crs="EPSG:4326",
)
# Geometries of the subscribed areas below level 2, which are counted from the
# detection points.
AREAS = {"IDN.26.1.2": box(10, 0, 20, 10)}
# Each subscriber's areas: a@x.org has two dashboards, one counted from the
# admin counts (BRA.14) and one from the points (IDN.26.1.2); b@x.org has one.
SUBSCRIPTIONS = [
    Subscription("s1", "d1", "u1", "a@x.org", "admin", "BRA.14_1", "viirs"),
    Subscription("s2", "d2", "u1", "a@x.org", "admin", "IDN.26.1.2", "viirs"),
    Subscription("s3", "d3", "u2", "b@x.org", "admin", "IDN.26.1.2", "viirs"),
    Subscription("s4", "d1", "u1", "a@x.org", "admin", "BRA.14", "integrated_alerts"),
]


@pytest.fixture(scope="module")
def prefect_server():
    with prefect_test_harness():
        yield


@pytest.fixture
def store(tmp_path, monkeypatch) -> IcebergAlertStore:
    catalog = SqlCatalog(
        "test",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{tmp_path}/warehouse",
    )
    catalog.create_namespace("alerts")
    monkeypatch.setattr(viirs_emails_flow, "load_catalog", lambda name: catalog)
    monkeypatch.setattr(
        viirs_emails_flow, "result_uri", lambda version: f"{tmp_path}/{version}.parquet"
    )
    monkeypatch.setattr(viirs_emails_flow, "latest_uri", lambda: f"{tmp_path}/latest")
    # The flow opens ALERTS_TABLE itself, so the store must use the same name.
    return IcebergAlertStore(catalog, ALERTS_TABLE, cell_level=13)


# A low confidence alert in no area, appended to make the days before it
# complete without adding detections to any email.
NO_AREA = (100, 50)


def append(store, rows, complete=True):
    """Append detections from (longitude, latitude, acq_date, acq_time,
    confidence), then write the admin counts through the last complete day and
    mark them latest, as the daily alerts flow does. If complete, also append
    an alert in no area on the day after the rows, so their days are complete."""
    if complete:
        next_day = max(date.fromisoformat(r[2]) for r in rows) + timedelta(days=1)
        rows = [*rows, (*NO_AREA, next_day.isoformat(), "0000", "l")]
    store.append_new(
        pa.table(
            {
                "latitude": [float(r[1]) for r in rows],
                "longitude": [float(r[0]) for r in rows],
                "acq_date": [date.fromisoformat(r[2]) for r in rows],
                "acq_time": [r[3] for r in rows],
                "confidence": [r[4] for r in rows],
                "bright_ti4": [300.0] * len(rows),
                "bright_ti5": [290.0] * len(rows),
                "frp": [1.0] * len(rows),
            }
        )
    )
    last_day = admin_counts.last_complete_day(store.latest_date())
    alerts = admin_counts.read_alerts(store.table(), last_day)
    counts = admin_counts.admin_alert_counts(alerts, ADMIN_UNITS)
    version = f"v{last_day:%Y%m%d}"
    counts.to_parquet(viirs_emails_flow.result_uri(version))
    Path(viirs_emails_flow.latest_uri()).write_text(version)


class FakeSparkPost:
    """Records each send's recipient and dashboard counts, and fails sends to
    the addresses in `failing`."""

    def __init__(self):
        self.sent = []
        self.failing = set()

    def __call__(self, api_key):
        return self

    def send_template(self, template_id, substitution_data, recipients):
        (recipient,) = recipients
        if recipient in self.failing:
            request = httpx.Request("POST", "https://api.sparkpost.com")
            raise httpx.HTTPStatusError(
                "error", request=request, response=httpx.Response(400, request=request)
            )
        dashboards = {d["name"]: d["total"] for d in substitution_data["dashboards"]}
        self.sent.append((recipient, dashboards))
        return {"id": "123"}


@pytest.fixture
def sparkpost(monkeypatch, store, email_state):
    """Run the flow against the test table, with state under tmp_path, the
    fixed subscriptions and areas, and a fake SparkPost."""
    fake = FakeSparkPost()
    monkeypatch.setattr(sending, "SparkPostClient", fake)
    monkeypatch.setattr(sending, "get_secret", lambda _: "key")
    monkeypatch.setattr(
        viirs_emails_flow.list_subscriptions_task, "fn", lambda: SUBSCRIPTIONS
    )
    monkeypatch.setattr(viirs_emails_flow.read_aoi_names_task, "fn", lambda by_type: {})
    monkeypatch.setitem(
        emails.AOI_GEOMETRY_READERS,
        "admin",
        lambda ids: gpd.GeoDataFrame(
            {"aoi_id": ids}, geometry=[AREAS[i] for i in ids], crs="EPSG:4326"
        ),
    )
    return fake


def run_flow(**parameters):
    flow = viirs_emails_flow.viirs_emails_flow.with_options(retries=0)
    return flow(**parameters)


def test_first_run_records_detections_without_emailing(
    prefect_server, store, sparkpost
):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])

    assert run_flow(send_emails=True) == 0

    assert sparkpost.sent == []
    assert len(emails.read_emailed_detections()) == 1


def test_new_detections_are_emailed_once_per_subscriber(
    prefect_server, store, sparkpost
):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])
    run_flow(send_emails=True)
    append(
        store,
        [
            (2, 2, "2026-12-07", "0130", "h"),
            (3, 3, "2026-12-07", "0200", "n"),
            (15, 5, "2026-12-07", "0300", "n"),
            (1, 1, "2026-12-07", "0400", "l"),  # low confidence isn't emailed
            (50, 50, "2026-12-07", "0400", "h"),  # in no area
        ],
    )

    assert run_flow(send_emails=True) == 2

    assert sorted(sparkpost.sent) == [
        ("a@x.org", {"BRA.14": "2", "IDN.26.1.2": "1"}),
        ("b@x.org", {"IDN.26.1.2": "1"}),
    ]
    assert emails.read_pending_batch() is None
    # Nothing new, so nothing is sent again.
    assert run_flow(send_emails=True) == 0
    assert len(sparkpost.sent) == 2


def test_late_detections_for_an_earlier_day_are_emailed(
    prefect_server, store, sparkpost
):
    append(store, [(1, 1, "2026-12-07", "0130", "h")])
    run_flow(send_emails=True)
    append(store, [(1, 1, "2026-12-06", "2300", "n")])

    run_flow(send_emails=True)

    assert sparkpost.sent == [("a@x.org", {"BRA.14": "1"})]


def test_a_failed_run_sends_only_the_unsent_emails_on_the_next_run(
    prefect_server, store, sparkpost
):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])
    run_flow(send_emails=True)
    append(store, [(15, 5, "2026-12-07", "0300", "n")])
    sparkpost.failing = {"b@x.org"}

    with pytest.raises(RuntimeError, match="1 of 2 emails failed"):
        run_flow(send_emails=True)
    assert sparkpost.sent == [("a@x.org", {"IDN.26.1.2": "1"})]
    assert emails.read_pending_batch() is not None

    # The next run sends the old batch's unsent email, then a new batch of the
    # detections appended meanwhile, without the old batch's.
    append(store, [(16, 6, "2026-12-07", "0500", "h")])
    sparkpost.failing = set()
    assert run_flow(send_emails=True) == 3
    assert sparkpost.sent[1] == ("b@x.org", {"IDN.26.1.2": "1"})
    assert sorted(sparkpost.sent[2:]) == [
        ("a@x.org", {"IDN.26.1.2": "1"}),
        ("b@x.org", {"IDN.26.1.2": "1"}),
    ]
    assert emails.read_pending_batch() is None

    assert run_flow(send_emails=True) == 0
    assert len(sparkpost.sent) == 4


def test_a_batch_failing_again_holds_back_the_new_detections(
    prefect_server, store, sparkpost
):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])
    run_flow(send_emails=True)
    append(store, [(15, 5, "2026-12-07", "0300", "n")])
    sparkpost.failing = {"b@x.org"}
    with pytest.raises(RuntimeError):
        run_flow(send_emails=True)
    batch_id, _, _ = emails.read_pending_batch()

    append(store, [(2, 2, "2026-12-07", "0500", "h")])
    with pytest.raises(RuntimeError):
        run_flow(send_emails=True)

    # a@x.org isn't sent the new detection until the old batch is complete.
    assert sparkpost.sent == [("a@x.org", {"IDN.26.1.2": "1"})]
    assert emails.read_pending_batch()[0] == batch_id
    sparkpost.failing = set()
    run_flow(send_emails=True)
    assert sparkpost.sent[1:] == [
        ("b@x.org", {"IDN.26.1.2": "1"}),
        ("a@x.org", {"BRA.14": "1"}),
    ]


def test_dry_run_after_a_failed_run_shows_old_and_new_batches_once(
    prefect_server, store, sparkpost, caplog
):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])
    run_flow(send_emails=True)
    append(store, [(15, 5, "2026-12-07", "0300", "n")])
    sparkpost.failing = {"b@x.org"}
    with pytest.raises(RuntimeError):
        run_flow(send_emails=True)
    append(store, [(2, 2, "2026-12-07", "0500", "h")])

    # The old batch's unsent email (b@x.org's), then the new batch's (a@x.org's).
    assert run_flow() == 2

    assert caplog.text.count("b@x.org: ") == 1
    assert caplog.text.count("a@x.org: ") == 1
    assert emails.read_pending_batch() is not None


def test_test_sends_record_nothing(prefect_server, store, sparkpost):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])
    run_flow(send_emails=True)
    append(store, [(2, 2, "2026-12-07", "0130", "h")])

    run_flow(send_emails=True, test_recipient="tester@x.org")

    assert sparkpost.sent == [("tester@x.org", {"BRA.14": "1"})]
    assert emails.read_pending_batch() is None
    run_flow(send_emails=True)
    assert sparkpost.sent[1:] == [("a@x.org", {"BRA.14": "1"})]


def test_dry_run_before_first_run_shows_the_last_complete_day(
    prefect_server, store, sparkpost, caplog
):
    append(
        store,
        [(1, 1, "2026-12-05", "0130", "h"), (2, 2, "2026-12-06", "0130", "n")],
    )

    assert run_flow() == 1

    assert sparkpost.sent == []
    assert '"total_detections": "1"' in caplog.text
    assert emails.read_emailed_detections() is None


def test_the_newest_day_waits_until_it_is_complete(prefect_server, store, sparkpost):
    append(store, [(1, 1, "2026-12-06", "0130", "h")])
    run_flow(send_emails=True)
    # 7 Dec is the newest day, so it may still be partial.
    append(
        store,
        [(2, 2, "2026-12-07", "0130", "h"), (15, 5, "2026-12-07", "0200", "n")],
        complete=False,
    )

    assert run_flow(send_emails=True) == 0
    assert sparkpost.sent == []

    # A day later, 7 Dec is complete, with a detection that arrived late.
    append(store, [(3, 3, "2026-12-07", "2300", "n")])
    assert run_flow(send_emails=True) == 2
    assert sorted(sparkpost.sent) == [
        ("a@x.org", {"BRA.14": "2", "IDN.26.1.2": "1"}),
        ("b@x.org", {"IDN.26.1.2": "1"}),
    ]


def test_the_first_run_leaves_the_newest_day_for_the_next_email(
    prefect_server, store, sparkpost
):
    append(
        store,
        [(1, 1, "2026-12-06", "0130", "h"), (2, 2, "2026-12-07", "0130", "h")],
        complete=False,
    )
    run_flow(send_emails=True)

    append(store, [(16, 6, "2026-12-07", "0500", "n")])
    run_flow(send_emails=True)

    assert sorted(sparkpost.sent) == [
        ("a@x.org", {"BRA.14": "1", "IDN.26.1.2": "1"}),
        ("b@x.org", {"IDN.26.1.2": "1"}),
    ]
