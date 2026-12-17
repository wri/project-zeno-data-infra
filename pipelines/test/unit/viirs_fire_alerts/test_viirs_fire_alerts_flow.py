import datetime

import pytest
from prefect.logging import disable_run_logger
from pyiceberg.catalog.sql import SqlCatalog

from pipelines.viirs_fire_alerts.firms_area_api import FeedGapError
from pipelines.viirs_fire_alerts.prefect_flows import viirs_fire_alerts_flow

HEADER = (
    "latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,"
    "confidence,version,bright_ti5,frp,daynight\n"
)
FEED = HEADER + (
    "19.39964,-155.28406,346.91,0.43,0.46,2026-11-03,0005,N20,nominal,2.0NRT,"
    "304.81,74.87,D\n"
    "-8.1,-60.2,330.1,0.4,0.4,2026-11-04,1730,N20,high,2.0NRT,295.0,10.0,D\n"
)
TABLE = "alerts.viirs_fire_alerts"


class FakeFirmsApi:
    """Serves one CSV for the first window requested and no alerts for the rest,
    recording each window."""

    def __init__(self, content: str, first_available: datetime.date):
        self.content = content
        self.first_available = first_available
        self.windows: list[tuple[datetime.date, int]] = []

    def first_available_date(self) -> datetime.date:
        return self.first_available

    def download(self, start: datetime.date, days: int) -> bytes:
        self.windows.append((start, days))
        if len(self.windows) == 1:
            return self.content.encode()
        return HEADER.encode()


@pytest.fixture
def catalog(tmp_path, monkeypatch) -> SqlCatalog:
    catalog = SqlCatalog(
        "test",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{tmp_path}/warehouse",
    )
    catalog.create_namespace("alerts")
    monkeypatch.setattr(viirs_fire_alerts_flow, "load_catalog", lambda name: catalog)
    return catalog


@pytest.fixture(autouse=True)
def admin_counts(monkeypatch) -> list[dict]:
    """Record the admin counts subflow's calls instead of running it."""
    calls: list[dict] = []

    def record(**kwargs):
        calls.append(kwargs)
        return "counts.parquet"

    monkeypatch.setattr(viirs_fire_alerts_flow, "viirs_admin_counts_flow", record)
    return calls


def serve_feed(
    monkeypatch, content: str, first_available=datetime.date(2026, 8, 1)
) -> FakeFirmsApi:
    api = FakeFirmsApi(content, first_available)
    monkeypatch.setattr(viirs_fire_alerts_flow, "connect_firms", lambda source: api)
    return api


@pytest.fixture(autouse=True)
def viirs_emails(monkeypatch) -> list[dict]:
    """Record the emails subflow's calls instead of running it."""
    calls: list[dict] = []
    monkeypatch.setattr(
        viirs_fire_alerts_flow,
        "viirs_emails_flow",
        lambda **kwargs: calls.append(kwargs),
    )
    return calls


def run_flow(overwrite_admin_counts=False, send_emails=False):
    with disable_run_logger():
        return viirs_fire_alerts_flow.viirs_fire_alerts_flow.fn(
            overwrite_admin_counts=overwrite_admin_counts,
            send_emails=send_emails,
        )


def test_flow_appends_new_alerts_then_nothing_on_the_same_feed(catalog, monkeypatch):
    serve_feed(monkeypatch, FEED)

    first = run_flow()
    snapshot = catalog.load_table(TABLE).current_snapshot().snapshot_id
    second = run_flow()

    assert (first, second) == ((2, "counts.parquet"), (0, "counts.parquet"))
    assert catalog.load_table(TABLE).current_snapshot().snapshot_id == snapshot
    assert catalog.load_table(TABLE).scan().to_arrow().num_rows == 2


def test_admin_counts_are_recomputed_only_after_new_alerts_or_when_asked(
    catalog, monkeypatch, admin_counts
):
    serve_feed(monkeypatch, FEED)

    run_flow()
    run_flow()
    run_flow(overwrite_admin_counts=True)

    assert admin_counts == [
        {
            "catalog_name": "aois",
            "table_name": TABLE,
            "cell_level": 13,
            "overwrite": overwrite,
        }
        for overwrite in (True, False, True)
    ]


def test_emails_are_sent_at_the_end_only_with_send_emails(
    catalog, monkeypatch, viirs_emails
):
    serve_feed(monkeypatch, FEED)

    run_flow()
    assert viirs_emails == []
    run_flow(send_emails=True)

    assert viirs_emails == [{"send_emails": True}]


def test_failed_append_skips_the_admin_counts(catalog, monkeypatch, admin_counts):
    serve_feed(monkeypatch, "latitude,longitude\n1.0,2.0\n")

    with pytest.raises(Exception):
        run_flow()

    assert admin_counts == []


def test_malformed_feed_fails_and_leaves_the_table_unchanged(catalog, monkeypatch):
    serve_feed(monkeypatch, FEED)
    run_flow()
    snapshot = catalog.load_table(TABLE).current_snapshot().snapshot_id
    serve_feed(monkeypatch, "latitude,longitude\n1.0,2.0\n")

    with pytest.raises(Exception):
        run_flow()

    assert catalog.load_table(TABLE).current_snapshot().snapshot_id == snapshot


def test_flow_fetches_from_the_newest_stored_day(catalog, monkeypatch):
    serve_feed(monkeypatch, FEED)
    run_flow()
    api = serve_feed(monkeypatch, HEADER)

    run_flow()

    assert api.windows[0] == (datetime.date(2026, 11, 4), 5)


def test_missing_days_older_than_the_source_fail_and_leave_the_table_unchanged(
    catalog, monkeypatch
):
    serve_feed(monkeypatch, FEED)
    run_flow()
    snapshot = catalog.load_table(TABLE).current_snapshot().snapshot_id
    serve_feed(monkeypatch, FEED, first_available=datetime.date(2026, 11, 20))

    with pytest.raises(FeedGapError):
        run_flow()

    assert catalog.load_table(TABLE).current_snapshot().snapshot_id == snapshot
