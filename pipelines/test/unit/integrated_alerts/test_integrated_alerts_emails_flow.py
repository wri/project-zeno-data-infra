from datetime import date

import pandas as pd
import pytest
from prefect.testing.utilities import prefect_test_harness

from pipelines.integrated_alerts import emails
from pipelines.integrated_alerts.prefect_flows import integrated_alerts_emails_flow
from pipelines.subscription_emails import aoi_names, sending
from pipelines.subscription_emails import subscriptions as subscriptions_module
from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.zeno_api import Subscription, ZenoApiClient


class FakeSparkPost:
    """Stands in for SparkPostClient: records each send's recipients and the
    names of the dashboards each was sent, and raises `error` instead of sending
    if it's set."""

    def __init__(self):
        self.sent_to = []
        self.dashboards_sent = {}
        self.error = None

    def __call__(self, api_key):
        return self

    def send_template(self, template_id, substitution_data, recipients):
        if self.error is not None:
            raise self.error
        self.sent_to.extend(recipients)
        for recipient in recipients:
            self.dashboards_sent[recipient] = [
                dashboard["name"] for dashboard in substitution_data["dashboards"]
            ]
        return {"id": "123", "total_accepted_recipients": len(recipients)}


@pytest.fixture
def sparkpost(monkeypatch):
    fake = FakeSparkPost()
    monkeypatch.setattr(sending, "SparkPostClient", fake)
    monkeypatch.setattr(sending, "get_secret", lambda _: "key")
    return fake


@pytest.fixture
def markers(tmp_path, monkeypatch):
    """The sent markers, under tmp_path instead of S3."""
    markers = SentMarkers(f"{tmp_path}/sent", by_aoi_type=True)
    monkeypatch.setattr(emails, "SENT_MARKERS", markers)
    return markers


def _mark_sent(markers, email, aoi_type):
    markers.mark_sent(
        emails.week_run_id(LATEST_WEEK_END), email, [aoi_type], {"id": "earlier"}
    )


@pytest.fixture(scope="module")
def prefect_server():
    with prefect_test_harness():
        yield


def _subscription(email, aoi_type, aoi_id):
    return Subscription(
        subscription_id=f"sub-{aoi_id}",
        dashboard_id=f"dashboard-{aoi_id}",
        user_id=f"user-{email}",
        user_email=email,
        aoi_type=aoi_type,
        aoi_id=aoi_id,
        dataset="integrated_alerts",
    )


class FakeS3:
    """The S3 state the flow reads and writes, in memory: the last week recorded
    as sent, the weeks recorded as skipped, and which AOI type's results are
    missing from the version."""

    def __init__(self):
        self.last_sent_week_end = None
        self.skipped_weeks = []
        self.missing_type = None
        self.weeks_recorded = []

    def write_skipped_weeks(self, weeks):
        self.skipped_weeks = list(weeks)


# The latest ready week of version v20261108.
LATEST_WEEK_END = date(2026, 11, 3)


@pytest.fixture
def s3(monkeypatch):
    """Run the flow for two subscribers, a@x.org with an admin and a custom
    dashboard and b@x.org with an admin one, against in-memory S3 state."""
    fake = FakeS3()
    subscriptions = [
        _subscription("a@x.org", "admin", "BRA.16"),
        _subscription("a@x.org", "custom", "8f0c-saved"),
        _subscription("b@x.org", "admin", "PER.17"),
    ]
    monkeypatch.setattr(
        ZenoApiClient,
        "list_subscriptions",
        lambda self: subscriptions,
    )
    monkeypatch.setattr(subscriptions_module, "get_secret", lambda _: "key")
    monkeypatch.setattr(
        emails, "read_latest_integrated_alerts_version", lambda: "v20261108"
    )
    monkeypatch.setattr(
        emails, "read_last_sent_week_end", lambda: fake.last_sent_week_end
    )
    monkeypatch.setattr(
        emails,
        "s3_uri_exists",
        lambda uri: fake.missing_type is None or fake.missing_type not in uri,
    )
    monkeypatch.setattr(
        emails,
        "read_alert_areas",
        lambda uris, aoi_ids, start, end: pd.DataFrame(
            {
                "aoi_id": aoi_ids,
                "total_ha": 10.0,
                "natural_lands_ha": 5.0,
                "natural_forest_ha": 1.0,
            }
        ),
    )
    monkeypatch.setattr(
        aoi_names,
        "read_names",
        lambda by_type: {"admin": {"BRA.16": "Paraná", "PER.17": "Loreto"}},
    )
    monkeypatch.setattr(emails, "write_last_sent_week_end", fake.weeks_recorded.append)
    monkeypatch.setattr(emails, "delete_old_sent_markers", lambda today: 0)
    monkeypatch.setattr(emails, "read_skipped_weeks", lambda: fake.skipped_weeks)
    monkeypatch.setattr(emails, "write_skipped_weeks", fake.write_skipped_weeks)
    return fake


def _run_flow(**parameters):
    flow = integrated_alerts_emails_flow.integrated_alerts_emails_flow.with_options(
        retries=0
    )
    return flow(send_emails=True, **parameters)


def test_admin_dashboards_are_sent_while_custom_results_are_missing(
    prefect_server, s3, sparkpost, markers
):
    s3.missing_type = "custom"

    _run_flow()

    assert sparkpost.dashboards_sent == {"a@x.org": ["Paraná"], "b@x.org": ["Loreto"]}
    assert s3.weeks_recorded == [LATEST_WEEK_END]
    assert s3.skipped_weeks == [LATEST_WEEK_END]


def test_a_skipped_week_sends_only_the_dashboards_not_yet_sent(
    prefect_server, s3, sparkpost, markers
):
    # The latest week's admin dashboards were sent while custom results were
    # missing, so no next week is ready.
    s3.last_sent_week_end = LATEST_WEEK_END
    s3.skipped_weeks = [LATEST_WEEK_END]
    _mark_sent(markers, "a@x.org", "admin")
    _mark_sent(markers, "b@x.org", "admin")

    _run_flow()

    assert sparkpost.dashboards_sent == {"a@x.org": ["8f0c-saved"]}
    assert s3.skipped_weeks == []
    assert s3.weeks_recorded == []


def test_a_skipped_week_stays_recorded_while_results_are_still_missing(
    prefect_server, s3, sparkpost, markers
):
    s3.last_sent_week_end = LATEST_WEEK_END
    s3.skipped_weeks = [LATEST_WEEK_END]
    s3.missing_type = "custom"
    _mark_sent(markers, "a@x.org", "admin")
    _mark_sent(markers, "b@x.org", "admin")

    _run_flow()

    assert sparkpost.dashboards_sent == {}
    assert s3.skipped_weeks == [LATEST_WEEK_END]


def test_all_of_a_subscribers_dashboards_go_in_one_email(
    prefect_server, s3, sparkpost, markers
):
    _run_flow()

    assert sorted(sparkpost.sent_to) == ["a@x.org", "b@x.org"]
    assert sparkpost.dashboards_sent == {
        "a@x.org": ["8f0c-saved", "Paraná"],
        "b@x.org": ["Loreto"],
    }
    assert s3.skipped_weeks == []
