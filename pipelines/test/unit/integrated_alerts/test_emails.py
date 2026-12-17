import re
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
import pytest

from pipelines.integrated_alerts import emails
from pipelines.subscription_emails.aoi_names import AOI_NAME_READERS
from pipelines.zeno_api import Subscription


def _subscription(email, dashboard_id, aoi_id, aoi_type="admin"):
    return Subscription(
        subscription_id=f"sub-{dashboard_id}",
        dashboard_id=dashboard_id,
        user_id=f"user-{email}",
        user_email=email,
        aoi_type=aoi_type,
        aoi_id=aoi_id,
        dataset="integrated_alerts",
    )


def _areas(rows):
    return pd.DataFrame(
        rows,
        columns=["aoi_id", "total_ha", "natural_lands_ha", "natural_forest_ha"],
    )


WEEK = (date(2026, 9, 22), date(2026, 9, 28))
LATEST_UPDATE = date(2026, 10, 4)


@pytest.mark.parametrize(
    "alerts_date, week_end",
    [
        (date(2026, 10, 25), date(2026, 10, 20)),  # Sunday version
        (date(2026, 10, 26), date(2026, 10, 20)),  # Monday version
        (date(2026, 10, 24), date(2026, 10, 20)),  # Saturday: 4 days after
        (date(2026, 10, 23), date(2026, 10, 13)),  # Friday: too soon after 10/20
    ],
)
def test_latest_ready_week_end_is_tuesday_far_enough_before(alerts_date, week_end):
    assert emails.latest_ready_week_end(alerts_date) == week_end


def test_next_week_end_is_latest_ready_week_on_first_run():
    assert emails.next_week_end(None, date(2026, 10, 25)) == date(2026, 10, 20)


def test_next_week_end_follows_last_sent_week():
    assert emails.next_week_end(date(2026, 10, 13), date(2026, 10, 25)) == date(
        2026, 10, 20
    )


def test_next_week_end_catches_up_one_week_at_a_time():
    assert emails.next_week_end(date(2026, 9, 29), date(2026, 10, 25)) == date(
        2026, 10, 6
    )


@pytest.mark.parametrize("alerts_date", [date(2026, 10, 25), date(2026, 10, 30)])
def test_next_week_end_is_none_until_next_week_is_ready(alerts_date):
    # The week ending 10/20 was sent; the next ends 10/27, ready from 10/31.
    assert emails.next_week_end(date(2026, 10, 20), alerts_date) is None


def test_week_range_is_seven_days_ending_on_end_date():
    assert emails.week_range(date(2026, 9, 28)) == WEEK


def test_email_subscriptions_keeps_integrated_alerts_on_areas_with_results():
    handled = [
        _subscription("a@x.org", "d1", "BRA.16"),
        _subscription("a@x.org", "d2", "8f0c-saved", aoi_type="custom"),
        _subscription("a@x.org", "d3", "555", aoi_type="protected_area"),
        _subscription("a@x.org", "d4", "6060", aoi_type="key_biodiversity_area"),
        _subscription("a@x.org", "d5", "BRA1038", aoi_type="indigenous_land"),
    ]
    concession = _subscription("a@x.org", "d6", "cmr-123", aoi_type="concession")

    assert emails.email_subscriptions([*handled, concession]) == (
        handled,
        [concession],
    )


def test_every_aoi_type_with_names_has_results_files():
    assert set(emails.RESULTS_NAMES) == set(AOI_NAME_READERS)


def test_admin_alerts_are_read_from_both_admin_results_files():
    assert emails.alert_results_uris("v20261108", "admin") == [
        f"{emails.INTEGRATED_ALERTS_PREFIX}/v20261108/admin-integrated-alerts.parquet",
        f"{emails.INTEGRATED_ALERTS_PREFIX}/v20261108/"
        "admin_subdistrict-integrated-alerts.parquet",
    ]


@pytest.mark.parametrize(
    "missing_file, aoi_types",
    [("custom-", {"custom"}), ("admin_subdistrict-", {"admin"})],
)
def test_aoi_types_with_a_results_file_missing_from_the_version_are_listed(
    monkeypatch, missing_file, aoi_types
):
    monkeypatch.setattr(emails, "s3_uri_exists", lambda uri: missing_file not in uri)

    assert emails.list_aoi_types_without_results("v20261108") == aoi_types


@pytest.fixture
def results_files(tmp_path, monkeypatch):
    """An admin and a custom results file with one alert each, read in place of
    the version's files on S3."""

    def results(aoi_id, aoi_type):
        return pd.DataFrame(
            {
                "aoi_id": [aoi_id],
                "aoi_type": [aoi_type],
                "natural_lands_class": pd.array([2], dtype="uint8"),
                "alert_date": [date(2026, 9, 23)],
                "alert_confidence": ["high"],
                "area_ha": [5.0],
            }
        )

    admin, custom = tmp_path / "admin.parquet", tmp_path / "custom.parquet"
    results("BRA.16", "admin").to_parquet(admin)
    results("8f0c-saved", "custom").to_parquet(custom)
    paths = [str(admin), str(custom)]
    monkeypatch.setattr(emails, "s3_dataset", lambda uris: ds.dataset(paths))


def test_alert_areas_cover_aois_from_every_results_file(results_files):
    areas = emails.read_alert_areas(
        ["admin-results", "custom-results"], ["BRA.16", "8f0c-saved"], *WEEK
    )

    assert sorted(areas["aoi_id"]) == ["8f0c-saved", "BRA.16"]


def test_summarize_alert_areas_splits_natural_lands_and_forest():
    alerts = pd.DataFrame(
        {
            "aoi_id": ["BRA.16"] * 5 + ["PER.17"],
            # 2 is natural forest, 3 other natural lands, 14 and 0 outside.
            "natural_lands_class": [2, 2, 3, 14, 0, 9],
            "area_ha": [1.0, 2.0, 4.0, 8.0, 16.0, 5.0],
        }
    )

    areas = emails.summarize_alert_areas(alerts)

    pd.testing.assert_frame_equal(
        areas,
        _areas([["BRA.16", 31.0, 7.0, 3.0], ["PER.17", 5.0, 5.0, 5.0]]),
    )


@pytest.mark.parametrize(
    "area_ha, expected",
    [
        (0, "0 ha"),
        (0.4, "<1 ha"),
        (0.99, "<1 ha"),
        (1.4, "1 ha"),
        (860.2, "860 ha"),
        (999.6, "1.0 kha"),
        (48012.0, "48.0 kha"),
        (1234567.0, "1,234.6 kha"),
    ],
)
def test_format_area(area_ha, expected):
    assert emails.format_area(area_ha) == expected


def test_build_emails_matches_sample_email():
    subscriptions = [
        _subscription("a@x.org", "d1", "PER.17"),
        _subscription("a@x.org", "d2", "BRA.16"),
        _subscription("b@x.org", "d3", "PER.17"),
    ]
    areas = {
        "admin": _areas([["BRA.16", 128.0, 96.0, 57.0], ["PER.17", 34.0, 32.0, 30.0]])
    }
    names = {"admin": {"BRA.16": "Paraná, Brazil", "PER.17": "Madre de Dios, Peru"}}

    built = emails.build_emails(subscriptions, areas, names, *WEEK, LATEST_UPDATE)

    assert built["a@x.org"] == {
        "week_label": "22 – 28 Sep 2026",
        "latest_update": "4 Oct 2026",
        "total_area": "162 ha",
        "dashboard_count": 2,
        "more_dashboard_count": 0,
        "dashboards_url": "https://horizon.globalnaturewatch.org/dashboards",
        "manage_url": (
            "https://horizon.globalnaturewatch.org/subscriptions"
            "?ff=email-subscriptions"
        ),
        "dashboards": [
            {
                "dashboard_id": "d2",
                "name": "Paraná, Brazil",
                "url": "https://horizon.globalnaturewatch.org/dashboards/d2",
                "total_area": "128 ha",
                "natural_lands_area": "96 ha",
                "natural_forest_area": "57 ha",
                "bar_natural_forest_pct": 45,
                "bar_other_natural_pct": 30,
                "bar_outside_pct": 25,
            },
            {
                "dashboard_id": "d1",
                "name": "Madre de Dios, Peru",
                "url": "https://horizon.globalnaturewatch.org/dashboards/d1",
                "total_area": "34 ha",
                "natural_lands_area": "32 ha",
                "natural_forest_area": "30 ha",
                # Scaled to Paraná's total, the longest bar.
                "bar_natural_forest_pct": 23,
                "bar_other_natural_pct": 2,
                "bar_outside_pct": 2,
            },
        ],
    }
    # b's only dashboard is scaled to its own total.
    (dashboard,) = built["b@x.org"]["dashboards"]
    assert dashboard["bar_natural_forest_pct"] == 88


TEMPLATE_PATH = Path(emails.__file__).parent / "templates" / "gnw_weekly_alerts.html"
# A link the template only shows when it's given, which it isn't yet.
OPTIONAL_TEMPLATE_FIELDS = {"download_url"}
TEMPLATE_KEYWORDS = {"if", "elseif", "else", "end", "each", "and", "or", "not"}


def _template_fields():
    """The top-level and per-dashboard (loop_var.*) fields the template uses."""
    fields, dashboard_fields = set(), set()
    for expression in re.findall(r"\{\{\{?(.*?)\}?\}\}", TEMPLATE_PATH.read_text()):
        for name in re.findall(r"[A-Za-z_][\w.]*", expression):
            if name in TEMPLATE_KEYWORDS:
                continue
            if name.startswith("loop_var."):
                dashboard_fields.add(name.removeprefix("loop_var."))
            else:
                fields.add(name)
    return fields, dashboard_fields


def test_build_emails_gives_every_field_the_template_uses():
    # SparkPost accepts a send whose data lacks a field the template uses, then
    # fails to render it (e.g. comparing a missing number), and the email is
    # silently never sent. So the template and build_emails must stay in sync.
    subscriptions = [_subscription("a@x.org", "d1", "BRA.16")]
    areas = {"admin": _areas([["BRA.16", 128.0, 96.0, 57.0]])}

    email = emails.build_emails(subscriptions, areas, {}, *WEEK, LATEST_UPDATE)[
        "a@x.org"
    ]

    fields, dashboard_fields = _template_fields()
    assert "total_area" in fields and "name" in dashboard_fields  # parsed
    assert fields - OPTIONAL_TEMPLATE_FIELDS <= set(email)
    assert dashboard_fields <= set(email["dashboards"][0])


def test_build_emails_leaves_out_dashboards_and_subscribers_without_alerts():
    subscriptions = [
        _subscription("a@x.org", "d1", "BRA.16"),
        _subscription("a@x.org", "d2", "PER.17"),
        _subscription("b@x.org", "d3", "PER.17"),
        _subscription("c@x.org", "d4", "COL.1"),
    ]
    areas = {"admin": _areas([["BRA.16", 5.0, 5.0, 5.0], ["PER.17", 0.0, 0.0, 0.0]])}

    built = emails.build_emails(subscriptions, areas, {}, *WEEK, LATEST_UPDATE)

    assert list(built) == ["a@x.org"]
    assert [d["dashboard_id"] for d in built["a@x.org"]["dashboards"]] == ["d1"]


def test_build_emails_shows_top_dashboards_and_counts_the_rest():
    count = emails.MAX_DASHBOARDS + 2
    subscriptions = [
        _subscription("a@x.org", f"d{i}", f"AOI.{i}") for i in range(count)
    ]
    areas = {
        "admin": _areas([[f"AOI.{i}", float(i + 1), 0.0, 0.0] for i in range(count)])
    }

    email = emails.build_emails(subscriptions, areas, {}, *WEEK, LATEST_UPDATE)[
        "a@x.org"
    ]

    assert email["dashboard_count"] == count
    assert email["more_dashboard_count"] == 2
    assert email["total_area"] == f"{sum(range(1, count + 1))} ha"
    assert [d["total_area"] for d in email["dashboards"]] == [
        f"{i} ha" for i in range(count, 2, -1)
    ]


def test_sent_markers_are_per_week_and_aoi_type():
    week_end = date(2026, 10, 20)
    uri = emails.SENT_MARKERS.uri(emails.week_run_id(week_end), "a@x.org", "custom")

    assert uri.startswith(
        "s3://lcl-analytics/zonal-statistics/integrated-alerts/"
        "subscription-emails/sent/2026-10-20/"
    )
    assert uri.endswith("-custom.json")
    assert "a@x.org" not in uri


def test_build_emails_keeps_each_types_figures_for_a_shared_id():
    subscriptions = [
        _subscription("a@x.org", "d1", "6060", aoi_type="protected_area"),
        _subscription("a@x.org", "d2", "6060", aoi_type="key_biodiversity_area"),
    ]
    areas = {
        "protected_area": _areas([["6060", 7.0, 7.0, 7.0]]),
        "key_biodiversity_area": _areas([["6060", 2.0, 2.0, 2.0]]),
    }
    names = {
        "protected_area": {"6060": "A park"},
        "key_biodiversity_area": {"6060": "A KBA"},
    }

    email = emails.build_emails(subscriptions, areas, names, *WEEK, LATEST_UPDATE)[
        "a@x.org"
    ]

    assert [(d["name"], d["total_area"]) for d in email["dashboards"]] == [
        ("A park", "7 ha"),
        ("A KBA", "2 ha"),
    ]
