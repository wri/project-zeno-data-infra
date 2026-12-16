from datetime import date

import pytest

from pipelines.subscription_emails import formatting


@pytest.mark.parametrize(
    "start, end, expected",
    [
        (date(2026, 9, 22), date(2026, 9, 28), "22 – 28 Sep 2026"),
        (date(2026, 9, 28), date(2026, 10, 4), "28 Sep – 4 Oct 2026"),
        (date(2026, 12, 29), date(2027, 1, 4), "29 Dec 2026 – 4 Jan 2027"),
    ],
)
def test_format_date_range(start, end, expected):
    assert formatting.format_date_range(start, end) == expected


def test_format_dates_of_one_or_several_days():
    one_day = formatting.format_dates(date(2026, 12, 7), date(2026, 12, 7))
    assert one_day == "7 Dec 2026"
    several = formatting.format_dates(date(2026, 11, 30), date(2026, 12, 7))
    assert several == "30 Nov – 7 Dec 2026"


def test_format_count():
    assert formatting.format_count(1234567) == "1,234,567"


def test_dashboard_url():
    assert formatting.dashboard_url("d1") == (
        "https://horizon.globalnaturewatch.org/dashboards/d1"
    )
