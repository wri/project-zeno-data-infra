"""Links and number and date formats shared by the alert emails."""

from datetime import date

# Dashboards shown in an email's table; the rest are only counted.
MAX_DASHBOARDS = 10
# Links in the emails, to all of the user's dashboards, to each one, and to the
# page for managing their alert emails.
# (These may later come with the subscriptions from the API instead.)
DASHBOARDS_URL = "https://horizon.globalnaturewatch.org/dashboards"
DASHBOARD_URL = "https://horizon.globalnaturewatch.org/dashboards/{dashboard_id}"
MANAGE_URL = (
    "https://horizon.globalnaturewatch.org/subscriptions?ff=email-subscriptions"
)


def dashboard_url(dashboard_id: str) -> str:
    return DASHBOARD_URL.format(dashboard_id=dashboard_id)


def format_date(day: date) -> str:
    """E.g. "7 Dec 2026"."""
    return f"{day.day} {day:%b %Y}"


def format_date_range(start_date: date, end_date: date) -> str:
    """E.g. "22 – 28 Sep 2026", "28 Sep – 4 Oct 2026" or
    "29 Dec 2026 – 4 Jan 2027"."""
    if start_date.year != end_date.year:
        start = format_date(start_date)
    elif start_date.month != end_date.month:
        start = f"{start_date.day} {start_date:%b}"
    else:
        start = str(start_date.day)
    return f"{start} – {format_date(end_date)}"


def format_dates(first: date, last: date) -> str:
    """E.g. "7 Dec 2026" or "6 – 7 Dec 2026"."""
    if first == last:
        return format_date(last)
    return format_date_range(first, last)


def format_count(count: int) -> str:
    """E.g. "1,234"."""
    return f"{count:,}"
