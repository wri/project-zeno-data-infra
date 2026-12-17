import pytest

from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.viirs_fire_alerts import emails


@pytest.fixture
def email_state(tmp_path, monkeypatch):
    """Keep the Fires emails' emailed keys and admin counts, pending batch and
    sent markers under tmp_path instead of S3."""
    root = tmp_path / "state"
    monkeypatch.setattr(
        emails, "EMAILED_DETECTIONS_URI", f"{root}/emailed_detections.parquet"
    )
    monkeypatch.setattr(
        emails, "EMAILED_ADMIN_COUNTS_URI", f"{root}/emailed_admin_counts.parquet"
    )
    monkeypatch.setattr(emails, "PENDING_PREFIX", f"{root}/pending")
    monkeypatch.setattr(emails, "SENT_MARKERS", SentMarkers(f"{root}/sent"))
    return root
