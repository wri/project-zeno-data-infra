import httpx
import pytest
from prefect.logging import disable_run_logger
from prefect.states import Failed

from pipelines.sparkpost import RejectedRecipientError
from pipelines.subscription_emails import sending
from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.test.unit.subscription_emails.conftest import make_subscription

RUN = "2026-10-20"
DATA = {"total_area": "12 ha", "dashboards": []}


def _status_error(status):
    request = httpx.Request("POST", "https://api.sparkpost.com/api/v1/transmissions")
    return httpx.HTTPStatusError(
        "error", request=request, response=httpx.Response(status, request=request)
    )


def test_retry_if_transient_retries_server_errors():
    # Prefect passes the task's exception as the data of a Failed state.
    assert sending.retry_if_transient(None, None, Failed(data=_status_error(503)))


def test_retry_if_transient_does_not_retry_request_errors():
    assert not sending.retry_if_transient(None, None, Failed(data=_status_error(401)))


class FakeSparkPost:
    """Stands in for SparkPostClient: records each send's template and
    recipients, and raises `error` instead of sending if it's set."""

    def __init__(self):
        self.sent = []
        self.error = None

    def __call__(self, api_key):
        return self

    def send_template(self, template_id, substitution_data, recipients):
        if self.error is not None:
            raise self.error
        self.sent.append((template_id, recipients))
        return {"id": "123", "total_accepted_recipients": len(recipients)}


@pytest.fixture
def sparkpost(monkeypatch):
    fake = FakeSparkPost()
    monkeypatch.setattr(sending, "SparkPostClient", fake)
    monkeypatch.setattr(sending, "get_secret", lambda _: "key")
    return fake


@pytest.fixture
def markers(tmp_path):
    return SentMarkers(f"{tmp_path}/sent", by_aoi_type=True)


def _send(markers, email="a@x.org", test_recipient=None):
    # .fn runs the task's function directly, without the Prefect engine.
    with disable_run_logger():
        return sending.send_email_task.fn(
            "a-template",
            markers,
            RUN,
            email,
            ["admin", "custom"],
            DATA,
            test_recipient,
        )


def _marked(markers, email):
    subscriptions = [
        make_subscription(email, "d1", "BRA.16"),
        make_subscription(email, "d2", "8f0c", aoi_type="custom"),
    ]
    unsent = markers.select_unsent(subscriptions, RUN)
    return [s.aoi_type for s in subscriptions if s not in unsent]


def test_send_email_task_sends_and_marks_each_aoi_type_in_the_email(sparkpost, markers):
    assert _send(markers) == "sent"

    assert sparkpost.sent == [("a-template", ["a@x.org"])]
    assert _marked(markers, "a@x.org") == ["admin", "custom"]


def test_send_email_task_marks_a_rejected_recipient(sparkpost, markers):
    sparkpost.error = RejectedRecipientError("At least one valid recipient")

    assert _send(markers, email="not-an-email") == "rejected"

    assert _marked(markers, "not-an-email") == ["admin", "custom"]


def test_send_email_task_sends_to_test_recipient_without_marking(sparkpost, markers):
    assert _send(markers, test_recipient="tester@x.org") == "sent"

    assert sparkpost.sent == [("a-template", ["tester@x.org"])]
    assert markers.list_sent(RUN) == set()


def test_send_email_task_raises_other_send_errors_without_marking(sparkpost, markers):
    sparkpost.error = _status_error(503)

    with pytest.raises(httpx.HTTPStatusError):
        _send(markers)

    assert markers.list_sent(RUN) == set()


def test_test_sends_ignore_what_was_sent(markers):
    subscriptions = [make_subscription("a@x.org", "d1", "BRA.16")]
    markers.mark_sent(RUN, "a@x.org", ["admin"], {})

    assert sending.select_unsent(markers, RUN, subscriptions, None) == []
    assert (
        sending.select_unsent(markers, RUN, subscriptions, "tester@x.org")
        == subscriptions
    )
