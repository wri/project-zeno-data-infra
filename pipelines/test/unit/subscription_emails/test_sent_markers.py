import json
import re
from datetime import date

from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.test.unit.subscription_emails.conftest import make_subscription

RUN = "2026-11-03"


def test_uri_hides_email_address(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent")

    uri = markers.uri(RUN, "a@x.org", "custom")

    assert "a@x.org" not in uri
    assert re.fullmatch(rf"{tmp_path}/sent/{RUN}/[0-9a-f]{{16}}\.json", uri)


def test_uri_is_per_aoi_type_if_by_aoi_type(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent", by_aoi_type=True)

    uri = markers.uri(RUN, "a@x.org", "custom")

    assert re.fullmatch(rf"{tmp_path}/sent/{RUN}/[0-9a-f]{{16}}-custom\.json", uri)


def test_subscribers_already_sent_the_run_are_left_out(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent")
    subscriptions = [
        make_subscription("a@x.org", "d1", "BRA.16"),
        make_subscription("a@x.org", "d2", "8f0c", aoi_type="custom"),
        make_subscription("b@x.org", "d3", "PER.17"),
    ]
    markers.mark_sent(RUN, "a@x.org", ["admin", "custom"], {"id": "1"})
    markers.mark_sent("2026-10-27", "b@x.org", ["admin"], {"id": "2"})

    assert markers.select_unsent(subscriptions, RUN) == subscriptions[2:]
    assert len(markers.list_sent(RUN)) == 1
    assert markers.list_sent("2026-11-10") == set()


def test_dashboards_already_sent_by_aoi_type_are_left_out(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent", by_aoi_type=True)
    a_admin = make_subscription("a@x.org", "d1", "BRA.16")
    a_custom = make_subscription("a@x.org", "d2", "8f0c", aoi_type="custom")
    b_admin = make_subscription("b@x.org", "d3", "PER.17")
    markers.mark_sent(RUN, "a@x.org", ["admin"], {"id": "1"})
    markers.mark_sent("2026-10-27", "b@x.org", ["admin"], {"id": "2"})

    assert markers.select_unsent([a_admin, a_custom, b_admin], RUN) == [
        a_custom,
        b_admin,
    ]


def test_mark_sent_records_the_results_for_each_aoi_type(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent", by_aoi_type=True)

    markers.mark_sent(RUN, "a@x.org", ["admin", "custom"], {"id": "1"})

    for aoi_type in ["admin", "custom"]:
        with open(markers.uri(RUN, "a@x.org", aoi_type)) as f:
            assert json.load(f) == {"id": "1"}


def test_runs_over_30_days_old_are_deleted(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent")
    for run_id in ["2026-09-29", "2026-10-06", "2026-10-13"]:
        markers.mark_sent(run_id, "a@x.org", ["admin"], {})

    assert markers.delete_old(date(2026, 11, 5), date.fromisoformat) == 1

    assert markers.list_sent("2026-09-29") == set()
    # Exactly 30 days before is kept.
    assert len(markers.list_sent("2026-10-06")) == 1
    assert len(markers.list_sent("2026-10-13")) == 1


def test_deleting_before_any_markers_deletes_nothing(tmp_path):
    markers = SentMarkers(f"{tmp_path}/sent")
    assert markers.delete_old(date(2026, 11, 5), date.fromisoformat) == 0
