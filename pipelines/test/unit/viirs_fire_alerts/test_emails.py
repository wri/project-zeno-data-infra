import re
from datetime import date, datetime, timezone
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq
import pytest
from pipelines.aois.stages import write_geoparquet
from pipelines.test.unit.conftest import custom_aoi_rows
from pipelines.viirs_fire_alerts import emails
from pipelines.zeno_api import Subscription
from shapely.geometry import box


def _subscription(email, dashboard_id, aoi_id, aoi_type="admin", dataset="viirs"):
    return Subscription(
        subscription_id=f"sub-{dashboard_id}",
        dashboard_id=dashboard_id,
        user_id=f"user-{email}",
        user_email=email,
        aoi_type=aoi_type,
        aoi_id=aoi_id,
        dataset=dataset,
    )


def _detections(rows):
    """Detections from (longitude, latitude, acq_date, acq_time, confidence)."""
    return pd.DataFrame(
        [
            {
                "latitude": lat,
                "longitude": lon,
                "acq_date": date.fromisoformat(day),
                "acq_time": time,
                "confidence": confidence,
            }
            for lon, lat, day, time, confidence in rows
        ],
        columns=emails.DETECTION_COLUMNS,
    )


def test_email_subscriptions_keeps_viirs_on_covered_aoi_types():
    viirs_admin = _subscription("a@x.org", "d1", "BRA.16_1")
    viirs_custom = _subscription("a@x.org", "d2", "8f0c", aoi_type="custom")
    integrated = _subscription("a@x.org", "d3", "BRA.16", dataset="integrated_alerts")
    unknown_type = _subscription("a@x.org", "d4", "x", aoi_type="river_basin")

    handled, skipped = emails.email_subscriptions(
        [viirs_admin, viirs_custom, integrated, unknown_type]
    )

    assert [(s.dashboard_id, s.aoi_id) for s in handled] == [
        ("d1", "BRA.16"),
        ("d2", "8f0c"),
    ]
    assert skipped == [integrated, unknown_type]


@pytest.mark.parametrize(
    "aoi_type", ["protected_area", "key_biodiversity_area", "indigenous_land"]
)
def test_email_subscriptions_keeps_protected_key_biodiversity_and_indigenous_areas(
    aoi_type,
):
    subscription = _subscription("a@x.org", "d1", "555", aoi_type=aoi_type)

    assert emails.email_subscriptions([subscription]) == ([subscription], [])


def test_new_detections_are_those_not_yet_emailed():
    emailed = _detections([(1, 1, "2026-12-06", "0130", "h")])
    recent = _detections(
        [(1, 1, "2026-12-06", "0130", "h"), (1, 1, "2026-12-06", "1300", "n")]
    )

    new = emails.new_detections(recent, emailed)

    assert new.to_dict("records") == recent.iloc[[1]].to_dict("records")


def test_emailed_keys_round_trip_and_drop_days_before_start(email_state):
    detections = _detections(
        [(1, 1, "2026-11-29", "0130", "h"), (1, 1, "2026-12-06", "1300", "n")]
    )
    assert emails.read_emailed_detections() is None

    emails.write_emailed_detections(detections, date(2026, 11, 30))

    emailed = emails.read_emailed_detections()
    assert list(emailed.columns) == ["latitude", "longitude", "acq_date", "acq_time"]
    assert emailed["acq_date"].tolist() == [date(2026, 12, 6)]


def test_pending_batch_round_trips_until_deleted(email_state):
    detections = _detections([(1, 1, "2026-12-06", "0130", "h")])
    counts = _admin_counts([("BRA.14", "2026-12-06", "high", 3)])
    assert emails.read_pending_batch() is None

    emails.write_pending_batch(
        emails.Batch("20261207T060512Z", detections, counts, counts.iloc[:0])
    )
    batch_id, pending, pending_counts = emails.read_pending_batch()

    assert batch_id == "20261207T060512Z"
    pd.testing.assert_frame_equal(pending, detections)
    pd.testing.assert_frame_equal(pending_counts, counts)
    emails.delete_pending_batch(batch_id)
    assert emails.read_pending_batch() is None


def _admin_counts(rows):
    """Admin counts from (aoi_id, alert_date, alert_confidence, alert_count)."""
    return pd.DataFrame(
        [
            {
                "aoi_id": aoi_id,
                "alert_date": date.fromisoformat(day),
                "alert_confidence": confidence,
                "alert_count": count,
            }
            for aoi_id, day, confidence, count in rows
        ],
        columns=emails.ADMIN_COUNT_COLUMNS,
    )


def test_gadm_areas_at_levels_0_to_2_are_counted_from_admin_counts():
    assert emails.is_counted_admin_area("BRA")
    assert emails.is_counted_admin_area("BRA.14.3")
    assert not emails.is_counted_admin_area("BRA.14.3.2")


def test_read_admin_counts_keeps_high_and_nominal_from_start_to_last_day(tmp_path):
    uri = str(tmp_path / "counts.parquet")
    _admin_counts(
        [
            ("BRA.14", "2026-11-29", "high", 1),
            ("BRA.14", "2026-12-06", "high", 2),
            ("BRA.14", "2026-12-06", "nominal", 3),
            ("BRA.14", "2026-12-06", "low", 4),
            ("BRA.14", "2026-12-07", "high", 5),
        ]
    ).astype({"alert_confidence": "category"}).to_parquet(uri)

    counts = emails.read_admin_counts(uri, date(2026, 11, 30), date(2026, 12, 6))

    pd.testing.assert_frame_equal(
        counts,
        _admin_counts(
            [
                ("BRA.14", "2026-12-06", "high", 2),
                ("BRA.14", "2026-12-06", "nominal", 3),
            ]
        ),
    )


def test_new_admin_counts_are_current_minus_emailed():
    current = _admin_counts(
        [
            ("BRA.14", "2026-12-06", "high", 5),
            ("BRA.14", "2026-12-06", "nominal", 3),
            ("BRA.14", "2026-12-07", "nominal", 2),
            ("BRA", "2026-12-06", "high", 5),
        ]
    )
    emailed = _admin_counts(
        [
            ("BRA.14", "2026-12-06", "high", 4),
            ("BRA.14", "2026-12-06", "nominal", 3),
            ("BRA", "2026-12-06", "high", 5),
        ]
    )

    new = emails.new_admin_counts(current, emailed)

    pd.testing.assert_frame_equal(
        new,
        _admin_counts(
            [
                ("BRA.14", "2026-12-06", "high", 1),
                ("BRA.14", "2026-12-07", "nominal", 2),
            ]
        ),
    )


def test_emailed_admin_counts_round_trip_from_start(email_state):
    assert emails.read_emailed_admin_counts() is None
    counts = _admin_counts(
        [
            ("BRA.14", "2026-11-29", "high", 1),
            ("BRA.14", "2026-12-06", "high", 2),
        ]
    )

    emails.write_emailed_admin_counts(counts, date(2026, 11, 30))

    pd.testing.assert_frame_equal(
        emails.read_emailed_admin_counts(), counts.iloc[1:].reset_index(drop=True)
    )


def test_summarize_admin_counts_by_area():
    counts = _admin_counts(
        [
            ("BRA.14", "2026-12-05", "high", 1),
            ("BRA.14", "2026-12-06", "nominal", 2),
            ("BRA.14", "2026-12-07", "nominal", 3),
            ("PER.1", "2026-12-07", "high", 4),
        ]
    )

    summary = emails.summarize_admin_counts(counts).set_index("aoi_id")

    assert summary.loc["BRA.14"].tolist() == [
        1,
        5,
        date(2026, 12, 5),
        date(2026, 12, 7),
    ]
    assert summary.loc["PER.1"].tolist() == [4, 0, date(2026, 12, 7), date(2026, 12, 7)]


def test_new_batch_id_is_the_utc_time():
    now = datetime(2026, 12, 7, 6, 5, 12, 345678, tzinfo=timezone.utc)
    assert emails.new_batch_id(now) == "20261207T060512.345678Z"
    assert emails.batch_date("20261207T060512.345678Z") == date(2026, 12, 7)


def test_batches_made_within_a_second_have_different_ids():
    first = datetime(2026, 12, 7, 6, 5, 12, 1, tzinfo=timezone.utc)
    second = datetime(2026, 12, 7, 6, 5, 12, 2, tzinfo=timezone.utc)
    assert emails.new_batch_id(first) != emails.new_batch_id(second)


def test_sent_markers_of_batches_over_30_days_old_are_deleted(email_state):
    emails.SENT_MARKERS.mark_sent("20261101T060000Z", "a@x.org", ["admin"], {})
    emails.SENT_MARKERS.mark_sent("20261201T060000Z", "a@x.org", ["admin"], {})

    assert emails.delete_old_sent_markers(date(2026, 12, 7)) == 1

    assert emails.SENT_MARKERS.list_sent("20261101T060000Z") == set()
    assert len(emails.SENT_MARKERS.list_sent("20261201T060000Z")) == 1


def test_count_detections_by_aoi_and_confidence():
    aois = gpd.GeoDataFrame(
        {"aoi_id": ["west", "east"]},
        geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)],
        crs="EPSG:4326",
    )
    detections = _detections(
        [
            (1, 1, "2026-12-06", "0130", "h"),
            (2, 2, "2026-12-06", "1300", "n"),
            (3, 3, "2026-12-05", "2200", "n"),
            (15, 5, "2026-12-06", "0400", "h"),
            (50, 50, "2026-12-06", "0400", "h"),  # in no AOI
        ]
    )

    counts = emails.count_detections(detections, aois).set_index("aoi_id")

    assert counts.loc["west", ["high", "nominal"]].tolist() == [1, 2]
    assert counts.loc["west", "first_date"] == date(2026, 12, 5)
    assert counts.loc["west", "last_date"] == date(2026, 12, 6)
    assert counts.loc["east", ["high", "nominal"]].tolist() == [1, 0]


def test_count_detections_without_detections_in_any_aoi_is_empty():
    aois = gpd.GeoDataFrame(
        {"aoi_id": ["west"]}, geometry=[box(0, 0, 10, 10)], crs="EPSG:4326"
    )
    detections = _detections([(50, 50, "2026-12-06", "0400", "h")])

    assert emails.count_detections(detections, aois).empty
    assert emails.count_detections(detections.iloc[:0], aois).empty


def _aois(ids):
    """AOIs spread west to east, so a spatial sort keeps this order."""
    return gpd.GeoDataFrame(
        {"aoi_id": ids},
        geometry=[box(10 * i, 0, 10 * i + 1, 1) for i in range(len(ids))],
        crs="EPSG:4326",
    )


def _read_row_groups_recorder(monkeypatch):
    read = []
    original = pq.ParquetFile.read_row_groups

    def read_row_groups(self, row_groups, *args, **kwargs):
        read.append(list(row_groups))
        return original(self, row_groups, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "read_row_groups", read_row_groups)
    return read


def test_geoparquet_geometries_are_read_by_the_row_group_index(tmp_path, monkeypatch):
    uri = str(tmp_path / "aois.parquet")
    # Ids out of order, written as the AOI pipeline does: sorted spatially,
    # with an index of each id's row group.
    write_geoparquet(
        _aois(["c", "a", "d", "b", "e"]),
        uri,
        str(tmp_path / emails.ROW_GROUP_INDEX_NAME),
        row_group_bytes=200,
    )
    assert pq.ParquetFile(uri).num_row_groups > 2
    read_row_groups = _read_row_groups_recorder(monkeypatch)

    read = emails._read_geoparquet_geometries(uri, ["a", "missing"])

    assert list(read.columns) == ["aoi_id", "geometry"]
    assert read.crs == "EPSG:4326"
    assert dict(zip(read.aoi_id, read.geometry)) == {"a": box(10, 0, 11, 1)}
    (row_groups,) = read_row_groups
    assert len(row_groups) == 1


def test_geoparquet_geometries_without_an_index_use_id_statistics(
    tmp_path, monkeypatch
):
    uri = str(tmp_path / "aois.parquet")
    # Sorted by id, like the GADM AOIs, with two rows per row group.
    _aois(["a", "b", "c", "d", "e"]).to_parquet(uri, row_group_size=2)
    read_row_groups = _read_row_groups_recorder(monkeypatch)

    read = emails._read_geoparquet_geometries(uri, ["c", "e"])

    assert dict(zip(read.aoi_id, read.geometry)) == {
        "c": box(20, 0, 21, 1),
        "e": box(40, 0, 41, 1),
    }
    assert read_row_groups == [[1, 2]]


def test_geoparquet_geometries_of_no_matching_ids_are_empty(tmp_path):
    uri = str(tmp_path / "aois.parquet")
    _aois(["a"]).to_parquet(uri)

    read = emails._read_geoparquet_geometries(uri, ["missing"])

    assert read.empty


def test_custom_aoi_geometries_are_read_from_the_saved_table(custom_aoi_table):
    custom_aoi_table.append(
        custom_aoi_rows({"a1": box(0, 0, 1, 1), "b2": box(5, 5, 6, 6)})
    )

    aois = emails.read_custom_aoi_geometries(["a1"])

    assert aois["aoi_id"].tolist() == ["a1"]
    assert aois.geometry[0].equals(box(0, 0, 1, 1))


def _counts(rows):
    """Counts from (aoi_id, high, nominal)."""
    return pd.DataFrame(
        [
            {
                "aoi_id": aoi_id,
                "high": high,
                "nominal": nominal,
                "first_date": date(2026, 11, 14),
                "last_date": date(2026, 11, 15),
            }
            for aoi_id, high, nominal in rows
        ],
        columns=emails.COUNT_COLUMNS,
    )


def test_build_emails_matches_sample_email():
    subscriptions = [
        _subscription("a@x.org", "d1", "IDN.26"),
        _subscription("a@x.org", "d2", "BRA.14"),
        _subscription("a@x.org", "d3", "8f0c", aoi_type="custom"),
    ]
    counts = {
        "admin": _counts([("IDN.26", 38, 96), ("BRA.14", 22, 61)]),
        "custom": _counts([("8f0c", 12, 14)]),
    }
    names = {
        "admin": {"IDN.26": "Riau, Indonesia", "BRA.14": "Pará, Brazil"},
        "custom": {"8f0c": "Chaco, Paraguay"},
    }

    built = emails.build_emails(subscriptions, counts, names)

    assert built == {
        "a@x.org": {
            "detection_count": 243,
            "total_detections": "243",
            "dashboard_count": 3,
            "more_dashboard_count": 0,
            "detection_dates": "14 – 15 Nov 2026",
            "dashboards_url": "https://horizon.globalnaturewatch.org/dashboards",
            "manage_url": emails.MANAGE_URL,
            "dashboards": [
                {
                    "dashboard_id": dashboard_id,
                    "name": name,
                    "url": f"https://horizon.globalnaturewatch.org/dashboards/"
                    f"{dashboard_id}",
                    "total": total,
                    "high": high,
                    "nominal": nominal,
                }
                for dashboard_id, name, total, high, nominal in [
                    ("d1", "Riau, Indonesia", "134", "38", "96"),
                    ("d2", "Pará, Brazil", "83", "22", "61"),
                    ("d3", "Chaco, Paraguay", "26", "12", "14"),
                ]
            ],
        }
    }


def test_build_emails_leaves_out_dashboards_and_subscribers_without_detections():
    subscriptions = [
        _subscription("a@x.org", "d1", "IDN.26"),
        _subscription("a@x.org", "d2", "BRA.14"),
        _subscription("b@x.org", "d3", "BRA.14"),
    ]
    counts = {"admin": _counts([("IDN.26", 1, 0), ("BRA.14", 0, 0)])}

    built = emails.build_emails(subscriptions, counts, {})

    assert list(built) == ["a@x.org"]
    assert [d["name"] for d in built["a@x.org"]["dashboards"]] == ["IDN.26"]


def test_build_emails_shows_top_dashboards_and_counts_the_rest():
    ids = [f"BRA.{i}" for i in range(1, emails.MAX_DASHBOARDS + 3)]
    subscriptions = [
        _subscription("a@x.org", f"d{i}", aoi_id) for i, aoi_id in enumerate(ids)
    ]
    counts = {"admin": _counts([(aoi_id, 1000 + i, 0) for i, aoi_id in enumerate(ids)])}

    email = emails.build_emails(subscriptions, counts, {})["a@x.org"]

    assert email["dashboard_count"] == len(ids)
    assert email["more_dashboard_count"] == 2
    assert email["dashboards"][0]["total"] == f"{1000 + len(ids) - 1:,}"
    assert len(email["dashboards"]) == emails.MAX_DASHBOARDS


TEMPLATE_PATH = Path(emails.__file__).parent / "templates" / "gnw_viirs_alerts.html"
# A link the template only shows when it's given, which it isn't yet.
OPTIONAL_TEMPLATE_FIELDS = {"download_url"}
TEMPLATE_KEYWORDS = {"if", "else", "end", "each", "or", "and", "not", "loop_var"}


def _template_fields():
    """The top-level and per-dashboard (loop_var.*) fields the template uses."""
    template = TEMPLATE_PATH.read_text()
    fields, dashboard_fields = set(), set()
    for expression in re.findall(r"\{\{\{?([^}]*)\}?\}\}", template):
        for name in re.findall(r"[A-Za-z_][\w.]*", expression):
            if name.startswith("loop_var."):
                dashboard_fields.add(name.removeprefix("loop_var."))
            elif name not in TEMPLATE_KEYWORDS:
                fields.add(name)
    return fields, dashboard_fields


def test_build_emails_gives_every_field_the_template_uses():
    # SparkPost accepts a send whose data lacks a field the template uses, then
    # silently never sends it. So the template and build_emails must stay in sync.
    subscriptions = [_subscription("a@x.org", "d1", "IDN.26")]
    email = emails.build_emails(
        subscriptions, {"admin": _counts([("IDN.26", 1, 2)])}, {}
    )["a@x.org"]

    fields, dashboard_fields = _template_fields()

    assert fields - OPTIONAL_TEMPLATE_FIELDS <= set(email)
    assert dashboard_fields <= set(email["dashboards"][0])


def test_read_last_complete_day_is_the_latest_counts_version(tmp_path):
    latest = tmp_path / "latest"
    assert emails.read_last_complete_day(str(latest)) is None
    latest.write_text("v20261214")
    assert emails.read_last_complete_day(str(latest)) == date(2026, 12, 14)
