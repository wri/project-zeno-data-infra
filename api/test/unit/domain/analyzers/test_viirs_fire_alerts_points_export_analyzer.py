"""Analyzer for the VIIRS fire alerts points export.

Detections come from an in-memory fake filtered as the Iceberg scan filters
them, the area from a fake geometry repository, and files land in an
in-memory store, so nothing touches AWS.
"""

import io
import zipfile
from datetime import date
from typing import List, Tuple

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Polygon

from app.domain.analyzers import viirs_fire_alerts_points_export_analyzer
from app.domain.analyzers.viirs_fire_alerts_points_export_analyzer import (
    ViirsFireAlertsPointsExportAnalyzer,
    months_newest_first,
)
from app.domain.models.analysis import Analysis
from app.domain.repositories.fire_alert_points_repository import (
    EXPORT_DETAIL_COLUMNS,
    FireAlertPointsRepository,
)
from app.infrastructure.export.alert_points_files import ALERT_POINTS_FILE_TYPES
from app.models.land_change.viirs_fire_alerts import ViirsFireAlertsPointsExportIn
from app.use_cases.viirs_fire_alerts.alert_date_range import AlertDateRange

VERSION = "v20261208"
# The days the counts hold: the served window.
DATE_RANGE = AlertDateRange(first="2025-12-09", latest="2026-12-08")
# A triangle under the diagonal of the unit square: (0.2, 0.8) is inside its
# bounding box but outside it.
AREA = Polygon([(0, 0), (1, 0), (1, 1)])


def detection(lon, lat, day, time="1200", confidence="high", frp=1.5):
    return {
        "lat": lat,
        "lon": lon,
        "alert_date": day,
        "alert_time": time,
        "alert_confidence": confidence,
        "frp": frp,
        "bright_ti4": 330.0,
        "bright_ti5": 290.0,
    }


class InMemoryAlertDetails(FireAlertPointsRepository):
    """Detections held in memory, filtered as the Iceberg scan filters them.
    Notes each read's dates."""

    def __init__(self, rows):
        self.alerts = pd.DataFrame(rows, columns=EXPORT_DETAIL_COLUMNS)
        self.alerts["alert_confidence"] = self.alerts["alert_confidence"].astype(
            "category"
        )
        self.reads: List[Tuple[date, date]] = []

    def read_alert_points(self, boxes, start_date, end_date, confidences):
        raise NotImplementedError

    def read_alert_point_details(self, box, start_date, end_date, confidences):
        self.reads.append((start_date, end_date))
        west, south, east, north = box
        alerts = self.alerts
        return alerts[
            alerts.lon.between(west, east)
            & alerts.lat.between(south, north)
            & alerts.alert_date.between(start_date, end_date)
            & alerts.alert_confidence.isin(confidences)
        ].reset_index(drop=True)


class FakeGeometryRepository:
    async def load(self, aoi):
        return [AREA] * len(aoi.ids), [AREA.area] * len(aoi.ids)


class InMemoryFileStore:
    def __init__(self):
        self.files = {}

    async def write_file(self, key, path, content_type):
        self.files[key] = (path.read_bytes(), content_type)


async def export(rows, **request):
    points = InMemoryAlertDetails(rows)
    file_store = InMemoryFileStore()
    analyzer = ViirsFireAlertsPointsExportAnalyzer(
        points_repository=points,
        file_store=file_store,
        geometry_repository=FakeGeometryRepository(),
        file_types=ALERT_POINTS_FILE_TYPES,
        version=VERSION,
        date_range=DATE_RANGE,
        input_uris={"admin_results_table_uri": "counts.parquet"},
        otf_timeout_seconds=60,
    )
    analytics_in = ViirsFireAlertsPointsExportIn(
        **{"aoi": {"type": "admin", "ids": ["BRA.14"]}, "format": "csv", **request}
    )
    analysis = Analysis(metadata=analytics_in.model_dump(), result=None, status=None)
    await analyzer.analyze(analysis)
    content, content_type = file_store.files[analysis.result["file_key"]]
    return analysis, content, content_type, points


def read_csv(content) -> pd.DataFrame:
    return pd.read_csv(io.BytesIO(content), dtype={"alert_time": str})


ROWS = [
    detection(0.5, 0.2, date(2026, 8, 10), time="0130"),
    detection(0.6, 0.2, date(2026, 9, 2), time="1340", confidence="nominal"),
    detection(0.7, 0.2, date(2026, 9, 2), time="0215", confidence="low"),
    detection(0.2, 0.8, date(2026, 9, 1)),  # in the box, outside the area
    detection(1.5, 0.5, date(2026, 9, 1)),  # outside the box
]


@pytest.mark.asyncio
async def test_csv_has_the_detections_inside_the_area_newest_first():
    analysis, content, content_type, _ = await export(ROWS)

    csv = read_csv(content)
    assert list(csv.columns) == EXPORT_DETAIL_COLUMNS
    assert list(zip(csv.alert_date, csv.alert_time, csv.alert_confidence)) == [
        ("2026-09-02", "1340", "nominal"),
        ("2026-09-02", "0215", "low"),
        ("2026-08-10", "0130", "high"),
    ]
    assert list(csv.lon) == [0.6, 0.7, 0.5]
    assert list(csv.frp) == [1.5] * 3
    assert content_type == "text/csv"
    assert analysis.result["format"] == "csv"
    assert analysis.result["point_count"] == 3
    assert analysis.result["filename"] == (
        "viirs_fire_alerts_BRA.14_2025-12-09_2026-12-08.csv"
    )
    assert analysis.result["file_key"].startswith(
        f"viirs_fire_alerts_points_export/{VERSION}/"
    )
    assert analysis.metadata["truncated"] == {"BRA.14": False}
    assert analysis.metadata["alerts"] == {
        "version": VERSION,
        "latest_alert_date": "2026-12-08",
        "stored_start_date": "2025-12-09",
        "stored_end_date": "2026-12-08",
        "start_date": "2025-12-09",
        "end_date": "2026-12-08",
    }


@pytest.mark.asyncio
async def test_only_the_requested_confidences_are_written():
    _, content, _, _ = await export(ROWS, alert_confidence=["high", "nominal"])

    assert list(read_csv(content).alert_confidence) == ["nominal", "high"]


@pytest.mark.asyncio
async def test_dates_are_clipped_to_the_days_the_counts_hold():
    rows = [
        detection(0.5, 0.2, date(2025, 12, 8)),  # before the counts begin
        detection(0.5, 0.2, date(2025, 12, 9)),
        detection(0.5, 0.2, date(2026, 12, 8)),
        detection(0.5, 0.2, date(2026, 12, 9)),  # the incomplete newest day
    ]

    analysis, content, _, _ = await export(
        rows, start_date="2025-01-01", end_date="2027-01-01"
    )

    assert list(read_csv(content).alert_date) == ["2026-12-08", "2025-12-09"]
    assert analysis.metadata["alerts"]["start_date"] == "2025-12-09"
    assert analysis.metadata["alerts"]["end_date"] == "2026-12-08"


@pytest.mark.asyncio
async def test_detections_are_read_a_month_at_a_time_newest_first():
    _, _, _, points = await export(ROWS, start_date="2026-08-20", end_date="2026-10-05")

    assert points.reads == [
        (date(2026, 10, 1), date(2026, 10, 5)),
        (date(2026, 9, 1), date(2026, 9, 30)),
        (date(2026, 8, 20), date(2026, 8, 31)),
    ]


@pytest.mark.asyncio
async def test_export_is_cut_at_the_cap_keeping_the_newest(monkeypatch):
    monkeypatch.setattr(
        viirs_fire_alerts_points_export_analyzer, "POINTS_EXPORT_MAX_POINTS", 2
    )

    analysis, content, _, points = await export(ROWS)

    assert list(read_csv(content).alert_time) == ["1340", "0215"]
    assert analysis.result["point_count"] == 2
    assert analysis.metadata["truncated"] == {"BRA.14": True}
    # September filled the file, so it stopped at August, the month that held
    # more than would fit, without reading the months before it.
    assert points.reads[-1] == (date(2026, 8, 1), date(2026, 8, 31))


@pytest.mark.asyncio
async def test_export_of_exactly_the_cap_is_not_truncated(monkeypatch):
    monkeypatch.setattr(
        viirs_fire_alerts_points_export_analyzer, "POINTS_EXPORT_MAX_POINTS", 3
    )

    analysis, content, _, _ = await export(ROWS)

    assert len(read_csv(content)) == 3
    assert analysis.metadata["truncated"] == {"BRA.14": False}


@pytest.mark.asyncio
async def test_shapefile_zip_holds_a_point_layer_with_short_column_names():
    analysis, content, content_type, _ = await export(ROWS, format="shp")

    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        names = archive.namelist()
    layer = gpd.read_file(io.BytesIO(content))
    assert content_type == "application/zip"
    assert analysis.result["filename"].endswith(".zip")
    assert {name.rsplit(".", 1)[1] for name in names} >= {"shp", "shx", "dbf", "prj"}
    assert list(layer.columns) == [
        "lat",
        "lon",
        "alert_date",
        "alert_time",
        "confidence",
        "frp",
        "bright_ti4",
        "bright_ti5",
        "geometry",
    ]
    assert layer.crs.to_epsg() == 4326
    assert list(layer.geometry.x) == pytest.approx([0.6, 0.7, 0.5])
    assert list(layer.alert_time) == ["1340", "0215", "0130"]
    assert list(layer.confidence) == ["nominal", "low", "high"]


@pytest.mark.asyncio
@pytest.mark.parametrize("export_format", ["csv", "shp"])
async def test_dates_outside_the_served_days_write_an_empty_file(export_format):
    analysis, content, _, points = await export(
        ROWS, format=export_format, start_date="2024-01-01", end_date="2024-12-31"
    )

    assert analysis.result["point_count"] == 0
    assert analysis.result["filename"].startswith("viirs_fire_alerts_BRA.14_none_")
    assert analysis.metadata["alerts"]["start_date"] is None
    assert points.reads == []
    assert len(content) > 0


@pytest.mark.asyncio
async def test_an_area_without_detections_writes_a_csv_with_only_the_header():
    analysis, content, _, _ = await export([])

    assert analysis.result["point_count"] == 0
    assert list(read_csv(content).columns) == EXPORT_DETAIL_COLUMNS


@pytest.mark.asyncio
async def test_saved_custom_area_export_is_named_for_its_id():
    aoi_id = "0b6c1f8e-3d2a-4c55-9a8e-2f4d6b7c9e10"

    analysis, _, _, _ = await export(ROWS, aoi={"type": "custom_aoi", "ids": [aoi_id]})

    assert analysis.result["filename"].startswith(f"viirs_fire_alerts_{aoi_id}_")


def test_months_newest_first_splits_at_month_starts():
    assert list(months_newest_first(date(2025, 12, 9), date(2026, 2, 3))) == [
        (date(2026, 2, 1), date(2026, 2, 3)),
        (date(2026, 1, 1), date(2026, 1, 31)),
        (date(2025, 12, 9), date(2025, 12, 31)),
    ]
    assert list(months_newest_first(date(2026, 2, 5), date(2026, 2, 5))) == [
        (date(2026, 2, 5), date(2026, 2, 5))
    ]
    assert list(months_newest_first(date(2026, 2, 6), date(2026, 2, 5))) == []
