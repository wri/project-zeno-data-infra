"""Analyzer for VIIRS fire alert counts: admin areas from the precomputed
counts (PZB-1633), custom areas counted on the fly from alert points (PZB-1634).

Each test writes a tiny counts parquet in the layout the pipeline writes
(pipelines/viirs_fire_alerts/admin_counts.py) and queries it with real DuckDB,
so nothing touches AWS. Alert points and custom area geometries come from
in-memory fakes.
"""

from datetime import date
from typing import Dict, Sequence

import geopandas as gpd
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely.geometry import Polygon, box
from shapely.geometry.base import BaseGeometry

from app.domain.analyzers.viirs_fire_alerts_analyzer import ViirsFireAlertsAnalyzer
from app.domain.models.analysis import Analysis
from app.domain.repositories.aoi_geometry_repository import (
    AoiGeometryRepository,
    Bounds,
)
from app.domain.repositories.fire_alert_points_repository import (
    FireAlertPointsRepository,
)
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.models.land_change.viirs_fire_alerts import ViirsFireAlertsAnalyticsIn

# The output columns are a contract other repos will mirror (see the ticket).
RESULT_COLUMNS = ["aoi_id", "aoi_type", "alert_date", "alert_confidence", "alert_count"]


# The column types the pipeline writes. Given explicitly so an empty table
# keeps them; pandas can't infer types from no rows.
COUNTS_SCHEMA = pa.schema(
    [
        ("aoi_id", pa.string()),
        ("aoi_type", pa.string()),
        ("alert_date", pa.date32()),
        ("alert_confidence", pa.dictionary(pa.int8(), pa.string())),
        ("alert_count", pa.int64()),
    ]
)


def write_counts_table(path, rows):
    """Write rows of (aoi_id, alert_date, alert_confidence, alert_count) as the
    pipeline would, with aoi_type always admin."""
    df = pd.DataFrame(
        rows, columns=["aoi_id", "alert_date", "alert_confidence", "alert_count"]
    )
    df.insert(1, "aoi_type", "admin")
    table = pa.Table.from_pandas(df, schema=COUNTS_SCHEMA, preserve_index=False)
    pq.write_table(table, path)
    return path


class InMemoryAlertPoints(FireAlertPointsRepository):
    """Alert points held in memory, filtered as the Iceberg scan filters them."""

    def __init__(self, rows):
        longitudes, latitudes, dates, confidences = zip(*rows) if rows else ([],) * 4
        self.alerts = gpd.GeoDataFrame(
            {"alert_date": list(dates), "alert_confidence": list(confidences)},
            geometry=gpd.points_from_xy(longitudes, latitudes),
            crs=4326,
        )

    def read_alert_points(
        self,
        boxes: Sequence[Bounds],
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> gpd.GeoDataFrame:
        alerts = self.alerts
        in_any_box = pd.Series(False, index=alerts.index)
        for west, south, east, north in boxes:
            in_any_box |= alerts.geometry.x.between(
                west, east
            ) & alerts.geometry.y.between(south, north)
        return alerts[
            in_any_box
            & alerts.alert_date.between(start_date, end_date)
            & alerts.alert_confidence.isin(confidences)
        ].reset_index(drop=True)

    def read_alert_point_details(self, box, start_date, end_date, confidences):
        # Only the points export reads these; its tests have their own fake.
        raise NotImplementedError


class InMemoryGeometries(AoiGeometryRepository):
    """Saved custom area geometries by id."""

    def __init__(self, geometries: Dict[str, BaseGeometry]):
        self.geometries = geometries

    async def load(self, aoi):
        geometries = [self.geometries[aoi_id] for aoi_id in aoi.ids]
        return geometries, [geometry.area for geometry in geometries]


def make_analyzer(table_path, points=(), geometries=None) -> ViirsFireAlertsAnalyzer:
    # Analyzer.thumbprint() needs input_uris.
    return ViirsFireAlertsAnalyzer(
        counts_table=DuckDbPrecalcQueryService(table_uri=str(table_path)),
        alert_points=InMemoryAlertPoints(points),
        aoi_geometry_repository=InMemoryGeometries(geometries or {}),
        input_uris={"admin_results_table_uri": str(table_path)},
        otf_timeout_seconds=60,
    )


def make_analysis(
    ids=("BRA.14",), start_date="2026-08-01", end_date="2026-08-31", **options
) -> Analysis:
    metadata = ViirsFireAlertsAnalyticsIn(
        aoi={"type": "admin", "ids": list(ids)},
        start_date=start_date,
        end_date=end_date,
        **options,
    ).model_dump()
    return Analysis(result=None, metadata=metadata, status="pending")


async def analyze(table_path, analysis: Analysis) -> pd.DataFrame:
    await make_analyzer(table_path).analyze(analysis)
    return pd.DataFrame(analysis.result)


def expected(rows) -> pd.DataFrame:
    """Rows of (aoi_id, alert_date, alert_confidence, alert_count), all admin."""
    df = pd.DataFrame(
        rows, columns=["aoi_id", "alert_date", "alert_confidence", "alert_count"]
    )
    df.insert(1, "aoi_type", "admin")
    return df


def assert_result(actual: pd.DataFrame, rows) -> None:
    # Row order matters (clients read it as a series), column order doesn't.
    pd.testing.assert_frame_equal(
        actual.reset_index(drop=True),
        expected(rows),
        check_like=True,
        check_dtype=False,
    )


class TestViirsFireAlertsAnalyzer:
    # 1. Degenerate case: nothing in the table, nothing out, but the columns
    # are still there for the client to read.
    @pytest.mark.asyncio
    async def test_no_alerts_gives_empty_columns(self, tmp_path):
        table = write_counts_table(tmp_path / "counts.parquet", [])
        analysis = make_analysis()

        await make_analyzer(table).analyze(analysis)

        assert analysis.result == {column: [] for column in RESULT_COLUMNS}
        assert analysis.metadata["first_alert_date"] is None
        assert analysis.metadata["latest_alert_date"] is None

    # 2. One row in, the same row out, with the date as YYYY-MM-DD.
    @pytest.mark.asyncio
    async def test_returns_a_matching_row(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [("BRA.14", date(2026, 8, 10), "high", 3)],
        )

        result = await analyze(table, make_analysis())

        assert_result(result, [("BRA.14", "2026-08-10", "high", 3)])

    # 3. Rows for other areas are left out, including a child of the area:
    # the table already holds BRA.14's own total, so don't add BRA.14.3 to it.
    @pytest.mark.asyncio
    async def test_leaves_out_other_areas(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA.14", date(2026, 8, 10), "high", 3),
                ("BRA.14.3", date(2026, 8, 10), "high", 2),  # child area
                ("BRA.15", date(2026, 8, 10), "high", 7),  # sibling area
            ],
        )

        result = await analyze(table, make_analysis(ids=["BRA.14"]))

        assert_result(result, [("BRA.14", "2026-08-10", "high", 3)])

    # 4. The window includes both ends and nothing outside them.
    @pytest.mark.asyncio
    async def test_keeps_only_dates_in_the_window(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA.14", date(2026, 7, 31), "high", 99),  # day before
                ("BRA.14", date(2026, 8, 1), "high", 1),  # first day
                ("BRA.14", date(2026, 8, 31), "high", 2),  # last day
                ("BRA.14", date(2026, 9, 1), "high", 99),  # day after
            ],
        )

        result = await analyze(
            table, make_analysis(start_date="2026-08-01", end_date="2026-08-31")
        )

        assert_result(
            result,
            [
                ("BRA.14", "2026-08-01", "high", 1),
                ("BRA.14", "2026-08-31", "high", 2),
            ],
        )

    # 5. AC: "Given a request without confidence ... high-confidence only."
    @pytest.mark.asyncio
    async def test_counts_high_confidence_only_by_default(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA.14", date(2026, 8, 10), "high", 3),
                ("BRA.14", date(2026, 8, 10), "nominal", 5),
                ("BRA.14", date(2026, 8, 10), "low", 8),
            ],
        )

        result = await analyze(table, make_analysis())

        assert_result(result, [("BRA.14", "2026-08-10", "high", 3)])

    # 6. AC: "confidence set to one or more of low, nominal and high ... one
    # row per day per level."
    @pytest.mark.asyncio
    async def test_counts_the_chosen_confidence_levels(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA.14", date(2026, 8, 10), "high", 3),
                ("BRA.14", date(2026, 8, 10), "nominal", 5),
                ("BRA.14", date(2026, 8, 10), "low", 8),
                ("BRA.14", date(2026, 8, 11), "low", 1),
            ],
        )

        result = await analyze(
            table, make_analysis(alert_confidence=["low", "nominal"])
        )

        # Sorted by aoi_id, date, then confidence alphabetically. Is that the
        # order you want, or low < nominal < high? Decide, then fix the test.
        assert_result(
            result,
            [
                ("BRA.14", "2026-08-10", "low", 8),
                ("BRA.14", "2026-08-10", "nominal", 5),
                ("BRA.14", "2026-08-11", "low", 1),
            ],
        )

    # 7. Several areas in one request.
    @pytest.mark.asyncio
    async def test_counts_several_areas(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("IDN", date(2026, 8, 10), "high", 40),
                ("BRA.14", date(2026, 8, 10), "high", 3),
                ("BRA.14", date(2026, 8, 12), "high", 4),
            ],
        )

        result = await analyze(table, make_analysis(ids=["IDN", "BRA.14"]))

        assert_result(
            result,
            [
                ("BRA.14", "2026-08-10", "high", 3),
                ("BRA.14", "2026-08-12", "high", 4),
                ("IDN", "2026-08-10", "high", 40),
            ],
        )

    # 8. AC: "Given an end date after the latest data ... the result stops at
    # the latest alert date and states that date."
    # The latest date comes from the table's footer stats, like integrated
    # alerts' latest date.
    @pytest.mark.asyncio
    async def test_states_the_latest_alert_date_when_the_window_runs_past_it(
        self, tmp_path
    ):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA.14", date(2026, 8, 10), "high", 3),
                ("BRA.14", date(2026, 8, 20), "high", 1),  # newest in the data
            ],
        )
        analysis = make_analysis(end_date="2026-12-31")

        await make_analyzer(table).analyze(analysis)

        assert analysis.metadata["latest_alert_date"] == "2026-08-20"

    # 9. A window starting before the data isn't an error: the counts begin at
    # the first alert date, and the metadata states it.
    @pytest.mark.asyncio
    async def test_states_the_first_alert_date_when_the_window_starts_before_it(
        self, tmp_path
    ):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA.14", date(2026, 8, 5), "high", 2),  # oldest in the data
                ("BRA.14", date(2026, 8, 10), "high", 3),
            ],
        )
        analysis = make_analysis(start_date="2025-01-01", end_date="2026-08-31")

        await make_analyzer(table).analyze(analysis)

        assert analysis.metadata["first_alert_date"] == "2026-08-05"
        assert analysis.result["alert_count"] == [2, 3]


# The counts table holds admin rows only; custom area tests use it for the
# data's first and latest alert dates, 2026-08-01 to 2026-08-20.
def write_date_range_table(tmp_path):
    return write_counts_table(
        tmp_path / "counts.parquet",
        [
            ("BRA", date(2026, 8, 1), "high", 1),
            ("BRA", date(2026, 8, 20), "high", 1),
        ],
    )


def make_custom_analysis(aoi, **options) -> Analysis:
    metadata = ViirsFireAlertsAnalyticsIn(
        aoi=aoi, start_date="2026-08-01", end_date="2026-08-31", **options
    ).model_dump()
    return Analysis(result=None, metadata=metadata, status="pending")


def saved_areas(*aoi_ids):
    return {"type": "custom_aoi", "ids": list(aoi_ids)}


# A right triangle under the diagonal from (0, 0) to (2, 2): its bounding box
# is the square, so (0.5, 1.5) is in the box but outside the triangle.
TRIANGLE = Polygon([(0, 0), (2, 0), (2, 2)])


class TestViirsFireAlertsAnalyzerCustomAreas:
    @pytest.mark.asyncio
    async def test_custom_area_counts_only_points_inside_the_polygon(self, tmp_path):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[
                (1.5, 0.5, date(2026, 8, 10), "high"),  # inside
                (1.6, 0.4, date(2026, 8, 10), "high"),  # inside
                (0.5, 1.5, date(2026, 8, 10), "high"),  # in the box, outside
            ],
            geometries={"area-1": TRIANGLE},
        )
        analysis = make_custom_analysis(saved_areas("area-1"))

        await analyzer.analyze(analysis)

        assert analysis.result == {
            "aoi_id": ["area-1"],
            "aoi_type": ["custom_aoi"],
            "alert_date": ["2026-08-10"],
            "alert_confidence": ["high"],
            "alert_count": [2],
        }

    # The raw points still hold the partial newest day; the admin counts stop
    # the day before, and custom areas stop with them.
    @pytest.mark.asyncio
    async def test_custom_area_counts_stop_at_the_latest_complete_day(self, tmp_path):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[
                (1.5, 0.5, date(2026, 8, 20), "high"),  # latest complete day
                (1.5, 0.5, date(2026, 8, 21), "high"),  # partial newest day
            ],
            geometries={"area-1": TRIANGLE},
        )
        analysis = make_custom_analysis(saved_areas("area-1"))

        await analyzer.analyze(analysis)

        assert analysis.result["alert_date"] == ["2026-08-20"]
        assert analysis.metadata["latest_alert_date"] == "2026-08-20"

    @pytest.mark.asyncio
    async def test_overlapping_custom_areas_each_count_a_shared_alert(self, tmp_path):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[(1.5, 1.5, date(2026, 8, 10), "high")],
            geometries={"area-1": box(0, 0, 2, 2), "area-2": box(1, 1, 3, 3)},
        )
        analysis = make_custom_analysis(saved_areas("area-2", "area-1"))

        await analyzer.analyze(analysis)

        assert analysis.result["aoi_id"] == ["area-1", "area-2"]
        assert analysis.result["alert_count"] == [1, 1]

    @pytest.mark.asyncio
    async def test_repeated_saved_area_id_counts_each_alert_once(self, tmp_path):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[(1.5, 0.5, date(2026, 8, 10), "high")],
            geometries={"area-1": TRIANGLE},
        )
        analysis = make_custom_analysis(saved_areas("area-1", "area-1"))

        await analyzer.analyze(analysis)

        assert analysis.result["aoi_id"] == ["area-1"]
        assert analysis.result["alert_count"] == [1]

    @pytest.mark.asyncio
    async def test_drawn_area_counts_use_the_feature_ids(self, tmp_path):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[
                (1.5, 0.5, date(2026, 8, 10), "high"),
                (1.5, 0.5, date(2026, 8, 10), "nominal"),  # not asked for
            ],
        )
        analysis = make_custom_analysis(
            {
                "type": "feature_collection",
                "feature_collection": {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {"id": "drawn-1"},
                            "geometry": TRIANGLE.__geo_interface__,
                        }
                    ],
                },
            }
        )

        await analyzer.analyze(analysis)

        assert analysis.result["aoi_id"] == ["drawn-1"]
        assert analysis.result["aoi_type"] == ["feature_collection"]
        assert analysis.result["alert_count"] == [1]

    @pytest.mark.asyncio
    async def test_custom_area_without_alerts_gives_empty_columns(self, tmp_path):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path), geometries={"area-1": TRIANGLE}
        )
        analysis = make_custom_analysis(saved_areas("area-1"))

        await analyzer.analyze(analysis)

        assert analysis.result == {column: [] for column in RESULT_COLUMNS}


@pytest.mark.parametrize(
    "area_type, area_id",
    [
        ("protected_area", "area-1"),
        ("key_biodiversity_area", "area-1"),
        ("indigenous_land", "area-1"),
        ("admin", "BRA.14.3.1"),
    ],
)
class TestViirsFireAlertsAnalyzerAreasWithoutPrecomputedCounts:
    @pytest.mark.asyncio
    async def test_counts_match_the_same_shape_as_a_custom_area(
        self, tmp_path, area_type, area_id
    ):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[
                (1.5, 0.5, date(2026, 8, 10), "high"),  # inside
                (1.6, 0.4, date(2026, 8, 10), "high"),  # inside
                (0.5, 1.5, date(2026, 8, 10), "high"),  # in the box, outside
            ],
            geometries={area_id: TRIANGLE},
        )
        area = make_custom_analysis({"type": area_type, "ids": [area_id]})
        custom = make_custom_analysis(saved_areas(area_id))

        await analyzer.analyze(area)
        await analyzer.analyze(custom)

        assert area.result["alert_count"] == [2]
        assert area.result == {**custom.result, "aoi_type": [area_type]}

    # The raw points still hold the partial newest day, which admin counts
    # leave out.
    @pytest.mark.asyncio
    async def test_counts_stop_at_the_latest_complete_day(
        self, tmp_path, area_type, area_id
    ):
        analyzer = make_analyzer(
            write_date_range_table(tmp_path),
            points=[
                (1.5, 0.5, date(2026, 8, 20), "high"),  # latest complete day
                (1.5, 0.5, date(2026, 8, 21), "high"),  # partial newest day
            ],
            geometries={area_id: TRIANGLE},
        )
        analysis = make_custom_analysis({"type": area_type, "ids": [area_id]})

        await analyzer.analyze(analysis)

        assert analysis.result["alert_date"] == ["2026-08-20"]
        assert analysis.metadata["latest_alert_date"] == "2026-08-20"
