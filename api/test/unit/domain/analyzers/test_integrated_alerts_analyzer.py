import asyncio
from unittest.mock import AsyncMock, patch

import dask
import dask.dataframe as dd
import numpy as np
import pandas as pd
import pytest
import rioxarray  # noqa: F401
import xarray as xr
from shapely.geometry import box

from app.domain.analyzers import zonal_statistics_analyzer
from app.domain.analyzers.integrated_alerts_analyzer import (
    IntegratedAlertsAnalyzer,
    build_input_uris,
    summarize_alerts,
)
from app.domain.models.analysis import Analysis
from app.domain.models.dataset import Dataset
from app.domain.models.environment import Environment
from app.domain.repositories.precomputed_table import (
    PrecomputedAdminLevels,
    PrecomputedSource,
)
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.infrastructure.persistence.results_table_coverage import (
    ResultsTableCoverage,
)
from app.models.land_change.integrated_alerts import IntegratedAlertsAnalyticsIn


def test_build_input_uris_versions_zarr_and_parquet():
    uris = build_input_uris("v20260706", Environment.production)

    assert uris["integrated_alerts_zarr_uri"] == (
        "s3://lcl-analytics/zarr/gfw_integrated_dist_alerts/v20260706/date_conf.zarr"
    )
    assert uris["admin_results_table_uri"] == (
        "s3://lcl-analytics/zonal-statistics/integrated-alerts/v20260706/"
        "admin-integrated-alerts.parquet"
    )
    assert uris["custom_results_table_uri"] == (
        "s3://lcl-analytics/zonal-statistics/integrated-alerts/v20260706/"
        "custom-integrated-alerts.parquet"
    )
    for key, file_name in [
        (
            "admin_subdistrict_results_table_uri",
            "admin_subdistrict-integrated-alerts.parquet",
        ),
        (
            "protected_area_results_table_uri",
            "protected_area-integrated-alerts.parquet",
        ),
        (
            "key_biodiversity_area_results_table_uri",
            "key_biodiversity_area-integrated-alerts.parquet",
        ),
        (
            "indigenous_land_results_table_uri",
            "indigenous_land-integrated-alerts.parquet",
        ),
    ]:
        assert uris[key] == (
            "s3://lcl-analytics/zonal-statistics/integrated-alerts/v20260706/"
            + file_name
        )
    # pixel area is version-independent and still resolved
    pixel_area_uri = uris[str(Dataset.pixel_area_m2_10m)]
    assert pixel_area_uri
    assert "v20260706" not in pixel_area_uri


# Pixel areas down one column of latitude; reused for both fixtures and for
# computing expected per-group sums so nothing is a magic number.
COLUMN_AREAS = np.array(
    [
        518.6011,
        518.6036,
        518.606,
        518.6085,
        518.611,
        518.61346,
        518.61597,
        518.61847,
        518.6209,
        518.6234,
    ],
    dtype=np.float32,
)

Y_VALS = np.linspace(48.0, 47.99775, 10)  # latitude, descending (matches clip slice)
X_VALS = np.linspace(105.0, 105.00225, 10)  # longitude, ascending


def make_analysis(
    aoi, start_date="2029-01-01", end_date="2032-12-31", land_filter=None, **options
) -> Analysis:
    metadata = IntegratedAlertsAnalyticsIn(
        aoi=aoi,
        start_date=start_date,
        end_date=end_date,
        land_filter=land_filter,
        **options,
    ).model_dump()
    return Analysis(result=None, metadata=metadata, status="pending")


def admin_sources(table_uri):
    return {
        "admin": [
            PrecomputedSource(
                DuckDbPrecalcQueryService(table_uri=table_uri),
                PrecomputedAdminLevels(),
            )
        ]
    }


def listed_results_source(table_uri):
    results = DuckDbPrecalcQueryService(table_uri=table_uri)
    return PrecomputedSource(results, ResultsTableCoverage(results))


def write_results_table(path, rows):
    df = pd.DataFrame(
        rows,
        columns=[
            "aoi_id",
            "alert_date",
            "alert_confidence",
            "natural_lands_class",
            "area_ha",
        ],
    )
    df["natural_lands_class"] = df["natural_lands_class"].astype("uint8")
    df["alert_date"] = pd.to_datetime(df["alert_date"])
    df.to_parquet(path, index=False)
    return path


class TestOtfTimeout:
    @pytest.mark.asyncio
    async def test_otf_times_out_when_compute_hangs(self, monkeypatch):
        class HangingEngine:
            def map(self, *args, **kwargs):
                return ["future"]

            async def gather(self, *args, **kwargs):
                await asyncio.sleep(10)

            async def compute(self, *args, **kwargs):
                await asyncio.sleep(10)

        async def fake_get_geojson(aoi, aoi_geometry_repository):
            return [{"type": "Polygon", "coordinates": []}]

        monkeypatch.setattr(zonal_statistics_analyzer, "get_geojson", fake_get_geojson)

        analyzer = IntegratedAlertsAnalyzer(
            precomputed_sources={},
            compute_engine=HangingEngine(),
            input_uris={"x": "y"},
            otf_timeout_seconds=0.01,
        )
        analysis = make_analysis({"type": "protected_area", "ids": ["555625448"]})

        with pytest.raises(asyncio.TimeoutError):
            await analyzer.analyze(analysis)


class TestPrecomputedAdminAnalysis:
    @pytest.fixture
    def precomputed_admin_results(self, tmp_path):
        # Parquet keyed by aoi_id and preaggregated to grain
        # (aoi_id, alert_date, alert_confidence, natural_lands_class), where
        # natural_lands_class is the raw SBTN class code (2-11 are natural lands).
        rows = [
            # split by natural lands class -> summed to 10.0
            ("BRA.1", "2024-01-01", "low", 2, 6.0),
            ("BRA.1", "2024-01-01", "low", 12, 4.0),  # just past natural lands
            ("BRA.1", "2024-01-01", "high", 11, 5.0),  # last natural lands class
            ("BRA.1", "2024-06-15", "highest", 1, 2.0),  # just before them
            ("BRA.1", "2024-12-31", "low", 5, 1.0),
            # before window -> excluded
            ("BRA.1", "2023-12-31", "high", 2, 99.0),
            # other aoi -> excluded
            ("BRA.1.2", "2024-03-03", "low", 2, 7.0),
        ]
        df = pd.DataFrame(
            rows,
            columns=[
                "aoi_id",
                "alert_date",
                "alert_confidence",
                "natural_lands_class",
                "area_ha",
            ],
        )
        df["natural_lands_class"] = df["natural_lands_class"].astype("uint8")
        df["alert_date"] = pd.to_datetime(df["alert_date"])

        parquet_file = tmp_path / "admin-integrated-alerts.parquet"
        df.to_parquet(parquet_file, index=False)
        return parquet_file

    @pytest.mark.asyncio
    async def test_filters_by_aoi_id_and_date_window(self, precomputed_admin_results):
        analyzer = IntegratedAlertsAnalyzer(
            precomputed_sources=admin_sources(precomputed_admin_results),
            input_uris={},
        )
        analysis = make_analysis(
            {"type": "admin", "ids": ["BRA.1"]},
            start_date="2024-01-01",
            end_date="2024-12-31",
        )

        await analyzer.analyze(analysis)
        df = pd.DataFrame(analysis.result)

        # ordered by aoi_id, alert_date, alert_confidence (high < highest < low)
        expected = pd.DataFrame(
            {
                "aoi_id": ["BRA.1", "BRA.1", "BRA.1", "BRA.1"],
                "alert_date": [
                    "2024-01-01",
                    "2024-01-01",
                    "2024-06-15",
                    "2024-12-31",
                ],
                "alert_confidence": ["high", "low", "highest", "low"],
                "area_ha": [5.0, 10.0, 2.0, 1.0],
                "aoi_type": ["admin", "admin", "admin", "admin"],
            }
        )

        pd.testing.assert_frame_equal(expected, df, check_like=True, check_dtype=False)

    @pytest.mark.asyncio
    async def test_natural_lands_filter_only_counts_natural_rows(
        self, precomputed_admin_results
    ):
        analyzer = IntegratedAlertsAnalyzer(
            precomputed_sources=admin_sources(precomputed_admin_results),
            input_uris={},
        )
        analysis = make_analysis(
            {"type": "admin", "ids": ["BRA.1"]},
            start_date="2024-01-01",
            end_date="2024-12-31",
            land_filter="natural_lands",
        )

        await analyzer.analyze(analysis)
        df = pd.DataFrame(analysis.result)

        # the classes 12 (4.0 on 2024-01-01 low) and 1 (2024-06-15) rows drop out
        expected = pd.DataFrame(
            {
                "aoi_id": ["BRA.1", "BRA.1", "BRA.1"],
                "alert_date": ["2024-01-01", "2024-01-01", "2024-12-31"],
                "alert_confidence": ["high", "low", "low"],
                "area_ha": [5.0, 6.0, 1.0],
                "aoi_type": ["admin", "admin", "admin"],
            }
        )

        pd.testing.assert_frame_equal(expected, df, check_like=True, check_dtype=False)

    @pytest.mark.asyncio
    async def test_weekly_bins_of_the_chosen_confidences(
        self, precomputed_admin_results
    ):
        analyzer = IntegratedAlertsAnalyzer(
            precomputed_sources=admin_sources(precomputed_admin_results),
            input_uris={},
        )
        analysis = make_analysis(
            {"type": "admin", "ids": ["BRA.1"]},
            start_date="2024-01-01",
            end_date="2024-12-31",
            interval="week",
            alert_confidence=["high", "highest"],
        )

        await analyzer.analyze(analysis)

        # 2024-06-15 is a Saturday, in the week starting Monday 2024-06-10.
        expected = pd.DataFrame(
            {
                "aoi_id": ["BRA.1", "BRA.1"],
                "aoi_type": ["admin", "admin"],
                "alert_date": ["2024-01-01", "2024-06-10"],
                "alert_confidence": ["high", "highest"],
                "area_ha": [5.0, 2.0],
            }
        )
        pd.testing.assert_frame_equal(
            expected, pd.DataFrame(analysis.result), check_like=True, check_dtype=False
        )


class TestSummarizeAlerts:
    daily = {
        "aoi_id": ["BRA.1"] * 4,
        "aoi_type": ["admin"] * 4,
        # Monday and Sunday of one week, then the next Monday.
        "alert_date": ["2024-01-01", "2024-01-07", "2024-01-07", "2024-01-08"],
        "alert_confidence": ["high", "high", "low", "high"],
        "area_ha": [1.0, 2.0, 4.0, 8.0],
    }

    def test_days_stay_as_they_are_by_default(self):
        result = summarize_alerts(self.daily, "day", ["low", "high", "highest"])

        assert pd.DataFrame(result).shape[0] == 4

    def test_weeks_sum_the_days_from_monday_to_sunday(self):
        result = pd.DataFrame(summarize_alerts(self.daily, "week", ["high"]))

        assert result["alert_date"].tolist() == ["2024-01-01", "2024-01-08"]
        assert result["area_ha"].tolist() == [3.0, 8.0]

    def test_months_start_on_the_first(self):
        result = pd.DataFrame(summarize_alerts(self.daily, "month", ["high"]))

        assert result["alert_date"].tolist() == ["2024-01-01"]
        assert result["area_ha"].tolist() == [11.0]

    def test_total_is_one_row_for_each_area_and_confidence(self):
        result = pd.DataFrame(
            summarize_alerts(self.daily, "total", ["low", "high", "highest"])
        )

        assert "alert_date" not in result
        assert dict(zip(result["alert_confidence"], result["area_ha"])) == {
            "high": 11.0,
            "low": 4.0,
        }

    def test_no_alerts_gives_empty_columns(self):
        empty = {column: [] for column in self.daily}

        result = summarize_alerts(empty, "total", ["high"])

        assert result["area_ha"] == []


class TestPrecomputedCustomAnalysis:
    @pytest.fixture
    def custom_results_table(self, tmp_path):
        return write_results_table(
            tmp_path / "custom-integrated-alerts.parquet",
            [
                ("custom-a", "2024-01-01", "low", 2, 6.0),
                ("custom-a", "2024-01-01", "low", 12, 4.0),
                ("custom-b", "2024-02-02", "high", 2, 3.0),
            ],
        )

    @staticmethod
    def custom_sources(table_uri):
        return {"custom_aoi": [listed_results_source(table_uri)]}

    @pytest.mark.asyncio
    async def test_custom_ids_with_precomputed_rows_are_read_from_the_table(
        self, custom_results_table
    ):
        analyzer = IntegratedAlertsAnalyzer(
            precomputed_sources=self.custom_sources(custom_results_table),
            input_uris={},
        )
        analysis = make_analysis(
            {"type": "custom_aoi", "ids": ["custom-a"]},
            start_date="2024-01-01",
            end_date="2024-12-31",
        )

        await analyzer.analyze(analysis)

        assert analysis.result == {
            "aoi_id": ["custom-a"],
            "alert_date": ["2024-01-01"],
            "alert_confidence": ["low"],
            "area_ha": [10.0],
            "aoi_type": ["custom_aoi"],
        }

    @pytest.mark.asyncio
    async def test_custom_ids_without_precomputed_rows_are_computed_on_the_fly(
        self, custom_results_table
    ):
        otf_rows = pd.DataFrame(
            {
                "alert_date": ["2024-03-03"],
                "alert_confidence": ["high"],
                "area_ha": [2.0],
                "aoi_type": ["custom_aoi"],
                "aoi_id": ["custom-new"],
            }
        )

        class RecordingEngine:
            def __init__(self):
                self.aois = []

            def map(self, task, aois, geojsons):
                self.aois.extend(aois)
                return []

            async def gather(self, futures):
                return [dd.from_pandas(otf_rows, npartitions=1)]

            async def compute(self, frame):
                return frame.compute()

        class StoredGeometries:
            async def load(self, aoi):
                return [box(0, 0, 1, 1)] * len(aoi.ids), [0.0] * len(aoi.ids)

        engine = RecordingEngine()
        analyzer = IntegratedAlertsAnalyzer(
            precomputed_sources=self.custom_sources(custom_results_table),
            compute_engine=engine,
            aoi_geometry_repository=StoredGeometries(),
            input_uris={},
        )
        analysis = make_analysis(
            {"type": "custom_aoi", "ids": ["custom-a", "custom-new"]},
            start_date="2024-01-01",
            end_date="2024-12-31",
        )

        await analyzer.analyze(analysis)

        assert engine.aois == [{"type": "custom_aoi", "id": "custom-new"}]
        assert sorted(analysis.result["aoi_id"]) == ["custom-a", "custom-new"]
        assert set(analysis.result["aoi_type"]) == {"custom_aoi"}


class TestOtfAnalysis:
    @pytest.fixture
    def alerts_datacube(self):
        # alert_date constant; confidence in three bands so 2/3/4 -> low/high/highest
        # all appear in the result.
        confidence_by_row = np.array([2, 2, 2, 3, 3, 3, 3, 4, 4, 4], dtype=np.uint8)
        confidence = np.tile(confidence_by_row[:, np.newaxis], (1, 10))
        alert_date = np.full((10, 10), 1095, dtype=np.int64)  # 2015 epoch -> 2017-12-30

        return xr.Dataset(
            {
                "alert_date": (["y", "x"], alert_date),
                "confidence": (["y", "x"], confidence),
            },
            coords={"y": Y_VALS, "x": X_VALS},
        )

    @pytest.fixture
    def pixel_area(self):
        areas_2d = np.tile(COLUMN_AREAS[:, np.newaxis], (1, 10))
        areas_3d = areas_2d[np.newaxis, :, :]  # (band, y, x)
        return xr.Dataset(
            {"band_data": (["band", "y", "x"], areas_3d)},
            coords={"band": [1], "y": Y_VALS, "x": X_VALS},
        )

    @pytest.fixture
    def natural_lands(self):
        # left 5 columns natural forests (class 2), right 5 cropland (class 12)
        classes = np.hstack(
            [np.full((10, 5), 2, dtype=np.uint8), np.full((10, 5), 12, dtype=np.uint8)]
        )
        return xr.Dataset(
            {"band_data": (["band", "y", "x"], classes[np.newaxis, :, :])},
            coords={"band": [1], "y": Y_VALS, "x": X_VALS},
        )

    @pytest.mark.asyncio
    @patch("app.analysis.common.analysis.read_zarr")
    async def test_otf_natural_lands_filter_only_counts_natural_pixels(
        self, mock_read_zarr, alerts_datacube, pixel_area, natural_lands
    ):
        mock_read_zarr.side_effect = [alerts_datacube, pixel_area, natural_lands]

        input_uris = {
            "integrated_alerts_zarr_uri": "memory://alerts",
            str(Dataset.pixel_area_m2_10m): "memory://area",
            str(Dataset.natural_lands): "memory://natural_lands",
        }
        aoi = {"type": "Feature", "properties": {"id": "test_otf"}}
        geojson = {
            "type": "Polygon",
            "coordinates": [
                [
                    [104.9999, 47.9976],
                    [105.0024, 47.9976],
                    [105.0024, 48.0001],
                    [104.9999, 48.0001],
                    [104.9999, 47.9976],
                ]
            ],
        }

        with dask.config.set(scheduler="synchronous"):
            result_df = IntegratedAlertsAnalyzer.analyze_area(
                input_uris,
                aoi,
                geojson,
                "2015-01-01",
                "2099-12-31",
                land_filter="natural_lands",
            )
            computed = result_df.compute()

        computed = computed.sort_values("alert_confidence").reset_index(drop=True)

        # only the 5 natural columns of each row count
        expected_area_ha = [
            5 * COLUMN_AREAS[3:7].sum() / 10000,  # high
            5 * COLUMN_AREAS[7:10].sum() / 10000,  # highest
            5 * COLUMN_AREAS[0:3].sum() / 10000,  # low
        ]
        assert computed["alert_confidence"].tolist() == ["high", "highest", "low"]
        np.testing.assert_allclose(computed["area_ha"], expected_area_ha, rtol=1e-4)

    @pytest.mark.asyncio
    @patch("app.analysis.common.analysis.read_zarr")
    async def test_otf_groups_by_date_and_confidence(
        self, mock_read_zarr, alerts_datacube, pixel_area
    ):
        mock_read_zarr.side_effect = [alerts_datacube, pixel_area]

        input_uris = {
            "integrated_alerts_zarr_uri": "memory://alerts",
            str(Dataset.pixel_area_m2_10m): "memory://area",
        }
        aoi = {"type": "Feature", "properties": {"id": "test_otf"}}
        # polygon encloses the whole grid so every pixel survives the clip
        geojson = {
            "type": "Polygon",
            "coordinates": [
                [
                    [104.9999, 47.9976],
                    [105.0024, 47.9976],
                    [105.0024, 48.0001],
                    [104.9999, 48.0001],
                    [104.9999, 47.9976],
                ]
            ],
        }

        with dask.config.set(scheduler="synchronous"):
            result_df = IntegratedAlertsAnalyzer.analyze_area(
                input_uris, aoi, geojson, "2015-01-01", "2099-12-31"
            )
            computed = result_df.compute()

        computed = computed.sort_values("alert_confidence").reset_index(drop=True)

        expected = (
            pd.DataFrame(
                {
                    "alert_date": ["2017-12-30", "2017-12-30", "2017-12-30"],
                    "alert_confidence": ["high", "highest", "low"],
                    # COLUMN_AREAS are m² per pixel; 10 pixels/row, m² -> ha (/10000).
                    # high=rows3-6, highest=rows7-9, low=rows0-2.
                    "area_ha": [
                        10 * COLUMN_AREAS[3:7].sum() / 10000,
                        10 * COLUMN_AREAS[7:10].sum() / 10000,
                        10 * COLUMN_AREAS[0:3].sum() / 10000,
                    ],
                    "aoi_type": ["feature", "feature", "feature"],
                    "aoi_id": ["test_otf", "test_otf", "test_otf"],
                }
            )
            .sort_values("alert_confidence")
            .reset_index(drop=True)
        )

        pd.testing.assert_frame_equal(
            expected,
            computed,
            check_like=True,
            check_dtype=False,
            rtol=1e-4,
        )


@pytest.mark.asyncio
async def test_admin_areas_below_precomputed_levels_are_computed_on_the_fly(
    tmp_path,
):
    analyzer = IntegratedAlertsAnalyzer(
        precomputed_sources=admin_sources(tmp_path / "admin.parquet"),
        input_uris={"x": "y"},
    )
    analysis = make_analysis({"type": "admin", "ids": ["BRA.1.2.3"]})

    with (
        patch.object(
            analyzer, "_run_on_the_fly", AsyncMock(return_value={"aoi_id": []})
        ) as on_the_fly,
        patch.object(analyzer, "_run_precomputed", AsyncMock()) as precomputed,
    ):
        await analyzer.analyze(analysis)

    on_the_fly.assert_awaited_once()
    precomputed.assert_not_awaited()


@pytest.mark.asyncio
async def test_listed_areas_are_read_from_their_own_table(tmp_path):
    table_uri = write_results_table(
        tmp_path / "results.parquet", [("351784", "2024-02-02", "high", 2, 3.0)]
    )
    analyzer = IntegratedAlertsAnalyzer(
        precomputed_sources={"protected_area": [listed_results_source(table_uri)]},
        input_uris={"x": "y"},
    )
    analysis = make_analysis(
        {"type": "protected_area", "ids": ["351784"]},
        start_date="2024-01-01",
        end_date="2024-12-31",
    )

    with patch.object(analyzer, "_run_on_the_fly", AsyncMock()) as on_the_fly:
        await analyzer.analyze(analysis)

    on_the_fly.assert_not_awaited()
    assert analysis.result["aoi_id"] == ["351784"]
    assert analysis.result["area_ha"] == [3.0]
    assert analysis.result["aoi_type"] == ["protected_area"]


@pytest.mark.asyncio
async def test_ids_an_earlier_table_does_not_cover_are_read_from_the_next(tmp_path):
    later_table = write_results_table(
        tmp_path / "later.parquet", [("BRA.1.2.3", "2024-02-02", "high", 2, 3.0)]
    )
    sources = admin_sources(tmp_path / "missing.parquet")
    sources["admin"].append(listed_results_source(later_table))
    analyzer = IntegratedAlertsAnalyzer(
        precomputed_sources=sources, input_uris={"x": "y"}
    )
    analysis = make_analysis(
        {"type": "admin", "ids": ["BRA.1.2.3"]},
        start_date="2024-01-01",
        end_date="2024-12-31",
    )

    with patch.object(analyzer, "_run_on_the_fly", AsyncMock()) as on_the_fly:
        await analyzer.analyze(analysis)

    on_the_fly.assert_not_awaited()
    assert analysis.result["aoi_id"] == ["BRA.1.2.3"]
    assert analysis.result["aoi_type"] == ["admin"]


@pytest.mark.asyncio
async def test_a_later_table_is_not_queried_once_earlier_ones_cover_every_id(
    tmp_path,
):
    later_coverage = AsyncMock()
    sources = admin_sources(tmp_path / "admin.parquet")
    sources["admin"].append(PrecomputedSource(AsyncMock(), later_coverage))
    analyzer = IntegratedAlertsAnalyzer(
        precomputed_sources=sources, input_uris={"x": "y"}
    )
    analysis = make_analysis({"type": "admin", "ids": ["BRA.1"]})

    with (
        patch.object(analyzer, "_run_on_the_fly", AsyncMock()) as on_the_fly,
        patch.object(
            analyzer, "_run_precomputed", AsyncMock(return_value={"aoi_id": []})
        ),
    ):
        await analyzer.analyze(analysis)

    later_coverage.select_precomputed_ids.assert_not_awaited()
    on_the_fly.assert_not_awaited()
