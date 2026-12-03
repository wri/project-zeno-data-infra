import asyncio
from functools import partial
from typing import Dict, Optional, Sequence

import dask.dataframe as dd
import numpy as np
import pandas as pd
from flox.xarray import xarray_reduce

from app.analysis.common.analysis import (
    JULIAN_DATE_2021,
    LAND_FILTER_CLASSES,
    read_zarr_clipped_to_geojson,
    read_zarr_resampled_to_grid,
    to_land_filter_mask,
)
from app.domain.analyzers.zonal_statistics_analyzer import ZonalStatisticsAnalyzer
from app.domain.models.analysis import Analysis
from app.domain.models.dataset import Dataset
from app.domain.models.environment import Environment, resolve_uris
from app.domain.repositories.precomputed_table import sql_string_list
from app.domain.repositories.zarr_dataset_repository import ZarrDatasetRepository
from app.models.land_change.integrated_alerts import (
    AlertConfidence,
    IntegratedAlertsAnalyticsIn,
    Interval,
)

ALERTS_CONFIDENCE = {2: "low", 3: "high", 4: "highest"}

# Interpret alert-date codes against a 2014-12-31 epoch (start of 2015; 2192 days
# before the 2020-12-31 base), shifting alert dates 6 years earlier.
JULIAN_DATE_2015 = JULIAN_DATE_2021 - 2192

# Version-independent inputs only. The zarr and results parquets are versioned; their
# version comes from the `latest` marker in S3, resolved at the router (the edge)
# and passed to build_input_uris.
INPUT_URIS = {
    Environment.staging: {},
    Environment.production: {
        str(ds): ZarrDatasetRepository.resolve_zarr_uri(ds, Environment.production)
        for ds in [Dataset.pixel_area_m2_10m, Dataset.natural_lands]
    },
}


# Results files the weekly pipeline computes only for the areas on dashboards,
# by name. The pipeline writes them under the same names.
DASHBOARD_RESULTS_NAMES = (
    "admin_subdistrict",
    "protected_area",
    "key_biodiversity_area",
    "indigenous_land",
)


def build_input_uris(version: str, environment: Environment) -> Dict[str, str]:
    """Resolve the full input-URI set for a given data version.

    The zarr and results parquets live under the version prefix; pixel area is
    version-independent. ``version`` is read from the ``latest`` marker in S3 at
    the router and threaded in here so nothing hardcodes a single version.
    """
    versioned = {
        "integrated_alerts_zarr_uri": (
            f"s3://lcl-analytics/zarr/gfw_integrated_dist_alerts/{version}/"
            "date_conf.zarr"
        ),
        "admin_results_table_uri": (
            f"s3://lcl-analytics/zonal-statistics/integrated-alerts/{version}/"
            "admin-integrated-alerts.parquet"
        ),
        "custom_results_table_uri": (
            f"s3://lcl-analytics/zonal-statistics/integrated-alerts/{version}/"
            "custom-integrated-alerts.parquet"
        ),
        **{
            f"{name}_results_table_uri": (
                f"s3://lcl-analytics/zonal-statistics/integrated-alerts/{version}/"
                f"{name}-integrated-alerts.parquet"
            )
            for name in DASHBOARD_RESULTS_NAMES
        },
    }
    return {**resolve_uris(INPUT_URIS, environment), **versioned}


def bin_starts(alert_dates: pd.Series, interval: Interval) -> pd.Series:
    """The first day of the calendar week (from Monday) or month of each date."""
    dates = pd.to_datetime(alert_dates)
    if interval == "week":
        starts = dates - pd.to_timedelta(dates.dt.weekday, unit="D")
    else:
        starts = dates.dt.to_period("M").dt.start_time
    return starts.dt.strftime("%Y-%m-%d")


def summarize_alerts(
    result: Dict[str, list],
    interval: Interval,
    confidences: Sequence[AlertConfidence],
) -> Dict[str, list]:
    """Keep the alerts of these confidences and sum their area over each time
    step of the interval, for each area and confidence."""
    alerts = pd.DataFrame(result)
    if alerts.empty:
        return result
    alerts = alerts[alerts["alert_confidence"].isin(confidences)]
    if interval == "day":
        return alerts.to_dict(orient="list")
    keys = ["aoi_id", "aoi_type", "alert_confidence"]
    if interval == "total":
        alerts = alerts.drop(columns="alert_date")
    else:
        alerts = alerts.assign(alert_date=bin_starts(alerts["alert_date"], interval))
        keys.insert(2, "alert_date")
    summed = alerts.groupby(keys, as_index=False)["area_ha"].sum()
    return summed.to_dict(orient="list")


class IntegratedAlertsAnalyzer(ZonalStatisticsAnalyzer):
    """Get integrated disturbance alert areas by date and confidence for the AOIs"""

    model = IntegratedAlertsAnalyticsIn

    async def analyze(self, analysis: Analysis) -> None:
        await super().analyze(analysis)
        analytics_in = self.model(**analysis.metadata)
        analysis.result = await asyncio.to_thread(
            summarize_alerts,
            analysis.result,
            analytics_in.interval,
            analytics_in.alert_confidence,
        )

    def build_precomputed_query(self, analytics_in, aoi_ids) -> str:
        # The precomputed parquets are keyed by aoi_id (preaggregated to each GADM
        # level for admin areas), so a single scan filtered by aoi_id serves every
        # request.
        # Rows are also split by natural_lands_class (the raw SBTN class code), so
        # sum over it to get one row per aoi_id, alert_date and alert_confidence.
        start_date = analytics_in.start_date
        end_date = analytics_in.end_date
        id_list = sql_string_list(aoi_ids)
        land_filter_clause = ""
        if analytics_in.land_filter is not None:
            classes = LAND_FILTER_CLASSES[analytics_in.land_filter]
            class_list = ", ".join(str(c) for c in classes)
            land_filter_clause = f"AND natural_lands_class IN ({class_list}) "
        return (
            "SELECT aoi_id, "
            "STRFTIME(alert_date, '%Y-%m-%d') AS alert_date, "
            "alert_confidence, "
            "SUM(area_ha) AS area_ha "
            "FROM data_source "
            f"WHERE aoi_id IN ({id_list}) "
            f"AND alert_date BETWEEN DATE '{start_date}' AND DATE '{end_date}' "
            f"{land_filter_clause}"
            "GROUP BY aoi_id, alert_date, alert_confidence "
            "ORDER BY aoi_id, alert_date, alert_confidence"
        )

    def build_area_task(self, analytics_in):
        return partial(
            self.analyze_area,
            self.input_uris,
            start_date=analytics_in.start_date,
            end_date=analytics_in.end_date,
            land_filter=analytics_in.land_filter,
        )

    @staticmethod
    def analyze_area(
        input_uris: Dict[str, str],
        aoi,
        geojson,
        start_date,
        end_date,
        land_filter: Optional[str] = None,
    ) -> dd.DataFrame:
        # Sadly, this method must be static because Dask can't serialize compute_engine
        # (a live Dask Task) in self
        alerts = read_zarr_clipped_to_geojson(
            input_uris["integrated_alerts_zarr_uri"], geojson
        )

        # The 10m pixel-area raster is in m²; cast to float64 and convert to
        # hectares so it matches the 10m alerts grid and the admin path's units.
        pixel_area = (
            read_zarr_clipped_to_geojson(
                input_uris[str(Dataset.pixel_area_m2_10m)], geojson
            )
            .band_data.astype(np.float64)
            .reindex_like(alerts, method="nearest", tolerance=1e-5)
            / 10000
        )

        if land_filter is not None:
            # Count only pixels on the filter's SBTN natural lands classes, by
            # giving the others zero area.
            land_filter_mask = to_land_filter_mask(
                read_zarr_resampled_to_grid(
                    input_uris[str(Dataset.natural_lands)], alerts
                ),
                land_filter,
            )
            pixel_area = pixel_area.where(land_filter_mask == 1, 0)

        groupby_layers = [alerts.alert_date, alerts.confidence]
        expected_groups = [
            np.arange(5000),  # days since 2014-12-31 (epoch matches the GADM parquet)
            [2, 3, 4],  # confidence: 2=low, 3=high, 4=highest
        ]

        alerts_area = xarray_reduce(
            pixel_area,
            *tuple(groupby_layers),
            func="sum",
            expected_groups=tuple(expected_groups),
        )

        df = (
            alerts_area.to_dask_dataframe()
            .drop("band", axis=1)
            .drop("spatial_ref", axis=1)
            .reset_index(drop=True)
            .rename(columns={"band_data": "area_ha", "confidence": "alert_confidence"})
        )

        df.alert_confidence = df.alert_confidence.map(
            ALERTS_CONFIDENCE, meta=("alert_confidence", "object")
        )
        df.alert_date = dd.to_datetime(
            df.alert_date + JULIAN_DATE_2015, origin="julian", unit="D"
        ).dt.strftime("%Y-%m-%d")

        df["aoi_type"] = aoi["type"].lower()
        df["aoi_id"] = aoi["id"] if "id" in aoi else aoi["properties"]["id"]

        df = df[
            (df.area_ha > 0)
            & (df.alert_date >= start_date)
            & (df.alert_date <= end_date)
        ]
        return df
