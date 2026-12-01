from typing import List, Optional, Tuple

import xarray as xr
from prefect import task
from shapely.geometry import Polygon

from pipelines.globals import ANALYTICS_BUCKET
from pipelines.integrated_alerts import alert_points_table, stages
from pipelines.integrated_alerts.results_files import results_file_name
from pipelines.integrated_alerts.vector_zonal_stats import compute_vector_zonal_stats
from pipelines.utils import get_secret, s3_uri_exists
from pipelines.zeno_api import (
    ZENO_SUPERUSER_KEY_SECRET_ID,
    DashboardArea,
    ZenoApiClient,
)
from pipelines.zonal_stats.aoi_sources import AOISource

INTEGRATED_ALERTS_PREFIX = f"s3://{ANALYTICS_BUCKET}/zonal-statistics/integrated-alerts"


@task
def load_data(
    zarr_uri: str, natural_lands_uri: str, bbox: Optional[Polygon] = None
) -> Tuple[xr.DataArray, ...]:
    return stages.load_data(zarr_uri, natural_lands_uri, bbox)


@task
def setup_compute(datasets: Tuple[xr.DataArray, ...], expected_groups) -> Tuple:
    return stages.setup_compute(datasets, expected_groups)


@task(persist_result=False)
def postprocess_result(result: xr.DataArray):
    return stages.create_result_dataframe(result)


@task(persist_result=False)
def build_alert_points_table(
    zarr_uri: str,
    admin_result_uri: str,
    version: str,
    result_uri: str,
    days_stored: int,
    bbox: Optional[Polygon] = None,
) -> dict:
    return alert_points_table.build_alert_points_table(
        zarr_uri, admin_result_uri, version, result_uri, days_stored, bbox
    )


@task
def list_dashboard_areas() -> List[DashboardArea]:
    # The key is fetched inside the task, so it's never a task parameter (which
    # Prefect would log and hash for its cache key).
    client = ZenoApiClient(token=get_secret(ZENO_SUPERUSER_KEY_SECRET_ID))
    return client.list_dashboard_areas()


@task(
    persist_result=False,
    task_run_name="integrated-alerts-{results_name}-compute-zonal-stats",
)
def compute_alert_areas(
    results_name: str,
    aoi_source: AOISource,
    integrated_alerts_zarr_uri: str,
    version: str,
    overwrite: bool,
    bbox: Optional[Polygon],
) -> str:
    """Compute the version's alert areas of one AOI source's AOIs into its
    results file, unless it already exists, and return the file's URI."""
    if bbox is None:
        result_uri = (
            f"{INTEGRATED_ALERTS_PREFIX}"
            f"/{version}/{results_file_name(results_name)}"
        )
        if not overwrite and s3_uri_exists(result_uri):
            return result_uri
    else:
        # local bbox test run
        result_uri = f"{results_name}-integrated-alerts-{version}.parquet"

    compute_vector_zonal_stats(
        aoi_source, integrated_alerts_zarr_uri, version, result_uri, bbox
    )
    return result_uri
