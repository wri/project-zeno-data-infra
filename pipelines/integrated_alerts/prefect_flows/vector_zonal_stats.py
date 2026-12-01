from typing import List, Optional

from prefect import flow, task
from shapely.geometry import Polygon

from pipelines.integrated_alerts.prefect_flows import integrated_alerts_common_tasks
from pipelines.integrated_alerts.results_files import (
    results_file_name,
    select_dashboard_aoi_sources,
)
from pipelines.integrated_alerts.vector_zonal_stats import compute_vector_zonal_stats
from pipelines.utils import get_secret, s3_uri_exists
from pipelines.zeno_api import (
    ZENO_SUPERUSER_KEY_SECRET_ID,
    DashboardArea,
    ZenoApiClient,
)
from pipelines.zonal_stats.aoi_sources import AOISource, custom_aoi_source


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
            f"{integrated_alerts_common_tasks.INTEGRATED_ALERTS_PREFIX}"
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


@flow(name="Integrated alerts vector zonal stats", retries=2, retry_delay_seconds=120)
def integrated_alerts_vector_zonal_stats(
    integrated_alerts_zarr_uri: str,
    version: str,
    overwrite=False,
    bbox: Optional[Polygon] = None,
) -> List[str]:
    """Compute integrated alerts area by AOI, date, confidence and SBTN natural
    lands class for the custom AOIs, and for the GADM levels 3 to 5, protected
    areas, KBAs and indigenous lands on dashboards, in the same schema as the
    GADM results.

    Args:
        integrated_alerts_zarr_uri: URI of the integrated alerts date_conf zarr.
        version: Integrated alerts version, used in the output S3 paths.
        overwrite: If True, recompute and overwrite existing S3 parquets.
        bbox: Optional polygon to clip the computation to, for a small local
            test run. Results are then written to local parquets
            (``{results_name}-integrated-alerts-{version}.parquet``).

    Returns:
        The URIs of the saved parquets.
    """
    # Custom AOIs first, so a failure listing dashboards can't hold them back.
    custom_uri = compute_alert_areas(
        results_name="custom",
        aoi_source=custom_aoi_source(),
        integrated_alerts_zarr_uri=integrated_alerts_zarr_uri,
        version=version,
        overwrite=overwrite,
        bbox=bbox,
    )
    dashboard_sources = select_dashboard_aoi_sources(list_dashboard_areas())
    dashboard_uris = [
        compute_alert_areas(
            results_name=results_name,
            aoi_source=aoi_source,
            integrated_alerts_zarr_uri=integrated_alerts_zarr_uri,
            version=version,
            overwrite=overwrite,
            bbox=bbox,
        )
        for results_name, aoi_source in dashboard_sources.items()
    ]
    return [custom_uri, *dashboard_uris]
