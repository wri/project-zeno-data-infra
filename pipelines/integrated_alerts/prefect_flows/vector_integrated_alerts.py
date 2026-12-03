from typing import List, Optional

from prefect import flow
from shapely.geometry import Polygon

from pipelines.integrated_alerts.prefect_flows import integrated_alerts_common_tasks
from pipelines.integrated_alerts.results_files import select_dashboard_aoi_sources
from pipelines.zonal_stats.aoi_sources import custom_aoi_source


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
    custom_uri = integrated_alerts_common_tasks.compute_alert_areas(
        results_name="custom",
        aoi_source=custom_aoi_source(),
        integrated_alerts_zarr_uri=integrated_alerts_zarr_uri,
        version=version,
        overwrite=overwrite,
        bbox=bbox,
    )
    dashboard_sources = select_dashboard_aoi_sources(
        integrated_alerts_common_tasks.list_dashboard_areas()
    )
    dashboard_uris = [
        integrated_alerts_common_tasks.compute_alert_areas(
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
