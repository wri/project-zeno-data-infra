"""The integrated alerts results files of each version: their names, and the
areas of the files computed only for the areas on dashboards (GADM levels 3 to
5, protected areas, KBAs and indigenous lands). The API reads the files by these
names, so a rename needs the same change there."""

import re
from typing import Dict, Iterable

from pipelines.aois.gadm import GADM_REVISION_SUFFIX
from pipelines.aois.sources import aoi_geoparquet_uri_by_name
from pipelines.zeno_api import DashboardArea
from pipelines.zonal_stats.aoi_sources import GeoParquetSource

# The deepest GADM level the admin results cover for every area; deeper areas
# are in the admin_subdistrict results, when on a dashboard.
DEEPEST_PRECOMPUTED_ADMIN_LEVEL = 2
# The dashboard areas whose alert statistics are precomputed, by results name,
# with the parameters of the GeoParquetSource their geometries are read from:
# its AOI type and AOI dataset.
DASHBOARD_RESULTS = {
    "admin_subdistrict": ("admin", "gadm"),
    "protected_area": ("protected_area", "wdpa"),
    "key_biodiversity_area": ("key_biodiversity_area", "kba"),
    "indigenous_land": ("indigenous_land", "landmark"),
}


def results_file_name(results_name: str) -> str:
    """Name a results file in a version's folder."""
    return f"{results_name}-integrated-alerts.parquet"


def select_dashboard_aoi_sources(
    areas: Iterable[DashboardArea],
) -> Dict[str, GeoParquetSource]:
    """Select the AOIs of each results file computed for dashboard areas, by
    results name. Every file has a source, empty when no dashboard needs it, so
    each version has every file."""
    aoi_ids: Dict[str, set] = {name: set() for name in DASHBOARD_RESULTS}
    for area in areas:
        results_name, aoi_id = area.aoi_type, area.aoi_id
        if area.aoi_type == "admin":
            aoi_id = re.sub(GADM_REVISION_SUFFIX, "", aoi_id)
            if aoi_id.count(".") <= DEEPEST_PRECOMPUTED_ADMIN_LEVEL:
                continue  # in the admin results for every area
            results_name = "admin_subdistrict"
        if results_name in DASHBOARD_RESULTS:
            aoi_ids[results_name].add(aoi_id)
    return {
        name: GeoParquetSource(
            uri=aoi_geoparquet_uri_by_name(aoi_source),
            aoi_type=aoi_type,
            aoi_ids=tuple(sorted(aoi_ids[name])),
        )
        for name, (aoi_type, aoi_source) in DASHBOARD_RESULTS.items()
    }
