"""The integrated alerts results files of each version: their names, which file
holds an area's alerts, and the areas of the files computed only for the areas
on dashboards (GADM levels 3 to 5, protected areas, KBAs and indigenous
lands). The API reads the files by these names, so a rename needs the same
change there."""

import re
from typing import Dict, Iterable, Optional, Tuple

from pipelines.aois.gadm import GADM_REVISION_SUFFIX
from pipelines.aois.sources import aoi_geoparquet_uri_by_name
from pipelines.zeno_api import DashboardArea
from pipelines.zonal_stats.aoi_sources import GeoParquetSource

# The deepest GADM level the admin results cover for every area; deeper areas
# are in the admin-deep results, when on a dashboard.
DEEPEST_PRECOMPUTED_ADMIN_LEVEL = 2
# AOI types whose results file is named after the type.
RESULTS_NAMED_AFTER_TYPE = (
    "custom",
    "protected_area",
    "key_biodiversity_area",
    "indigenous_land",
)
# Each results file computed only for dashboard areas, with its AOI type (its
# aoi_type column) and the AOI source its geometries come from.
DASHBOARD_RESULTS = {
    "admin-deep": ("admin", "gadm"),
    "protected_area": ("protected_area", "wdpa"),
    "key_biodiversity_area": ("key_biodiversity_area", "kba"),
    "indigenous_land": ("indigenous_land", "landmark"),
}


def results_file_name(results_name: str) -> str:
    """Name a results file in a version's folder."""
    return f"{results_name}-integrated-alerts.parquet"


def select_results_area(aoi_type: str, aoi_id: str) -> Optional[Tuple[str, str]]:
    """Select the results file that holds an area's alerts, by results name, and
    the area's id in it; None for an area type without results."""
    if aoi_type == "admin":
        gadm_id = re.sub(GADM_REVISION_SUFFIX, "", aoi_id)
        if gadm_id.count(".") > DEEPEST_PRECOMPUTED_ADMIN_LEVEL:
            return "admin-deep", gadm_id
        return "admin", gadm_id
    if aoi_type in RESULTS_NAMED_AFTER_TYPE:
        return aoi_type, aoi_id
    return None


def select_dashboard_aoi_sources(
    areas: Iterable[DashboardArea],
) -> Dict[str, GeoParquetSource]:
    """Select the AOIs of each results file computed for dashboard areas, by
    results name. Every file has a source, empty when no dashboard needs it, so
    each version has every file."""
    aoi_ids: Dict[str, set] = {name: set() for name in DASHBOARD_RESULTS}
    for area in areas:
        results_area = select_results_area(area.aoi_type, area.aoi_id)
        if results_area is not None and results_area[0] in DASHBOARD_RESULTS:
            name, aoi_id = results_area
            aoi_ids[name].add(aoi_id)
    return {
        name: GeoParquetSource(
            uri=aoi_geoparquet_uri_by_name(aoi_source),
            aoi_type=aoi_type,
            aoi_ids=tuple(sorted(aoi_ids[name])),
        )
        for name, (aoi_type, aoi_source) in DASHBOARD_RESULTS.items()
    }
