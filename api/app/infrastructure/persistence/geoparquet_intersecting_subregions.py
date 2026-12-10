import asyncio
import operator
from functools import reduce
from typing import List, Tuple

import pyarrow.compute as compute
import pyarrow.dataset as dataset
import shapely
from shapely.geometry.base import BaseGeometry

from app.domain.models.aoi_subregion import AoiSubregion
from app.domain.repositories.aoi_subregions import IntersectingSubregions


class GeoParquetIntersectingSubregions(IntersectingSubregions):
    """Reads one type of AOI from a GeoParquet with `aoi_id`, `area_ha`, a
    name column, `geometry` and a `bbox` covering column. Rows are pruned by
    bounding box first, one box per hemisphere so a parent across the
    antimeridian doesn't span the whole globe. An AOI counts as inside when
    a point within it lies inside the parent, so neighbors that only share a
    border are left out."""

    def __init__(
        self,
        uri: str,
        aoi_type: str,
        name_column: str,
        timeout_seconds: float = 60,
    ):
        self.uri = uri
        self.aoi_type = aoi_type
        self.name_column = name_column
        self.timeout_seconds = timeout_seconds

    async def within(self, geometry: BaseGeometry) -> List[AoiSubregion]:
        return await asyncio.wait_for(
            asyncio.to_thread(self._read, geometry), timeout=self.timeout_seconds
        )

    def _read(self, geometry: BaseGeometry) -> List[AoiSubregion]:
        overlapping = reduce(
            operator.or_, map(overlaps_bounds, hemisphere_bounds(geometry))
        )
        table = dataset.dataset(self.uri, format="parquet").to_table(
            columns=["aoi_id", "area_ha", self.name_column, "geometry"],
            filter=overlapping,
        )

        shapely.prepare(geometry)
        subregions = []
        for row in table.to_pylist():
            point = shapely.from_wkb(row["geometry"]).representative_point()
            if geometry.contains(point):
                subregions.append(
                    AoiSubregion(
                        self.aoi_type,
                        row["aoi_id"],
                        row[self.name_column],
                        row["area_ha"],
                    )
                )
        return subregions


Bounds = Tuple[float, float, float, float]


def hemisphere_bounds(geometry: BaseGeometry) -> List[Bounds]:
    """The bounds of the geometry's parts west and east of the prime meridian,
    by where each part's center lies."""
    parts = shapely.get_parts(geometry)
    west = [part for part in parts if part.centroid.x < 0]
    east = [part for part in parts if part.centroid.x >= 0]
    halves = [half for half in (west, east) if half]
    return [tuple(shapely.union_all(half).bounds) for half in halves]


def overlaps_bounds(bounds: Bounds) -> compute.Expression:
    xmin, ymin, xmax, ymax = bounds
    return (
        (compute.field("bbox", "xmin") <= xmax)
        & (compute.field("bbox", "xmax") >= xmin)
        & (compute.field("bbox", "ymin") <= ymax)
        & (compute.field("bbox", "ymax") >= ymin)
    )
