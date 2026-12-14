import asyncio
import operator
from functools import reduce
from typing import List, Tuple

import pyarrow.compute as compute
import shapely
from shapely.geometry.base import BaseGeometry

from app.domain.models.aoi_subregion import AoiSubregion
from app.domain.repositories.aoi_subregions import IntersectingSubregions
from app.infrastructure.persistence.geoparquet_aoi_geometry_repository import (
    box_edges,
    deepest_name,
    open_parquet,
)


class GeoParquetIntersectingSubregions(IntersectingSubregions):
    """Reads one type of AOI from a GeoParquet with `aoi_id`, `area_ha`, a
    name in `name_columns`, `geometry` and a `bbox` covering column. Row groups, then
    rows, are pruned by bounding box first, one box per hemisphere so a
    parent across the antimeridian doesn't span the whole globe. An AOI counts
    as inside when a point within it lies inside the parent, so neighbors that
    only share a border are left out."""

    def __init__(
        self,
        uri: str,
        aoi_type: str,
        name_columns: Tuple[str, ...],
        timeout_seconds: float = 60,
    ):
        self.uri = uri
        self.aoi_type = aoi_type
        self.name_columns = name_columns
        self.timeout_seconds = timeout_seconds

    async def within(self, geometry: BaseGeometry) -> List[AoiSubregion]:
        return await asyncio.wait_for(
            asyncio.to_thread(self._read, geometry), timeout=self.timeout_seconds
        )

    def _read(self, geometry: BaseGeometry) -> List[AoiSubregion]:
        bounds = hemisphere_bounds(geometry)
        parquet_file = open_parquet(self.uri)
        row_groups = overlapping_row_groups(parquet_file.metadata, bounds)
        table = parquet_file.read_row_groups(
            row_groups,
            columns=["aoi_id", "area_ha", *self.name_columns, "geometry", "bbox"],
        ).filter(reduce(operator.or_, map(overlaps_bounds, bounds)))

        shapely.prepare(geometry)
        subregions = []
        for row in table.to_pylist():
            point = shapely.from_wkb(row["geometry"]).representative_point()
            if geometry.contains(point):
                subregions.append(
                    AoiSubregion(
                        self.aoi_type,
                        row["aoi_id"],
                        deepest_name(row, self.name_columns),
                        row["area_ha"],
                        box_edges(row["bbox"]),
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


def overlapping_row_groups(metadata, bounds: List[Bounds]) -> List[int]:
    """The row groups whose `bbox` statistics overlap any of the bounds."""
    columns = [metadata.schema.column(i).path for i in range(metadata.num_columns)]
    edges = {
        edge: columns.index(f"bbox.{edge}") for edge in ("xmin", "ymin", "xmax", "ymax")
    }
    overlapping = []
    for group in range(metadata.num_row_groups):
        row_group = metadata.row_group(group)
        extent = {
            edge: row_group.column(column).statistics for edge, column in edges.items()
        }
        if any(extent_overlaps(extent, box) for box in bounds):
            overlapping.append(group)
    return overlapping


def extent_overlaps(extent, bounds: Bounds) -> bool:
    xmin, ymin, xmax, ymax = bounds
    return (
        extent["xmin"].min <= xmax
        and extent["xmax"].max >= xmin
        and extent["ymin"].min <= ymax
        and extent["ymax"].max >= ymin
    )
