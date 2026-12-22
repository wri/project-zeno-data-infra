import asyncio
from functools import lru_cache
from typing import Any, List, Mapping, Optional, Tuple

import pyarrow as pa
import pyarrow.compute as compute
import pyarrow.fs as filesystems
import pyarrow.parquet as parquet
import shapely

from app.domain.repositories.aoi_geometry_repository import (
    AoiGeometryRepository,
    AoiNotFoundError,
)
from app.models.common.areas_of_interest import AreaOfInterest


class GeoParquetAoiGeometryRepository(AoiGeometryRepository):
    """Reads AOI geometries from a GeoParquet with `aoi_id`, `area_ha`,
    `geometry` and `bbox` columns, and names in `name_columns`. When the file
    comes with an index of the row group holding each id, only those row
    groups are read."""

    def __init__(
        self,
        uri: str,
        row_groups_uri: Optional[str] = None,
        timeout_seconds: float = 60,
        name_columns: Tuple[str, ...] = (),
    ):
        self.uri = uri
        self.row_groups_uri = row_groups_uri
        self.timeout_seconds = timeout_seconds
        self.name_columns = name_columns

    async def load(self, aoi: AreaOfInterest):
        return await asyncio.wait_for(
            asyncio.to_thread(self._read, aoi.ids), timeout=self.timeout_seconds
        )

    async def names(self, aoi: AreaOfInterest) -> List[Optional[str]]:
        if not self.name_columns:
            return await super().names(aoi)
        return await asyncio.wait_for(
            asyncio.to_thread(self.read_names, aoi.ids), timeout=self.timeout_seconds
        )

    def read_names(self, aoi_ids: List[str]) -> List[Optional[str]]:
        table = self.read_rows(aoi_ids, ["aoi_id", *self.name_columns])
        by_id = {
            row["aoi_id"]: deepest_name(row, self.name_columns)
            for row in table.to_pylist()
        }
        return [by_id.get(aoi_id) for aoi_id in aoi_ids]

    async def bounds(self, aoi: AreaOfInterest):
        return await asyncio.wait_for(
            asyncio.to_thread(self.read_bounds, aoi.ids), timeout=self.timeout_seconds
        )

    def read_bounds(self, aoi_ids):
        table = self.read_rows(aoi_ids, ["aoi_id", "bbox"])
        boxes = {row["aoi_id"]: row["bbox"] for row in table.to_pylist()}
        missing = [aoi_id for aoi_id in aoi_ids if aoi_id not in boxes]
        if missing:
            raise AoiNotFoundError(f"AOI ids not found: {missing}")
        return [box_edges(boxes[aoi_id]) for aoi_id in aoi_ids]

    def _read(self, aoi_ids):
        table = self.read_rows(aoi_ids, ["aoi_id", "area_ha", "geometry"])
        rows = {row["aoi_id"]: row for row in table.to_pylist()}

        missing = [aoi_id for aoi_id in aoi_ids if aoi_id not in rows]
        if missing:
            raise AoiNotFoundError(f"AOI ids not found: {missing}")

        geometries = [shapely.from_wkb(rows[aoi_id]["geometry"]) for aoi_id in aoi_ids]
        areas_ha = [rows[aoi_id]["area_ha"] for aoi_id in aoi_ids]
        return geometries, areas_ha

    def read_rows(self, aoi_ids: List[str], columns: List[str]) -> pa.Table:
        parquet_file = open_parquet(self.uri)
        if self.row_groups_uri is None:
            row_groups = row_groups_spanning(parquet_file.metadata, aoi_ids)
        else:
            index = row_group_index(self.row_groups_uri)
            listed = index.filter(compute.is_in(index["aoi_id"], pa.array(aoi_ids)))
            row_groups = sorted(set(listed["row_group"].to_pylist()))
        table = parquet_file.read_row_groups(row_groups, columns=columns)
        return table.filter(compute.is_in(table["aoi_id"], pa.array(aoi_ids)))


def row_groups_spanning(metadata, aoi_ids: List[str]) -> List[int]:
    """The row groups whose `aoi_id` range covers any of the ids. Selective in
    a file sorted by id."""
    names = [metadata.schema.column(i).path for i in range(metadata.num_columns)]
    column = names.index("aoi_id")
    spanning = []
    for group in range(metadata.num_row_groups):
        statistics = metadata.row_group(group).column(column).statistics
        if any(statistics.min <= aoi_id <= statistics.max for aoi_id in aoi_ids):
            spanning.append(group)
    return spanning


@lru_cache(maxsize=None)
def row_group_index(uri: str) -> pa.Table:
    """The id to row group index of a pinned AOI file, read once per process."""
    return parquet.read_table(uri)


def open_parquet(uri: str) -> parquet.ParquetFile:
    """A Parquet file by local path or by URI, such as s3://bucket/key."""
    filesystem, path = filesystems.FileSystem.from_uri(uri)
    # Fetches the byte ranges of a read together, rather than one at a time.
    return parquet.ParquetFile(path, filesystem=filesystem, pre_buffer=True)


def box_edges(box):
    """A GeoParquet `bbox` covering value as (xmin, ymin, xmax, ymax)."""
    return (box["xmin"], box["ymin"], box["xmax"], box["ymax"])


def deepest_name(
    row: Mapping[str, Any], name_columns: Tuple[str, ...]
) -> Optional[str]:
    """The last of the name columns with a name. Admin areas carry their
    parents' names too, so the deepest level named is the area's own."""
    named = [row[column] for column in name_columns if row[column]]
    return named[-1] if named else None
