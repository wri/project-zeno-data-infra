"""Where the polygons of areas of interest (AOIs) come from for zonal
statistics. A source is read in two ways: on the client, every AOI's bounding
box, to decide which tiles have work; and on each tile's Dask task, the
polygons whose bounding boxes intersect that tile. Sources keep their polygons
spatially grouped, so a tile's read touches only the files or row groups near
it."""

from dataclasses import dataclass, replace
from typing import Dict, Optional, Protocol, Tuple

import geopandas as gpd
import pandas as pd
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import (
    AlwaysTrue,
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThanOrEqual,
)

from pipelines.prefect_flows.tile_stages import Bounds


class AOISource(Protocol):
    """Provide the AOIs of a zonal statistics run: their bounding boxes for
    planning, and their polygons tile by tile."""

    @property
    def aoi_type(self) -> str:
        """Return the value of the results' aoi_type column."""

    def read_bounds(self) -> pd.DataFrame:
        """Read every AOI's bounding box, without geometries."""

    def read(self, bounds: Bounds) -> gpd.GeoDataFrame:
        """Read the polygons of the AOIs whose bounding boxes intersect bounds."""

    @property
    def provenance(self) -> Dict[str, str]:
        """Where the polygons came from, for the results' metadata."""


@dataclass(frozen=True)
class IcebergSource:
    """Read AOIs from an Iceberg table, such as the API's custom AOI table. Reads
    use one pinned snapshot, so every read of a run sees the same AOIs even if
    the table changes meanwhile; pin() before reading. The catalog is configured
    through PYICEBERG_CATALOG__{CATALOG}__* environment variables on the client
    and every worker."""

    catalog: str
    table: str
    aoi_type: str
    pinned: bool = False
    snapshot_id: Optional[int] = None  # None when pinned to an empty table

    def pin(self) -> "IcebergSource":
        """Return this source fixed at the table's current snapshot."""
        if self.pinned:
            return self
        snapshot = load_catalog(self.catalog).load_table(self.table).current_snapshot()
        return replace(self, pinned=True, snapshot_id=snapshot and snapshot.snapshot_id)

    def read_bounds(self) -> pd.DataFrame:
        columns = ("aoi_id", "xmin", "ymin", "xmax", "ymax")
        return self._scan(AlwaysTrue(), columns).to_pandas()

    def read(self, bounds: Bounds) -> gpd.GeoDataFrame:
        west, south, east, north = bounds
        overlaps = And(
            LessThanOrEqual("xmin", east),
            GreaterThanOrEqual("xmax", west),
            LessThanOrEqual("ymin", north),
            GreaterThanOrEqual("ymax", south),
        )
        rows = self._scan(overlaps, ("aoi_id", "geometry")).to_pandas()
        return gpd.GeoDataFrame(
            {"aoi_id": rows["aoi_id"]},
            geometry=gpd.GeoSeries.from_wkb(rows["geometry"]),
            crs="EPSG:4326",
        )

    @property
    def provenance(self) -> Dict[str, str]:
        return {
            "aoi_source": f"iceberg:{self.catalog}/{self.table}",
            "aoi_snapshot_id": str(self.snapshot_id),
        }

    def _scan(self, row_filter: BooleanExpression, columns):
        if not self.pinned:
            raise RuntimeError(
                f"Pin {self.table} (pin()) before reading it, so every read of a "
                "run sees the same snapshot"
            )
        # A table without snapshots (nothing saved yet) scans as empty.
        table = load_catalog(self.catalog).load_table(self.table)
        return table.scan(
            row_filter=row_filter, selected_fields=columns, snapshot_id=self.snapshot_id
        )


@dataclass(frozen=True)
class GeoParquetSource:
    """Read listed AOIs from an AOI dataset's GeoParquet, as the AOI pipeline
    writes it: sorted by aoi_id with a covering bbox column, so reading a few
    ids touches only their row groups."""

    uri: str
    aoi_type: str
    aoi_ids: Tuple[str, ...]

    def read_bounds(self) -> pd.DataFrame:
        if not self.aoi_ids:
            return pd.DataFrame(columns=["aoi_id", "xmin", "ymin", "xmax", "ymax"])
        # Only the bbox fields, not the geometries: some are many MB.
        return pd.read_parquet(
            self.uri,
            columns=["aoi_id", "bbox.xmin", "bbox.ymin", "bbox.xmax", "bbox.ymax"],
            filters=[("aoi_id", "in", list(self.aoi_ids))],
        )

    def read(self, bounds: Bounds) -> gpd.GeoDataFrame:
        if not self.aoi_ids:
            return gpd.GeoDataFrame(
                {"aoi_id": []}, geometry=gpd.GeoSeries([]), crs="EPSG:4326"
            )
        return gpd.read_parquet(
            self.uri,
            columns=["aoi_id", "geometry"],
            filters=[("aoi_id", "in", list(self.aoi_ids))],
            bbox=bounds,
        ).reset_index(drop=True)

    @property
    def provenance(self) -> Dict[str, str]:
        return {"aoi_source": f"geoparquet:{self.uri}"}


def custom_aoi_source() -> IcebergSource:
    """Return the source of custom AOIs, pinned to the current snapshot of the
    table the API's custom AOI endpoints write."""
    source = IcebergSource(
        catalog="aois", table="custom.custom_aois", aoi_type="custom"
    )
    return source.pin()
