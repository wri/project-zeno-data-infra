import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from geopandas.io.arrow import _geopandas_to_arrow
from pipelines.aois.aoi_source import AoiSource
from pipelines.prefect_flows.tile_stages import hilbert_index
from pyproj import Geod


def normalize(features: gpd.GeoDataFrame, source: AoiSource) -> gpd.GeoDataFrame:
    features = (
        features.to_crs("EPSG:4326")
        .rename(columns=str.lower)
        .drop(columns=list(source.dropped_columns))
    )
    return features.assign(aoi_id=source.aoi_ids(features)).reset_index(drop=True)


def drop_missing_ids(features: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    return features[features.aoi_id.notna()]


def changed_aois(
    normalized: gpd.GeoDataFrame,
    identified: gpd.GeoDataFrame,
    repair_report: pd.DataFrame,
) -> pd.DataFrame:
    """One row per feature removed or repaired, with its source attributes so
    features without an id can still be found in the source."""
    missing_ids = normalized.loc[normalized.index.difference(identified.index)]
    invalid = identified.loc[repair_report.index]
    return pd.concat(
        [
            change_rows(missing_ids, "removed", "missing_id", None),
            change_rows(
                invalid,
                repair_report.repaired.map({True: "repaired", False: "removed"}),
                "invalid_geometry",
                repair_report.invalid_reason,
            ),
        ],
        ignore_index=True,
    )


def change_rows(features, change, reason, detail) -> pd.DataFrame:
    attributes = pd.DataFrame(features.drop(columns=["geometry", "aoi_id"]))
    return pd.DataFrame(
        {
            "aoi_id": features.aoi_id,
            "change": change,
            "reason": reason,
            "detail": detail,
            "source_attributes": attributes.apply(lambda row: row.to_json(), axis=1),
        },
        index=features.index,
    )


def with_area_ha(features: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    geod = Geod(ellps="WGS84")
    return features.assign(
        area_ha=features.geometry.apply(
            lambda geometry: abs(geod.geometry_area_perimeter(geometry)[0]) / 10_000
        )
    )


def write_geoparquet(
    features: gpd.GeoDataFrame,
    uri: str,
    row_groups_uri: str,
    row_group_bytes: int = 2 * 2**20,
) -> str:
    """Sorted along a Hilbert curve by each feature's bounding box center, in
    row groups of roughly `row_group_bytes` of geometry, so reading the
    features in a bounding box only downloads the row groups near it. A
    second file maps each id to its row group, for reading features by id."""
    table = _geopandas_to_arrow(
        features.iloc[spatial_order(features)], index=False, write_covering_bbox=True
    )
    sizes = pc.binary_length(table["geometry"]).to_numpy()
    starts = row_group_starts(sizes, row_group_bytes)
    ends = starts[1:] + [len(table)]
    row_groups = np.zeros(len(table), dtype=np.int32)
    with pq.ParquetWriter(uri, table.schema) as writer:
        for group, (start, end) in enumerate(zip(starts, ends)):
            writer.write_table(table.slice(start, end - start))
            row_groups[start:end] = group
    index = pa.table({"aoi_id": table["aoi_id"], "row_group": row_groups})
    pq.write_table(index.sort_by("aoi_id"), row_groups_uri)
    return uri


def spatial_order(features: gpd.GeoDataFrame, order: int = 16) -> np.ndarray:
    """Row positions in Hilbert curve order of each bounding box's center, on
    a 2**order cell grid over longitude and latitude."""
    bounds = features.geometry.bounds
    cells = (1 << order) - 1
    longitude = (bounds.minx + bounds.maxx) / 2
    latitude = (bounds.miny + bounds.maxy) / 2
    columns = np.round((longitude + 180) / 360 * cells)
    rows = np.round((latitude + 90) / 180 * cells)
    return np.argsort(hilbert_index(columns, rows, order), kind="stable")


def row_group_starts(sizes: np.ndarray, row_group_bytes: int) -> list[int]:
    """First row of each group, starting a new group each time the running
    total of bytes passes another multiple of `row_group_bytes`."""
    group_numbers = np.cumsum(sizes) // row_group_bytes
    later_starts = np.flatnonzero(np.diff(group_numbers)) + 1
    return [0] + later_starts.tolist()


def write_csv(dataframe: pd.DataFrame, uri: str) -> str:
    dataframe.to_csv(uri, index=False)
    return uri
