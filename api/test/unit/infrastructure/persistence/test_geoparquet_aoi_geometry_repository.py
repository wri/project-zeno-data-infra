import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely.geometry import box

from app.infrastructure.persistence.geoparquet_aoi_geometry_repository import (
    GeoParquetAoiGeometryRepository,
)
from app.models.common.areas_of_interest import (
    AdminAreaOfInterest,
    ProtectedAreaOfInterest,
)


@pytest.fixture
def geoparquet_uri(tmp_path):
    uri = str(tmp_path / "aois.parquet")
    gpd.GeoDataFrame(
        {"aoi_id": ["1", "2", "3"], "area_ha": [10.0, 20.0, 30.0]},
        geometry=[box(0, 0, 1, 1), box(0, 0, 2, 2), box(0, 0, 3, 3)],
        crs="EPSG:4326",
    ).to_parquet(uri, write_covering_bbox=True, row_group_size=1)
    return uri


@pytest.mark.asyncio
async def test_geometries_are_returned_in_requested_order(geoparquet_uri):
    repository = GeoParquetAoiGeometryRepository(geoparquet_uri)

    geometries, areas_ha = await repository.load(
        ProtectedAreaOfInterest(ids=["3", "1"])
    )

    assert [geometry.area for geometry in geometries] == [9.0, 1.0]
    assert areas_ha == [30.0, 10.0]


@pytest.mark.asyncio
async def test_unknown_ids_raise(geoparquet_uri):
    repository = GeoParquetAoiGeometryRepository(geoparquet_uri)

    with pytest.raises(ValueError, match="99"):
        await repository.load(ProtectedAreaOfInterest(ids=["1", "99"]))


@pytest.mark.asyncio
async def test_bounds_are_read_without_geometries(geoparquet_uri):
    repository = GeoParquetAoiGeometryRepository(geoparquet_uri)

    bounds = await repository.bounds(ProtectedAreaOfInterest(ids=["3", "1"]))

    assert bounds == [(0, 0, 3, 3), (0, 0, 1, 1)]


@pytest.fixture
def indexed_geoparquet(tmp_path):
    uri = str(tmp_path / "aois.parquet")
    gpd.GeoDataFrame(
        {"aoi_id": ["2", "3", "1"], "area_ha": [20.0, 30.0, 10.0]},
        geometry=[box(0, 0, 2, 2), box(0, 0, 3, 3), box(0, 0, 1, 1)],
        crs="EPSG:4326",
    ).to_parquet(uri, write_covering_bbox=True, row_group_size=1)
    index_uri = str(tmp_path / "aoi_row_groups.parquet")
    pq.write_table(
        pa.table({"aoi_id": ["1", "2", "3"], "row_group": [2, 0, 1]}), index_uri
    )
    return uri, index_uri


@pytest.mark.asyncio
async def test_indexed_geometries_are_returned_in_requested_order(indexed_geoparquet):
    repository = GeoParquetAoiGeometryRepository(*indexed_geoparquet)

    geometries, areas_ha = await repository.load(
        ProtectedAreaOfInterest(ids=["3", "1"])
    )

    assert [geometry.area for geometry in geometries] == [9.0, 1.0]
    assert areas_ha == [30.0, 10.0]


@pytest.mark.asyncio
async def test_ids_missing_from_the_index_raise(indexed_geoparquet):
    repository = GeoParquetAoiGeometryRepository(*indexed_geoparquet)

    with pytest.raises(ValueError, match="99"):
        await repository.load(ProtectedAreaOfInterest(ids=["1", "99"]))


@pytest.mark.asyncio
async def test_indexed_bounds(indexed_geoparquet):
    repository = GeoParquetAoiGeometryRepository(*indexed_geoparquet)

    bounds = await repository.bounds(ProtectedAreaOfInterest(ids=["2"]))

    assert bounds == [(0, 0, 2, 2)]


@pytest.mark.asyncio
async def test_names_are_the_deepest_level_named(tmp_path):
    uri = str(tmp_path / "gadm.parquet")
    gpd.GeoDataFrame(
        {
            "aoi_id": ["BRA", "BRA.14"],
            "area_ha": [1.0, 2.0],
            "country": ["Brazil", "Brazil"],
            "name_1": [None, "Pará"],
        },
        geometry=[box(0, 0, 1, 1)] * 2,
        crs="EPSG:4326",
    ).to_parquet(uri, write_covering_bbox=True)
    repository = GeoParquetAoiGeometryRepository(
        uri, name_columns=("country", "name_1")
    )

    names = await repository.names(AdminAreaOfInterest(ids=["BRA.14", "BRA"]))

    assert names == ["Pará", "Brazil"]
