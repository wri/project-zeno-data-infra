import geopandas as gpd
import pyarrow.parquet as pq
import pytest
from shapely.geometry import MultiPolygon, box

from app.infrastructure.persistence.geoparquet_intersecting_subregions import (
    GeoParquetIntersectingSubregions,
    hemisphere_bounds,
    overlapping_row_groups,
)


@pytest.fixture
def protected_areas_uri(tmp_path):
    uri = str(tmp_path / "wdpa.parquet")
    gpd.GeoDataFrame(
        {
            "aoi_id": ["inside", "border", "outside", "straddling"],
            "name": ["Inside", "Border", "Outside", "Straddling"],
            "area_ha": [1.0, 2.0, 3.0, 4.0],
        },
        geometry=[
            box(1, 1, 2, 2),
            box(10, 0, 11, 10),
            box(50, 50, 51, 51),
            box(8, 8, 12, 9),
        ],
        crs="EPSG:4326",
    ).to_parquet(uri, write_covering_bbox=True)
    return uri


@pytest.mark.asyncio
async def test_keeps_areas_inside_the_parent_only(protected_areas_uri):
    subregions = await GeoParquetIntersectingSubregions(
        protected_areas_uri, "protected_area", ("name",)
    ).within(box(0, 0, 10, 10))

    assert [subregion.aoi_id for subregion in subregions] == ["inside"]
    assert subregions[0].aoi_type == "protected_area"
    assert subregions[0].name == "Inside"
    assert subregions[0].bbox == (1.0, 1.0, 2.0, 2.0)


def test_a_parent_across_the_antimeridian_is_bounded_per_hemisphere():
    aleutians_and_alaska = MultiPolygon(
        [box(172, 51, 180, 53), box(-180, 51, -130, 71)]
    )

    assert hemisphere_bounds(aleutians_and_alaska) == [
        (-180.0, 51.0, -130.0, 71.0),
        (172.0, 51.0, 180.0, 53.0),
    ]


def test_a_parent_in_one_hemisphere_is_bounded_once():
    assert hemisphere_bounds(box(1, 2, 3, 4)) == [(1.0, 2.0, 3.0, 4.0)]


@pytest.mark.asyncio
async def test_keeps_areas_inside_a_parent_across_the_antimeridian(tmp_path):
    uri = str(tmp_path / "wdpa.parquet")
    gpd.GeoDataFrame(
        {
            "aoi_id": ["east", "west", "far"],
            "name": ["East", "West", "Far"],
            "area_ha": [1.0, 2.0, 3.0],
        },
        geometry=[box(175, 52, 176, 52.5), box(-150, 60, -149, 61), box(0, 52, 1, 53)],
        crs="EPSG:4326",
    ).to_parquet(uri, write_covering_bbox=True)
    parent = MultiPolygon([box(172, 51, 180, 53), box(-180, 51, -130, 71)])

    subregions = await GeoParquetIntersectingSubregions(
        uri, "protected_area", ("name",)
    ).within(parent)

    assert sorted(subregion.aoi_id for subregion in subregions) == ["east", "west"]


def test_only_row_groups_near_the_parent_are_chosen(tmp_path):
    uri = str(tmp_path / "wdpa.parquet")
    gpd.GeoDataFrame(
        {"aoi_id": ["near", "far"], "name": ["Near", "Far"], "area_ha": [1.0, 2.0]},
        geometry=[box(1, 1, 2, 2), box(50, 50, 51, 51)],
        crs="EPSG:4326",
    ).to_parquet(uri, write_covering_bbox=True, row_group_size=1)

    metadata = pq.ParquetFile(uri).metadata

    assert overlapping_row_groups(metadata, [(0, 0, 10, 10)]) == [0]
