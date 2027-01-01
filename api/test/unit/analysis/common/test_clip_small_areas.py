"""Areas about the size of a pixel, clipped by both of the clip functions."""

import dask.array as da
import numpy as np
import pytest
import rioxarray  # noqa: F401 — needed for .rio accessor
import xarray as xr
from shapely.geometry import box, mapping

from app.analysis.common.analysis import FeatureTooSmallError, clip_zarr_to_geojson
from app.domain.repositories.zarr_dataset_repository import ZarrDatasetRepository

PIXEL = 0.00025
LEFT, TOP = 10.0, 10.0
SIZE = 100


def _center(column, row):
    return LEFT + (column + 0.5) * PIXEL, TOP - (row + 0.5) * PIXEL


@pytest.fixture(params=["with_transform", "without_transform"])
def grid(request):
    x = LEFT + PIXEL * (np.arange(SIZE) + 0.5)
    y = TOP - PIXEL * (np.arange(SIZE) + 0.5)
    grid = xr.DataArray(
        da.ones((SIZE, SIZE), dtype=np.uint8, chunks=50),
        dims=("y", "x"),
        coords={"y": y, "x": x},
        name="band_data",
    ).rio.write_crs("EPSG:4326")
    if request.param == "with_transform":
        grid = grid.rio.write_transform(grid.rio.transform(recalc=True))
    return grid


def _clip_with_repository(grid, geometry):
    return ZarrDatasetRepository()._clip_xarr_to_geometry(grid, geometry)


def _clip_with_analysis(grid, geometry):
    return clip_zarr_to_geojson(grid.to_dataset(), mapping(geometry)).band_data


@pytest.fixture(params=[_clip_with_repository, _clip_with_analysis])
def clip(request):
    return request.param


def test_area_between_pixel_centers_is_too_small(grid, clip):
    x, y = _center(50, 50)
    area = box(x + 0.1 * PIXEL, y + 0.1 * PIXEL, x + 0.9 * PIXEL, y + 0.9 * PIXEL)

    with pytest.raises(FeatureTooSmallError):
        clip(grid, area)


def test_area_outside_of_the_grid_is_empty(grid, clip):
    assert clip(grid, box(50, 50, 50.0001, 50.0001)).size == 0


@pytest.mark.parametrize("columns, rows", [(1, 1), (1, 3), (3, 1), (2, 2)])
def test_area_a_few_pixels_wide_is_clipped(grid, clip, columns, rows):
    left, top = _center(50, 50)
    right, bottom = _center(50 + columns - 1, 50 + rows - 1)
    margin = 0.4 * PIXEL
    area = box(left - margin, bottom - margin, right + margin, top + margin)

    clipped = clip(grid, area)

    assert int((clipped == 1).sum()) == columns * rows
