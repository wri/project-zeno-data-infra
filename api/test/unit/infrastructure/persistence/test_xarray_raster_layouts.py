import numpy as np
import xarray as xr

from app.infrastructure.persistence.xarray_raster_layouts import XarrayRasterLayouts


def test_reads_a_zarr_layout_without_its_pixels(tmp_path):
    href = str(tmp_path / "raster.zarr")
    band_data = xr.DataArray(
        np.zeros((1, 2, 4), dtype="uint8"),
        dims=("band", "y", "x"),
        coords={"band": [1], "y": [45.0, -45.0], "x": [-135.0, -45.0, 45.0, 135.0]},
        name="band_data",
    )
    band_data.to_dataset().to_zarr(href, group="otf")

    layout = XarrayRasterLayouts().layout(href, {"group": "otf"})

    assert layout.dimensions == {"band": 1, "y": 2, "x": 4}
    assert layout.x_step == 90.0
    assert layout.data_type == "uint8"


def test_a_zarr_that_cannot_be_opened_has_no_layout(tmp_path):
    layout = XarrayRasterLayouts().layout(str(tmp_path / "missing.zarr"), {})

    assert layout is None


def test_reads_the_labels_of_non_spatial_dimensions(tmp_path):
    href = str(tmp_path / "raster.zarr")
    band_data = xr.DataArray(
        np.zeros((2, 2, 4), dtype="uint8"),
        dims=("year", "y", "x"),
        coords={
            "year": [2015, 2024],
            "y": [45.0, -45.0],
            "x": [-135.0, -45.0, 45.0, 135.0],
        },
        name="band_data",
    )
    band_data.to_dataset().to_zarr(href)

    layout = XarrayRasterLayouts().layout(href, {})

    assert layout.labels == {"year": [2015, 2024]}


def test_a_zarr_read_one_way_is_not_assumed_readable_another(tmp_path):
    href = str(tmp_path / "raster.zarr")
    band_data = xr.DataArray(
        np.zeros((1, 2, 4), dtype="uint8"),
        dims=("band", "y", "x"),
        coords={"band": [1], "y": [45.0, -45.0], "x": [-135.0, -45.0, 45.0, 135.0]},
        name="band_data",
    )
    band_data.to_dataset().to_zarr(href)
    layouts = XarrayRasterLayouts()

    layouts.layout(href, {})

    assert layouts.layout(href, {"group": "otf"}) is None


def test_reads_every_variable_of_a_store_without_band_data(tmp_path):
    href = str(tmp_path / "alerts.zarr")
    grid = {"y": [45.0, -45.0], "x": [-135.0, -45.0, 45.0, 135.0]}
    store = xr.Dataset(
        {
            "alert_date": (("y", "x"), np.zeros((2, 4), dtype="uint16")),
            "confidence": (("y", "x"), np.zeros((2, 4), dtype="uint8")),
        },
        coords=grid,
    )
    store.to_zarr(href)

    layout = XarrayRasterLayouts().layout(href, {})

    assert layout.dimensions == {"y": 2, "x": 4}
    assert layout.variables == {"alert_date": "uint16", "confidence": "uint8"}
