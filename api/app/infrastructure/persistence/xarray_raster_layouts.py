import json
import logging
from typing import Any, Optional

import xarray as xr

from app.domain.models.raster_layout import RasterLayout


class XarrayRasterLayouts:
    """Reads raster layouts from Zarr metadata and coordinates, never the
    pixels, remembering them since stores are versioned."""

    def __init__(self):
        self.layouts: dict[tuple[str, str], RasterLayout] = {}

    def layout(self, href: str, open_kwargs: dict[str, Any]) -> Optional[RasterLayout]:
        key = (href, json.dumps(open_kwargs, sort_keys=True))
        if key not in self.layouts:
            try:
                self.layouts[key] = read_layout(href, open_kwargs)
            except Exception:
                logging.warning({"event": "raster_layout_unreadable", "href": href})
                return None
        return self.layouts[key]


def read_layout(href: str, open_kwargs: dict[str, Any]) -> RasterLayout:
    store = xr.open_zarr(href, **open_kwargs)
    variables = gridded_variables(store)
    band_data = store[next(iter(variables))]
    x = band_data["x"].values
    y = band_data["y"].values
    return RasterLayout(
        dimensions={str(name): int(size) for name, size in band_data.sizes.items()},
        x_extent=(float(x.min()), float(x.max())),
        y_extent=(float(y.min()), float(y.max())),
        x_step=float(x[1] - x[0]),
        y_step=float(y[1] - y[0]),
        data_type=str(band_data.dtype),
        labels=non_spatial_labels(band_data),
        variables=variables,
    )


def gridded_variables(store: xr.Dataset) -> dict[str, str]:
    """The store's variables on the x/y grid, band_data first when present."""
    variables = {}
    for name in sorted(store.data_vars, key=lambda name: name != "band_data"):
        if {"x", "y"} <= set(store[name].dims):
            variables[str(name)] = str(store[name].dtype)
    return variables


def non_spatial_labels(band_data: xr.DataArray) -> dict[str, list]:
    labels = {}
    for name in band_data.dims:
        if name not in ("x", "y") and name in band_data.coords:
            labels[str(name)] = band_data[name].values.tolist()
    return labels
