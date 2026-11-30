import re
from datetime import datetime, timezone
from typing import Any, Optional, Protocol

import pystac
from pystac.extensions.classification import (
    Classification,
    ClassificationExtension,
)
from pystac.extensions.datacube import DatacubeExtension, Dimension, Variable
from pystac.extensions.projection import ProjectionExtension
from pystac.extensions.raster import RasterBand, RasterExtension
from pystac.extensions.xarray_assets import XarrayAssetsExtension

from app.domain.models.pixel_encoding import PixelEncoding
from app.domain.models.raster_layout import RasterLayout

ZARR_MEDIA_TYPE = "application/vnd+zarr"


class UnknownCollectionError(KeyError):
    pass


class RasterLayouts(Protocol):
    def layout(self, href: str, open_kwargs: dict[str, Any]) -> Optional[RasterLayout]:
        """The raster's layout, or None when its metadata can't be read."""
        ...


class DataCatalog:
    """A STAC catalog of the files behind each dataset's analyses: the raster
    inputs analyses compute from and the tables of statistics precomputed for
    admin areas, so clients can read the data themselves."""

    def __init__(
        self,
        dataset_files: dict[str, dict[str, str]],
        base_url: str,
        raster_layouts: RasterLayouts,
        zarr_open_options: list[dict[str, Any]],
        pixel_encodings: dict[str, PixelEncoding],
    ):
        self.dataset_files = dataset_files
        self.base_url = base_url
        self.raster_layouts = raster_layouts
        self.zarr_open_options = zarr_open_options
        self.pixel_encodings = pixel_encodings

    def catalog(self) -> dict:
        root = pystac.Catalog(
            id="gnw-analytics",
            description=(
                "Data behind the analytics API, one collection per dataset. "
                "Assets are on S3 and need AWS credentials; buckets are "
                "requester pays."
            ),
        )
        for name in self.dataset_files:
            root.add_link(
                pystac.Link(
                    "child",
                    f"{self.base_url}/collections/{name}",
                    media_type=pystac.MediaType.JSON,
                    title=name,
                )
            )
        return root.to_dict(include_self_link=False, transform_hrefs=False)

    def collection(self, name: str) -> dict:
        if name not in self.dataset_files:
            raise UnknownCollectionError(name)
        collection = pystac.Collection(
            id=name,
            description=f"Files behind the {name} analyses.",
            extent=pystac.Extent(
                pystac.SpatialExtent([[-180.0, -90.0, 180.0, 90.0]]),
                pystac.TemporalExtent(
                    [[datetime(2000, 1, 1, tzinfo=timezone.utc), None]]
                ),
            ),
            license="other",
        )
        for key, href in self.dataset_files[name].items():
            asset = asset_for(href)
            collection.add_asset(asset_name(key), asset)
            if asset.media_type == ZARR_MEDIA_TYPE:
                encoding = self.pixel_encodings.get(asset_name(key), PixelEncoding())
                self.describe_raster(asset, encoding)
                self.describe_encoding(asset, asset_name(key))
        collection.add_link(pystac.Link("root", self.base_url, pystac.MediaType.JSON))
        return collection.to_dict(include_self_link=False, transform_hrefs=False)

    def describe_encoding(self, asset: pystac.Asset, name: str) -> None:
        encoding = self.pixel_encodings.get(name)
        if encoding is None:
            return
        if encoding.classes:
            ClassificationExtension.ext(asset, add_if_missing=True).classes = [
                Classification.create(
                    value=value, name=class_name(description), description=description
                )
                for value, description in encoding.classes.items()
            ]
        if encoding.offset is not None or encoding.unit is not None:
            band = RasterBand.create(
                offset=encoding.offset, unit=encoding.unit, nodata=encoding.nodata
            )
            RasterExtension.ext(asset, add_if_missing=True).bands = [band]

    def describe_raster(self, asset: pystac.Asset, encoding: PixelEncoding) -> None:
        """Adds the first way of opening a raster that can read its metadata,
        with its size and grid. Stores differ in which group holds the data."""
        for open_kwargs in self.zarr_open_options:
            layout = self.raster_layouts.layout(asset.href, open_kwargs)
            if layout is not None:
                XarrayAssetsExtension.ext(asset, add_if_missing=True).open_kwargs = (
                    open_kwargs
                )
                self.describe_layout(asset, layout, encoding)
                return

    def describe_layout(
        self, asset: pystac.Asset, layout: RasterLayout, encoding: PixelEncoding
    ) -> None:
        ProjectionExtension.ext(asset, add_if_missing=True).apply(
            code="EPSG:4326",
            shape=[layout.dimensions["y"], layout.dimensions["x"]],
        )
        DatacubeExtension.ext(asset, add_if_missing=True).apply(
            dimensions=datacube_dimensions(layout),
            variables=datacube_variables(layout, encoding),
        )


def class_name(description: str) -> str:
    return re.sub(r"[^0-9a-z]+", "_", description.lower()).strip("_")


def asset_name(key: str) -> str:
    return key.removeprefix("Dataset.").removesuffix("_uri")


def asset_for(href: str) -> pystac.Asset:
    if ".parquet" in href:
        return pystac.Asset(
            href,
            description=(
                "Statistics precomputed per admin area (GADM country, region "
                "and subregion). Query it with DuckDB or pandas."
            ),
            media_type="application/vnd.apache.parquet",
            roles=["data", "precomputed"],
        )
    return pystac.Asset(
        href,
        description=(
            "A global raster input, far too large to load whole (see "
            "proj:shape). Open it lazily with xarray.open_zarr(href, "
            "**xarray:open_kwargs), pick a variable from cube:variables "
            "(usually band_data) and clip to a bounding box with "
            ".sel(x=slice(...), y=slice(...)) before computing. Decode values "
            "with classification:classes or raster:bands. For totals by admin "
            "area, query the precomputed table instead."
        ),
        media_type=ZARR_MEDIA_TYPE,
        roles=["data"],
    )


def datacube_variables(
    layout: RasterLayout, encoding: PixelEncoding
) -> dict[str, Variable]:
    data_types = layout.variables or {"band_data": layout.data_type}
    variables = {}
    for name, data_type in data_types.items():
        meaning = encoding.variables.get(name, "Values")
        variables[name] = Variable(
            {
                "type": "data",
                "dimensions": list(layout.dimensions),
                "description": f"{meaning} ({data_type})",
            }
        )
    return variables


def datacube_dimensions(layout: RasterLayout) -> dict[str, Dimension]:
    dimensions = {
        "x": Dimension(
            {
                "type": "spatial",
                "axis": "x",
                "extent": list(layout.x_extent),
                "step": layout.x_step,
                "reference_system": 4326,
            }
        ),
        "y": Dimension(
            {
                "type": "spatial",
                "axis": "y",
                "extent": list(layout.y_extent),
                "step": layout.y_step,
                "reference_system": 4326,
            }
        ),
    }
    for name, size in layout.dimensions.items():
        if name in ("x", "y"):
            continue
        values = layout.labels.get(name, list(range(1, size + 1)))
        kind = "bands" if name == "band" else "other"
        dimensions[name] = Dimension({"type": kind, "values": values})
    return dimensions
