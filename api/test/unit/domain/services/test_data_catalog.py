import pytest

from app.domain.models.pixel_encoding import PixelEncoding
from app.domain.models.raster_layout import RasterLayout
from app.domain.services.data_catalog import DataCatalog, UnknownCollectionError

FILES = {
    "tree_cover_loss": {
        "Dataset.tree_cover_loss": "s3://bucket/zarr/tcl/year.zarr",
        "admin_results_uri": "s3://bucket/zonal-statistics/admin-tcl.parquet",
    },
    "natural_lands": {
        "Dataset.natural_lands": "s3://bucket/zarr/natural_lands.zarr",
    },
    "land_cover_change": {
        "land_cover_zarr_uri": "s3://bucket/zarr/land_cover.zarr",
    },
}


OPEN_KWARGS = {"group": "otf", "storage_options": {"requester_pays": True}}
ROOT_OPEN_KWARGS = {"storage_options": {"requester_pays": True}}
ENCODINGS = {
    "tree_cover_loss": PixelEncoding(offset=2000, unit="year", nodata=0),
    "land_cover_zarr": PixelEncoding(classes={2: "Tree cover", 6: "Cropland"}),
}
LAYOUT = RasterLayout(
    dimensions={"band": 1, "y": 4, "x": 8},
    x_extent=(-180.0, 180.0),
    y_extent=(-90.0, 90.0),
    x_step=45.0,
    y_step=-45.0,
    data_type="uint8",
)


class FakeLayouts:
    def __init__(self, layout, readable_with=OPEN_KWARGS):
        self.layout_returned = layout
        self.readable_with = readable_with

    def layout(self, href, open_kwargs):
        if open_kwargs != self.readable_with:
            return None
        return self.layout_returned


def catalog(layout=LAYOUT, layouts=None):
    return DataCatalog(
        FILES,
        "http://api/v0/stac",
        layouts or FakeLayouts(layout),
        [OPEN_KWARGS, ROOT_OPEN_KWARGS],
        ENCODINGS,
    )


def test_the_catalog_links_a_collection_per_dataset():
    root = catalog().catalog()

    children = [link["href"] for link in root["links"] if link["rel"] == "child"]
    assert children == [
        "http://api/v0/stac/collections/tree_cover_loss",
        "http://api/v0/stac/collections/natural_lands",
        "http://api/v0/stac/collections/land_cover_change",
    ]


def test_a_collection_lists_its_zarr_inputs_and_precomputed_tables():
    assets = catalog().collection("tree_cover_loss")["assets"]

    assert assets["tree_cover_loss"]["href"] == "s3://bucket/zarr/tcl/year.zarr"
    assert assets["tree_cover_loss"]["type"] == "application/vnd+zarr"
    assert assets["admin_results"]["type"] == "application/vnd.apache.parquet"
    assert "precomputed" in assets["admin_results"]["roles"]


def test_an_unknown_collection_is_an_error():
    with pytest.raises(UnknownCollectionError):
        catalog().collection("nothing")


def test_a_raster_input_describes_its_size_and_how_to_open_it():
    asset = catalog().collection("tree_cover_loss")["assets"]["tree_cover_loss"]

    assert asset["proj:shape"] == [4, 8]
    assert asset["cube:dimensions"]["x"]["step"] == 45.0
    assert asset["xarray:open_kwargs"] == OPEN_KWARGS


def test_a_raster_whose_layout_cannot_be_read_is_still_listed():
    asset = catalog(layout=None).collection("tree_cover_loss")["assets"][
        "tree_cover_loss"
    ]

    assert asset["href"] == "s3://bucket/zarr/tcl/year.zarr"
    assert "proj:shape" not in asset


def test_a_zarr_is_described_with_the_first_way_it_opens():
    layouts = FakeLayouts(LAYOUT, readable_with=ROOT_OPEN_KWARGS)
    asset = catalog(layouts=layouts).collection("land_cover_change")["assets"][
        "land_cover_zarr"
    ]

    assert asset["xarray:open_kwargs"] == ROOT_OPEN_KWARGS
    assert asset["proj:shape"] == [4, 8]


def test_a_coded_raster_says_how_its_values_decode():
    collection = catalog().collection("tree_cover_loss")
    (band,) = collection["assets"]["tree_cover_loss"]["raster:bands"]

    assert band["offset"] == 2000
    assert band["nodata"] == 0


def test_a_class_raster_names_its_classes():
    asset = catalog().collection("land_cover_change")["assets"]["land_cover_zarr"]

    classes = asset["classification:classes"]
    assert {"value": 6, "name": "cropland", "description": "Cropland"} in classes


def test_labelled_dimensions_list_their_values():
    layout = RasterLayout(
        dimensions={"year": 2, "y": 4, "x": 8},
        x_extent=(-180.0, 180.0),
        y_extent=(-90.0, 90.0),
        x_step=45.0,
        y_step=-45.0,
        data_type="uint8",
        labels={"year": [2015, 2024]},
    )
    asset = catalog(layout).collection("land_cover_change")["assets"]["land_cover_zarr"]

    assert asset["cube:dimensions"]["year"]["values"] == [2015, 2024]


def test_each_variable_of_a_store_is_described():
    layout = RasterLayout(
        dimensions={"y": 4, "x": 8},
        x_extent=(-180.0, 180.0),
        y_extent=(-90.0, 90.0),
        x_step=45.0,
        y_step=-45.0,
        data_type="uint16",
        variables={"alert_date": "uint16", "confidence": "uint8"},
    )
    encodings = {
        "land_cover_zarr": PixelEncoding(
            variables={"alert_date": "Days since 2014-12-31"}
        )
    }
    catalog = DataCatalog(
        FILES,
        "http://api/v0/stac",
        FakeLayouts(layout),
        [OPEN_KWARGS],
        encodings,
    )

    asset = catalog.collection("land_cover_change")["assets"]["land_cover_zarr"]

    variables = asset["cube:variables"]
    assert variables["alert_date"]["description"] == "Days since 2014-12-31 (uint16)"
    assert variables["confidence"]["dimensions"] == ["y", "x"]
