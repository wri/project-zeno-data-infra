"""The display names of subscribed AOIs, by AOI type."""

from functools import partial
from typing import Callable

import pandas as pd
import pyarrow.dataset as ds
from prefect import task
from pyarrow import fs as pafs
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import In

from pipelines.aois.sources import aoi_geoparquet_uri_by_name
from pipelines.globals import GADM_AOIS_URI
from pipelines.utils import parse_s3_uri

# The GADM AOIs' own names at levels 1 to 5, from the GADM AOI dataset.
GADM_NAME_COLUMNS = ["name_1", "name_2", "name_3", "name_4", "name_5"]


def s3_dataset(uris: list[str]) -> ds.Dataset:
    """A pyarrow dataset of S3 parquet files. Opened in pyarrow's own S3
    filesystem, so that to_table can read just the rows matching its filter."""
    paths = ["/".join(parse_s3_uri(uri)) for uri in uris]
    return ds.dataset(paths, filesystem=pafs.S3FileSystem(region="us-east-1"))


def read_admin_aoi_names(aoi_ids: list[str]) -> dict[str, str]:
    """Display names like "Paraná, Brazil" for GADM aoi_ids."""
    table = s3_dataset([GADM_AOIS_URI]).to_table(
        columns=["aoi_id", "adm_level", "country", *GADM_NAME_COLUMNS],
        filter=ds.field("aoi_id").isin(aoi_ids),
    )
    return admin_aoi_names(table.to_pandas())


def admin_aoi_names(aois: pd.DataFrame) -> dict[str, str]:
    """Names of GADM AOIs, from the AOI itself up to its country, e.g. "Brazil",
    "Paraná, Brazil" or "Abatiá, Paraná, Brazil"."""
    names = {}
    for aoi in aois.itertuples():
        columns = [*reversed(GADM_NAME_COLUMNS[: aoi.adm_level]), "country"]
        names[aoi.aoi_id] = ", ".join(getattr(aoi, column) for column in columns)
    return names


def read_dataset_aoi_names(
    dataset: str, name_column: str, aoi_ids: list[str]
) -> dict[str, str]:
    """Read the names of an AOI dataset's aoi_ids from its GeoParquet's
    name_column."""
    aois = pd.read_parquet(
        aoi_geoparquet_uri_by_name(dataset),
        columns=["aoi_id", name_column],
        filters=[("aoi_id", "in", aoi_ids)],
    )
    return dict(zip(aois["aoi_id"], aois[name_column]))


def read_custom_aoi_names(aoi_ids: list[str]) -> dict[str, str]:
    """Read the names users gave their custom AOIs, as currently saved by the
    API."""
    table = load_catalog("aois").load_table("custom.custom_aois")
    rows = table.scan(
        row_filter=In("aoi_id", aoi_ids), selected_fields=("aoi_id", "name")
    ).to_arrow()
    return dict(zip(rows.column("aoi_id").to_pylist(), rows.column("name").to_pylist()))


# How each AOI type's names are read. These are the AOI types the emails cover.
AOI_NAME_READERS: dict[str, Callable[[list[str]], dict[str, str]]] = {
    "admin": read_admin_aoi_names,
    "custom": read_custom_aoi_names,
    "protected_area": partial(read_dataset_aoi_names, "wdpa", "name"),
    "key_biodiversity_area": partial(read_dataset_aoi_names, "kba", "natname"),
    "indigenous_land": partial(read_dataset_aoi_names, "landmark", "name"),
}


def read_names(aoi_ids_by_type: dict[str, list[str]]) -> dict[str, dict[str, str]]:
    """Read the display names of these AOIs by type, each from its type's name
    source. Ids are only unique within a type."""
    return {
        aoi_type: AOI_NAME_READERS[aoi_type](aoi_ids)
        for aoi_type, aoi_ids in aoi_ids_by_type.items()
    }


@task
def read_aoi_names_task(
    aoi_ids_by_type: dict[str, list[str]],
) -> dict[str, dict[str, str]]:
    return read_names(aoi_ids_by_type)
