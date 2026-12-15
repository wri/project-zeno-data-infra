import pandas as pd
import pyarrow.parquet as pq

BOUNDS = ("xmin", "ymin", "xmax", "ymax")


def read_aoi_attributes(uri: str) -> pd.DataFrame:
    """Every column of an AOI GeoParquet except its geometry, with its bounding
    box as a list of [xmin, ymin, xmax, ymax]."""
    columns = [name for name in pq.read_schema(uri).names if name != "geometry"]
    attributes = pq.read_table(uri, columns=columns).to_pandas()
    attributes["bbox"] = attributes["bbox"].map(bounds)
    return attributes


def bounds(bbox: dict | None) -> list[float] | None:
    if bbox is None:
        return None
    return [bbox[edge] for edge in BOUNDS]
