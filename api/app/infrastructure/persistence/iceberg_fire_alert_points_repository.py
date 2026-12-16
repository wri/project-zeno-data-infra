from datetime import date
from typing import Callable, Sequence

import geopandas as gpd
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, In, LessThanOrEqual

from app.domain.repositories.aoi_geometry_repository import Bounds
from app.domain.repositories.fire_alert_points_repository import (
    FireAlertPointsRepository,
)

# The table stores FIRMS' one-letter confidence codes.
CONFIDENCE_CODES = {"low": "l", "nominal": "n", "high": "h"}
CONFIDENCE_NAMES = {code: name for name, code in CONFIDENCE_CODES.items()}
ALERT_COLUMNS = ("longitude", "latitude", "acq_date", "confidence")


class IcebergFireAlertPointsRepository(FireAlertPointsRepository):
    """Reads fire alert points from the Iceberg table the VIIRS pipeline
    appends to daily."""

    def __init__(self, catalog: Callable[[], Catalog], table_name: str):
        self.catalog = catalog
        self.table_name = table_name

    def read_alert_points(
        self,
        bounds: Bounds,
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> gpd.GeoDataFrame:
        west, south, east, north = bounds
        # The table is sorted by S2 cell, so file statistics on longitude and
        # latitude skip most files outside the bounds.
        row_filter = And(
            GreaterThanOrEqual("acq_date", start_date.isoformat()),
            LessThanOrEqual("acq_date", end_date.isoformat()),
            GreaterThanOrEqual("longitude", west),
            LessThanOrEqual("longitude", east),
            GreaterThanOrEqual("latitude", south),
            LessThanOrEqual("latitude", north),
            In("confidence", {CONFIDENCE_CODES[name] for name in confidences}),
        )
        alerts = (
            self.catalog()
            .load_table(self.table_name)
            .scan(row_filter=row_filter, selected_fields=ALERT_COLUMNS)
            .to_arrow()
        )
        # Three codes at most, so rename the categories rather than each row.
        confidence = (
            alerts["confidence"]
            .to_pandas()
            .astype("category")
            .cat.rename_categories(CONFIDENCE_NAMES)
        )
        return gpd.GeoDataFrame(
            {
                "alert_date": alerts["acq_date"].to_pandas(),
                "alert_confidence": confidence,
            },
            geometry=gpd.points_from_xy(
                alerts["longitude"].to_numpy(), alerts["latitude"].to_numpy()
            ),
            crs=4326,
        )
