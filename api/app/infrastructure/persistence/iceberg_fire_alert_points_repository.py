from datetime import date
from functools import reduce
from typing import Callable, Sequence

import geopandas as gpd
import pandas as pd
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    In,
    LessThanOrEqual,
    Or,
)

from app.domain.repositories.aoi_geometry_repository import Bounds
from app.domain.repositories.fire_alert_points_repository import (
    EXPORT_DETAIL_COLUMNS,
    FireAlertPointsRepository,
)

# The table stores FIRMS' one-letter confidence codes.
CONFIDENCE_CODES = {"low": "l", "nominal": "n", "high": "h"}
CONFIDENCE_NAMES = {code: name for name, code in CONFIDENCE_CODES.items()}
ICEBERG_ALERT_COLUMNS = ("longitude", "latitude", "acq_date", "confidence")
ICEBERG_DETAIL_COLUMNS = ICEBERG_ALERT_COLUMNS + (
    "acq_time",
    "frp",
    "bright_ti4",
    "bright_ti5",
)


class IcebergFireAlertPointsRepository(FireAlertPointsRepository):
    """Reads fire alert points from the Iceberg table the VIIRS pipeline
    appends to daily."""

    def __init__(self, catalog: Callable[[], Catalog], table_name: str):
        self.catalog = catalog
        self.table_name = table_name

    def read_alert_points(
        self,
        boxes: Sequence[Bounds],
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> gpd.GeoDataFrame:
        alerts = self.scan(
            boxes, start_date, end_date, confidences, ICEBERG_ALERT_COLUMNS
        )
        return gpd.GeoDataFrame(
            {
                "alert_date": alerts["acq_date"].to_pandas(),
                "alert_confidence": confidence_names(alerts),
            },
            geometry=gpd.points_from_xy(
                alerts["longitude"].to_numpy(), alerts["latitude"].to_numpy()
            ),
            crs=4326,
        )

    def read_alert_point_details(
        self,
        box: Bounds,
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> pd.DataFrame:
        alerts = self.scan(
            [box], start_date, end_date, confidences, ICEBERG_DETAIL_COLUMNS
        )
        details = pd.DataFrame(
            {
                "lat": alerts["latitude"].to_numpy(),
                "lon": alerts["longitude"].to_numpy(),
                "alert_date": alerts["acq_date"].to_pandas(),
                # FIRMS gives HHMM, but archived rows may have lost the
                # leading zeros of an early time.
                "alert_time": alerts["acq_time"].to_pandas().str.zfill(4),
                "alert_confidence": confidence_names(alerts),
                "frp": alerts["frp"].to_pandas(),
                "bright_ti4": alerts["bright_ti4"].to_pandas(),
                "bright_ti5": alerts["bright_ti5"].to_pandas(),
            }
        )
        return details[EXPORT_DETAIL_COLUMNS]

    def scan(
        self,
        boxes: Sequence[Bounds],
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
        columns: Sequence[str],
    ) -> pa.Table:
        """Read these columns of the alerts in any of the boxes, dated
        start_date to end_date and of these confidences."""
        # One box per area, so far-apart areas don't load the points between
        # them.
        row_filter = And(
            GreaterThanOrEqual("acq_date", start_date.isoformat()),
            LessThanOrEqual("acq_date", end_date.isoformat()),
            reduce(Or, [box_filter(box) for box in boxes]),
            In("confidence", {CONFIDENCE_CODES[name] for name in confidences}),
        )
        return (
            self.catalog()
            .load_table(self.table_name)
            .scan(row_filter=row_filter, selected_fields=tuple(columns))
            .to_arrow()
        )


def confidence_names(alerts: pa.Table) -> pd.Series:
    """The alerts' confidence codes as names (low, nominal or high)."""
    # Three codes at most, so rename the categories rather than each row.
    return (
        alerts["confidence"]
        .to_pandas()
        .astype("category")
        .cat.rename_categories(CONFIDENCE_NAMES)
    )


def box_filter(box: Bounds) -> BooleanExpression:
    """Select the points inside a longitude/latitude box."""
    west, south, east, north = box
    return And(
        GreaterThanOrEqual("longitude", west),
        LessThanOrEqual("longitude", east),
        GreaterThanOrEqual("latitude", south),
        LessThanOrEqual("latitude", north),
    )
