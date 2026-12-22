from abc import ABC, abstractmethod
from datetime import date
from typing import Sequence

import geopandas as gpd
import pandas as pd

from app.domain.repositories.aoi_geometry_repository import Bounds

# Columns of read_alert_point_details: point latitude and longitude, alert_date
# (datetime.date), alert_time (UTC, HHMM), alert_confidence (low, nominal or
# high), fire radiative power (MW) and I-4 and I-5 brightness temperatures (K).
EXPORT_DETAIL_COLUMNS = [
    "lat",
    "lon",
    "alert_date",
    "alert_time",
    "alert_confidence",
    "frp",
    "bright_ti4",
    "bright_ti5",
]


class FireAlertPointsRepository(ABC):
    """Fire alert points, as stored: one row per detection."""

    @abstractmethod
    def read_alert_points(
        self,
        boxes: Sequence[Bounds],
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> gpd.GeoDataFrame:
        """Read the alerts in any of the boxes, dated start_date to end_date and of
        these confidences (low, nominal or high), as points in EPSG:4326 with
        alert_date and alert_confidence columns. Blocks while it reads."""

    @abstractmethod
    def read_alert_point_details(
        self,
        box: Bounds,
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> pd.DataFrame:
        """Read the alerts in the box, dated start_date to end_date and of these
        confidences, with every column an export writes
        (EXPORT_DETAIL_COLUMNS), in no particular order. Blocks while it reads."""
