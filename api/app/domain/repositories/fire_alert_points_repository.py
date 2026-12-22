from abc import ABC, abstractmethod
from datetime import date
from typing import Sequence

import geopandas as gpd

from app.domain.repositories.aoi_geometry_repository import Bounds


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
