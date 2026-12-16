from abc import ABC, abstractmethod
from datetime import date
from typing import Sequence

import pandas as pd

from app.domain.repositories.aoi_geometry_repository import Bounds


class FireAlertPointsRepository(ABC):
    """Fire alert points, as stored: one row per detection."""

    @abstractmethod
    def read_alert_points(
        self,
        bounds: Bounds,
        start_date: date,
        end_date: date,
        confidences: Sequence[str],
    ) -> pd.DataFrame:
        """Read the points in the bounds, dated start_date to end_date and of
        these confidences (low, nominal or high), as longitude, latitude,
        alert_date and alert_confidence columns. Blocks while it reads."""
