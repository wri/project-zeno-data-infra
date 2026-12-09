from typing import List, Literal

from pydantic import Field, PrivateAttr

from app.models.common.analysis import AnalyticsIn
from app.models.common.areas_of_interest import AdminAreaOfInterest

ANALYTICS_NAME = "viirs_fire_alerts"
AlertConfidence = Literal["low", "nominal", "high"]
# Full YYYY-MM-DD dates only; year-only values are not accepted.
DATE_REGEX = r"^\d{4}-(0?[1-9]|1[012])-(0?[1-9]|[12][0-9]|3[01])$"


class ViirsAdminAoi(AdminAreaOfInterest):
    max_admin_level = 2


class ViirsFireAlertsAnalyticsIn(AnalyticsIn):
    _analytics_name: str = PrivateAttr(default=ANALYTICS_NAME)
    _version: str = PrivateAttr(default="v20261201")
    aoi: ViirsAdminAoi = Field(
        ...,
        title="AOI",
        description="AOI to count in.",
    )
    start_date: str = Field(
        ...,
        title="Start Date",
        description="Must be in YYYY-MM-DD date format.",
        pattern=DATE_REGEX,
        examples=["2023-01-01"],
    )
    end_date: str = Field(
        ...,
        title="End Date",
        description="Must be in YYYY-MM-DD date format.",
        pattern=DATE_REGEX,
        examples=["2024-12-31"],
    )
    alert_confidence: List[AlertConfidence] = Field(
        default=["high"],
        min_length=1,
        title="Alert Confidence",
        description="Only count alerts of these confidence levels.",
    )
