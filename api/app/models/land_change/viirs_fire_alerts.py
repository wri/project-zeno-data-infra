from datetime import date, datetime
from typing import Annotated, ClassVar, List, Literal, Optional, Union, get_args

from pydantic import Field, PrivateAttr, field_validator, model_validator

from app.models.common.analysis import AnalysisErrorCode, AnalysisStatus, AnalyticsIn
from app.models.common.areas_of_interest import (
    AdminAreaOfInterest,
    CustomAreaOfInterest,
    SavedCustomAreaOfInterest,
)
from app.models.common.base import Response, StrictBaseModel

ANALYTICS_NAME = "viirs_fire_alerts"
AlertConfidence = Literal["low", "nominal", "high"]
CONFIDENCE_ORDER: tuple[AlertConfidence, ...] = get_args(AlertConfidence)
# Full YYYY-MM-DD dates only; year-only values are not accepted.
DATE_REGEX = r"^\d{4}-(0?[1-9]|1[012])-(0?[1-9]|[12][0-9]|3[01])$"
UNSUPPORTED_AREA_TYPE = (
    "VIIRS fire alerts support admin areas (GADM levels 0 to 2) and custom "
    "areas (custom_aoi or feature_collection)."
)


def parse_date(value: str) -> date:
    # strptime, not date.fromisoformat: DATE_REGEX allows unpadded months and
    # days (2026-8-1), which fromisoformat rejects.
    return datetime.strptime(value, "%Y-%m-%d").date()


class ViirsAdminAoi(AdminAreaOfInterest):
    max_admin_level: ClassVar[int] = 2


# Admin areas are read from precomputed counts; custom areas are counted on the
# fly from the alert points.
ViirsAoi = Union[ViirsAdminAoi, SavedCustomAreaOfInterest, CustomAreaOfInterest]
SUPPORTED_AREA_TYPES = tuple(
    aoi_model.model_fields["type"].default for aoi_model in get_args(ViirsAoi)
)


class ViirsFireAlertsAnalyticsIn(AnalyticsIn):
    _analytics_name: str = PrivateAttr(default=ANALYTICS_NAME)
    _version: str = PrivateAttr(default="v20261201")
    aoi: Annotated[ViirsAoi, Field(discriminator="type")] = Field(
        ...,
        title="AOI",
        description="AOI to count in.",
    )
    start_date: str = Field(
        ...,
        title="Start Date",
        description=(
            "Must be in YYYY-MM-DD date format. The counts cover the last 365 "
            "days; a start date before them is allowed, and the result's "
            "metadata states first_alert_date, where the counts begin."
        ),
        pattern=DATE_REGEX,
        examples=["2023-01-01"],
    )
    end_date: str = Field(
        ...,
        title="End Date",
        description=(
            "Must be in YYYY-MM-DD date format, on or after start_date. An end "
            "date after the data is allowed, and the result's metadata states "
            "latest_alert_date, where the counts end. Custom areas are counted "
            "over the same days."
        ),
        pattern=DATE_REGEX,
        examples=["2024-12-31"],
    )
    alert_confidence: List[AlertConfidence] = Field(
        default=["high"],
        min_length=1,
        title="Alert Confidence",
        description="Only count alerts of these confidence levels.",
    )

    @field_validator("aoi", mode="before")
    @classmethod
    def only_supported_area_types(cls, aoi):
        # Runs before the AOI's own validation, to replace Pydantic's
        # union error with what to do about it.
        if isinstance(aoi, dict) and aoi.get("type") not in SUPPORTED_AREA_TYPES:
            raise ValueError(UNSUPPORTED_AREA_TYPE)
        return aoi

    @field_validator("alert_confidence", mode="after")
    @classmethod
    def one_of_each_confidence_in_order(
        cls, levels: List[AlertConfidence]
    ) -> List[AlertConfidence]:
        # The levels are a set: order and repeats don't change the counts. So
        # write them one way, and requests for the same counts share a
        # thumbprint and a cached result.
        return [level for level in CONFIDENCE_ORDER if level in levels]

    @field_validator("start_date", "end_date", mode="after")
    @classmethod
    def is_a_calendar_date(cls, value: str) -> str:
        # DATE_REGEX checks the shape only, so 2026-02-30 gets this far. Without
        # this check it would fail later: in the router (a 500) or in DuckDB
        # (a failed analysis).
        try:
            parse_date(value)
        except ValueError:
            raise ValueError(f"{value} is not a valid calendar date") from None
        return value

    @model_validator(mode="after")
    def end_date_not_before_start_date(self) -> "ViirsFireAlertsAnalyticsIn":
        if parse_date(self.end_date) < parse_date(self.start_date):
            raise ValueError("end_date must be on or after start_date")
        return self


class ViirsFireAlertsAnalytics(StrictBaseModel):
    result: Optional[dict] = {  # column oriented for loading into a dataframe
        "aoi_id": ["BRA.14", "BRA.14", "BRA.14"],
        "aoi_type": ["admin", "admin", "admin"],
        "alert_date": ["2026-08-10", "2026-08-10", "2026-08-11"],
        "alert_confidence": ["high", "nominal", "high"],
        "alert_count": [3, 5, 1],
    }
    metadata: Optional[dict] = None
    message: Optional[str] = None
    # None while the analysis is stored but not yet started.
    status: Optional[AnalysisStatus] = None
    error_code: Optional[AnalysisErrorCode] = None

    model_config = {
        "from_attributes": True,
        "validate_by_name": True,
    }


class ViirsFireAlertsAnalyticsResponse(Response):
    data: ViirsFireAlertsAnalytics


class ViirsFireAlertsLatest(StrictBaseModel):
    alert_date: str = Field(
        ...,
        description="Latest date with any fire alert, in YYYY-MM-DD format.",
        examples=["2026-12-08"],
    )
    first_alert_date: str = Field(
        ...,
        description=(
            "First date with any fire alert, in YYYY-MM-DD format: where the "
            "counts begin. It moves forward daily with the rolling year."
        ),
        examples=["2025-12-09"],
    )
    version: str = Field(
        ...,
        description="Version of the fire alert counts the API is serving.",
        examples=["v20261208"],
    )


class ViirsFireAlertsLatestResponse(Response):
    data: ViirsFireAlertsLatest
