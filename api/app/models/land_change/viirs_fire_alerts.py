from datetime import date, datetime
from typing import Annotated, ClassVar, List, Literal, Optional, Union, get_args

from pydantic import Field, PrivateAttr, field_validator, model_validator

from app.models.common.analysis import AnalysisStatus, AnalyticsIn
from app.models.common.areas_of_interest import (
    AdminAreaOfInterest,
    CustomAreaOfInterest,
    IndigenousAreaOfInterest,
    KeyBiodiversityAreaOfInterest,
    ProtectedAreaOfInterest,
    SavedCustomAreaOfInterest,
)
from app.models.common.base import Response, StrictBaseModel

ANALYTICS_NAME = "viirs_fire_alerts"
POINTS_EXPORT_ANALYTICS_NAME = "viirs_fire_alerts_points_export"
AlertConfidence = Literal["low", "nominal", "high"]
CONFIDENCE_ORDER: tuple[AlertConfidence, ...] = get_args(AlertConfidence)
# Full YYYY-MM-DD dates only; year-only values are not accepted.
DATE_REGEX = r"^\d{4}-(0?[1-9]|1[012])-(0?[1-9]|[12][0-9]|3[01])$"
UNSUPPORTED_AREA_TYPE = (
    "VIIRS fire alerts support admin areas (GADM levels 0 to 2), protected, "
    "key biodiversity and indigenous areas, and custom areas (custom_aoi or "
    "feature_collection)."
)


def parse_date(value: str) -> date:
    # strptime, not date.fromisoformat: DATE_REGEX allows unpadded months and
    # days (2026-8-1), which fromisoformat rejects.
    return datetime.strptime(value, "%Y-%m-%d").date()


class ViirsAdminAoi(AdminAreaOfInterest):
    max_admin_level: ClassVar[int] = 2


# Admin areas are read from precomputed counts; the others are counted on the
# fly from the alert points.
ViirsAoi = Union[
    ViirsAdminAoi,
    SavedCustomAreaOfInterest,
    CustomAreaOfInterest,
    ProtectedAreaOfInterest,
    KeyBiodiversityAreaOfInterest,
    IndigenousAreaOfInterest,
]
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
            "latest_alert_date, where the counts end. Every area type is "
            "counted over the same days."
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


# The export reads the raw points, so it takes any area whose geometry can be
# loaded, as the integrated alerts export does; drawn areas aren't saved, so
# there is no id to name the file for.
ViirsPointsExportAoi = Union[
    AdminAreaOfInterest,
    SavedCustomAreaOfInterest,
    ProtectedAreaOfInterest,
    KeyBiodiversityAreaOfInterest,
    IndigenousAreaOfInterest,
]


class ViirsFireAlertsPointsExportIn(AnalyticsIn):
    _analytics_name: str = PrivateAttr(default=POINTS_EXPORT_ANALYTICS_NAME)
    _version: str = PrivateAttr(default="v20261201")
    aoi: Annotated[ViirsPointsExportAoi, Field(discriminator="type")] = Field(
        ...,
        title="AOI",
        description=(
            "Admin, saved custom, protected, key biodiversity or indigenous area "
            "to list detections in, one per request: one id in `ids`."
        ),
    )
    start_date: Optional[str] = Field(
        default=None,
        title="Start Date",
        description=(
            "Must be in YYYY-MM-DD date format. Only the last 365 days of "
            "detections are served (see the result metadata), so earlier dates "
            "are left out. Defaults to the first served date."
        ),
        pattern=DATE_REGEX,
        examples=["2026-08-01"],
    )
    end_date: Optional[str] = Field(
        default=None,
        title="End Date",
        description=(
            "Must be in YYYY-MM-DD date format. Defaults to the latest complete "
            "day of detections."
        ),
        pattern=DATE_REGEX,
        examples=["2026-08-31"],
    )
    alert_confidence: Optional[List[AlertConfidence]] = Field(
        default=None,
        min_length=1,
        title="Alert Confidence",
        description="Only list detections of these confidence levels. Defaults to all.",
    )
    format: Literal["csv", "shp"] = Field(
        ...,
        title="Format",
        description=(
            "csv: one row per detection with columns lat, lon, alert_date, "
            "alert_time (UTC, HHMM), alert_confidence, frp (fire radiative "
            "power, MW), bright_ti4 and bright_ti5 (brightness temperatures, "
            "K). shp: a zipped point shapefile (EPSG:4326) with the same "
            "attributes, alert_confidence renamed to confidence to fit "
            "shapefile limits."
        ),
    )

    @field_validator("alert_confidence", mode="after")
    @classmethod
    def one_of_each_confidence_in_order(
        cls, levels: Optional[List[AlertConfidence]]
    ) -> Optional[List[AlertConfidence]]:
        # As for the counts: requests for the same detections share a
        # thumbprint and a cached file.
        if levels is None:
            return None
        return [level for level in CONFIDENCE_ORDER if level in levels]

    @field_validator("start_date", "end_date", mode="after")
    @classmethod
    def is_a_calendar_date(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        try:
            parse_date(value)
        except ValueError:
            raise ValueError(f"{value} is not a valid calendar date") from None
        return value

    @model_validator(mode="after")
    def end_date_not_before_start_date(self) -> "ViirsFireAlertsPointsExportIn":
        if (
            self.start_date is not None
            and self.end_date is not None
            and parse_date(self.end_date) < parse_date(self.start_date)
        ):
            raise ValueError("end_date must be on or after start_date")
        return self

    @model_validator(mode="after")
    def one_aoi(self) -> "ViirsFireAlertsPointsExportIn":
        if len(self.aoi.ids) > 1:
            raise ValueError(
                "The points export takes 1 AOI per request for now: send one id."
            )
        return self


class ViirsFireAlertsPointsExport(StrictBaseModel):
    result: Optional[dict] = {
        "download_url": "https://gnw-analytics-api-analysis-results.s3.amazonaws.com/",
        "filename": "viirs_fire_alerts_BRA.14_2026-08-01_2026-08-31.csv",
        "format": "csv",
        "point_count": 1532,
    }
    metadata: Optional[dict] = None
    message: Optional[str] = None
    status: AnalysisStatus

    model_config = {
        "from_attributes": True,
        "validate_by_name": True,
    }


class ViirsFireAlertsPointsExportResponse(Response):
    data: ViirsFireAlertsPointsExport
