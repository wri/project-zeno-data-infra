from typing import Annotated, List, Optional, Union

from pydantic import Field, PrivateAttr

from app.models.common.analysis import AnalysisErrorCode, AnalysisStatus, AnalyticsIn
from app.models.common.areas_of_interest import (
    AdminAreaOfInterest,
    ConcessionAreaOfInterest,
    CustomAreaOfInterest,
    GlobalAreaOfInterest,
    IndigenousAreaOfInterest,
    KeyBiodiversityAreaOfInterest,
    ProtectedAreaOfInterest,
)
from app.models.common.base import Response, StrictBaseModel

ANALYTICS_NAME = "land_cover_change"

AoiUnion = Union[
    AdminAreaOfInterest,
    ProtectedAreaOfInterest,
    ConcessionAreaOfInterest,
    KeyBiodiversityAreaOfInterest,
    IndigenousAreaOfInterest,
    CustomAreaOfInterest,
    GlobalAreaOfInterest,
]


class LandCoverChangeAnalyticsIn(AnalyticsIn):
    _analytics_name: str = PrivateAttr(default=ANALYTICS_NAME)
    _version: str = PrivateAttr(default="v20250911")
    aoi: Annotated[AoiUnion, Field(discriminator="type")] = Field(
        ...,
        title="AOI",
        description="AOI to calculate in.",
    )


class LandCoverChangeResult(StrictBaseModel):
    aoi_id: List[str]
    aoi_type: List[str]
    land_cover_class_start: List[str]
    land_cover_class_end: List[str]
    area_ha: List[float]


class LandCoverChangeAnalytics(StrictBaseModel):
    result: Optional[LandCoverChangeResult] = None
    metadata: Optional[dict] = None
    message: Optional[str] = None
    status: Optional[AnalysisStatus] = None
    error_code: Optional[AnalysisErrorCode] = None

    model_config = {
        "from_attributes": True,
        "validate_by_name": True,
    }


class LandCoverChangeAnalyticsResponse(Response):
    data: LandCoverChangeAnalytics
