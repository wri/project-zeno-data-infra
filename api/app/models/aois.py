from typing import Annotated, Any, Dict, List, Literal, Optional, Union

from pydantic import Field, TypeAdapter

from .common.areas_of_interest import (
    GLOBAL_AOI_ID,
    AdminAreaOfInterest,
    ConcessionAreaOfInterest,
    ConcessionType,
    GlobalAreaOfInterest,
    IndigenousAreaOfInterest,
    KeyBiodiversityAreaOfInterest,
    ProtectedAreaOfInterest,
    SavedCustomAreaOfInterest,
)
from .common.base import Response, StrictBaseModel

AoiType = Union[
    Literal[
        "admin",
        "key_biodiversity_area",
        "protected_area",
        "indigenous_land",
        "custom_aoi",
        "global",
    ],
    ConcessionType,
]
SearchableAoiType = Literal[
    "admin",
    "key_biodiversity_area",
    "protected_area",
    "indigenous_land",
    "custom_aoi",
    "global",
]

aoi_by_type = TypeAdapter(
    Annotated[
        Union[
            AdminAreaOfInterest,
            KeyBiodiversityAreaOfInterest,
            ProtectedAreaOfInterest,
            IndigenousAreaOfInterest,
            SavedCustomAreaOfInterest,
            ConcessionAreaOfInterest,
        ],
        Field(discriminator="type"),
    ]
)


def aoi_from_path(aoi_type: str, aoi_id: str):
    """The area an `/{aoi_type}/{aoi_id}` path names. The world's only id is
    global.

    Raises:
        ValueError: When the id is not valid for the type.
    """
    if aoi_type == "global":
        if aoi_id != GLOBAL_AOI_ID:
            raise ValueError(f"The world's id is {GLOBAL_AOI_ID}")
        return GlobalAreaOfInterest()
    return aoi_by_type.validate_python({"type": aoi_type, "ids": [aoi_id]})


class AoiMatchOut(StrictBaseModel):
    aoi_type: SearchableAoiType
    aoi_id: str
    name: str
    display_name: str
    bbox: Optional[List[float]] = Field(
        None, description="The AOI's bounding box as [xmin, ymin, xmax, ymax]."
    )


class AoiSearchResponse(Response):
    data: List[AoiMatchOut]


class AoiSubregionOut(StrictBaseModel):
    aoi_type: AoiType
    aoi_id: str
    name: Optional[str]
    bbox: Optional[List[float]] = Field(
        None, description="The AOI's bounding box as [xmin, ymin, xmax, ymax]."
    )


class AoiSubregionsResponse(Response):
    total: int = Field(..., description="How many subregions there are in all.")
    next_offset: Optional[int] = Field(
        None, description="The offset of the next page; null on the last page."
    )
    data: List[AoiSubregionOut]


class AoiFeature(StrictBaseModel):
    type: Literal["Feature"] = "Feature"
    id: str
    geometry: Dict[str, Any]
    properties: Dict[str, Any]


class AoiFeatureResponse(Response):
    data: AoiFeature
