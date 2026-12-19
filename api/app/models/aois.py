from enum import Enum
from typing import Annotated, Any, Dict, List, Literal, Optional, Tuple, Union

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


class SubregionType(str, Enum):
    """The type of AOI to list. `admin` is the next admin level down;
    `admin_1` to `admin_5` are that admin level."""

    admin = "admin"
    admin_1 = "admin_1"
    admin_2 = "admin_2"
    admin_3 = "admin_3"
    admin_4 = "admin_4"
    admin_5 = "admin_5"
    key_biodiversity_area = "key_biodiversity_area"
    protected_area = "protected_area"
    indigenous_land = "indigenous_land"
    oil_palm_concession = "oil_palm_concession"
    rspo_oil_palm_concession = "rspo_oil_palm_concession"
    logging_concession = "logging_concession"
    mining_concession = "mining_concession"
    wood_fiber_concession = "wood_fiber_concession"


def subregion_type_and_level(
    subregion_type: SubregionType,
) -> Tuple[str, Optional[int]]:
    """The AOI type a subregion type names, and its admin level if it names
    one: `admin_2` is admin level 2."""
    aoi_type, _, level = subregion_type.value.partition("_")
    if aoi_type == "admin" and level:
        return "admin", int(level)
    return subregion_type.value, None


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
