from dataclasses import dataclass
from typing import Optional

from shapely.geometry import MultiPolygon

from app.domain.models.aoi_match import BoundingBox


@dataclass(frozen=True)
class CustomAoi:
    aoi_id: str
    geometry: MultiPolygon
    area_ha: float
    name: str
    user_id: str


@dataclass(frozen=True)
class CustomAoiGeometry:
    """A stored custom AOI's geometry, without its owner's details."""

    aoi_id: str
    geometry: MultiPolygon


@dataclass(frozen=True)
class CustomAoiSearchEntry:
    aoi_id: str
    name: str
    bbox: Optional[BoundingBox] = None
