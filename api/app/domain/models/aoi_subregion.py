from dataclasses import dataclass
from typing import Optional

from app.domain.models.aoi_match import BoundingBox


@dataclass(frozen=True)
class AoiSubregion:
    """An AOI that lies within another AOI."""

    aoi_type: str
    aoi_id: str
    name: Optional[str]
    area_ha: float
    bbox: Optional[BoundingBox] = None
