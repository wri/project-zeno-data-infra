from dataclasses import dataclass
from typing import Optional, Tuple

# xmin, ymin, xmax, ymax
BoundingBox = Tuple[float, float, float, float]


@dataclass(frozen=True)
class AoiMatch:
    """An AOI whose name matches a search."""

    aoi_type: str
    aoi_id: str
    name: str
    display_name: str
    bbox: Optional[BoundingBox] = None
