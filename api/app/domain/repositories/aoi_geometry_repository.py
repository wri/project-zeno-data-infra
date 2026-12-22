from abc import ABC, abstractmethod
from typing import List, Optional, Tuple

from shapely.geometry.base import BaseGeometry

from app.models.common.areas_of_interest import AreaOfInterest

# min longitude, min latitude, max longitude, max latitude
Bounds = Tuple[float, float, float, float]


class AoiGeometryRepository(ABC):
    @abstractmethod
    async def load(self, aoi: AreaOfInterest) -> Tuple[List[BaseGeometry], List[float]]:
        """Return the geometries and areas (ha) of an AOI's features, in the
        order of its ids."""

    async def bounds(self, aoi: AreaOfInterest) -> List[Bounds]:
        """Return the bounding box of each of an AOI's features, in the order of
        its ids. Sources that store bounding boxes can read them without
        loading geometries."""
        geometries, _ = await self.load(aoi)
        return [geometry.bounds for geometry in geometries]

    async def names(self, aoi: AreaOfInterest) -> List[Optional[str]]:
        """Return the name of each of an AOI's features, in the order of its
        ids. Sources without names return None for each."""
        return [None] * len(aoi.ids)


class AoiNotFoundError(ValueError):
    """Raised when requested AOI ids don't exist in the geometry source."""
