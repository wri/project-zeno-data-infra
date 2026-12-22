from typing import Dict, List, Optional

from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.models.common.areas_of_interest import AreaOfInterest


class AoiTypeRoutingGeometryRepository(AoiGeometryRepository):
    """Loads geometries from the repository registered for the AOI's type."""

    def __init__(self, repositories: Dict[str, AoiGeometryRepository]):
        self.repositories = repositories

    async def load(self, aoi: AreaOfInterest):
        return await self.repository_for(aoi).load(aoi)

    async def bounds(self, aoi: AreaOfInterest):
        return await self.repository_for(aoi).bounds(aoi)

    async def names(self, aoi: AreaOfInterest) -> List[Optional[str]]:
        return await self.repository_for(aoi).names(aoi)

    def repository_for(self, aoi: AreaOfInterest) -> AoiGeometryRepository:
        if aoi.type not in self.repositories:
            raise ValueError(f"No geometry source for AOI type {aoi.type}.")
        return self.repositories[aoi.type]
