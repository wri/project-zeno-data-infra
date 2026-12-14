from dataclasses import dataclass
from typing import Dict, List, Optional

from shapely.ops import unary_union

from app.domain.models.aoi_subregion import AoiSubregion
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.domain.repositories.aoi_subregions import (
    AdminSubregions,
    IntersectingSubregions,
)
from app.models.common.areas_of_interest import admin_level


class UnsupportedSubregionsError(ValueError):
    pass


@dataclass(frozen=True)
class Subregions:
    """One page of an AOI's subregions, how many it has in all, and where the
    next page starts (None on the last page)."""

    total: int
    subregions: List[AoiSubregion]
    next_offset: Optional[int]


class ListSubregions:
    """Lists the AOIs of a type that lie within an AOI, a page at a time in id
    order. Admin
    areas below an admin area are found by their ids; other types by their
    geometry."""

    def __init__(
        self,
        admin: AdminSubregions,
        intersecting: Dict[str, IntersectingSubregions],
        geometries: AoiGeometryRepository,
    ):
        self.admin = admin
        self.intersecting = intersecting
        self.geometries = geometries

    async def within(
        self,
        parent,
        area_type: str,
        level: Optional[int],
        limit: int,
        offset: int = 0,
    ) -> Subregions:
        if area_type == "admin":
            found = await self.admin_within(parent, level)
        else:
            found = await self.intersecting_within(parent, area_type)
        in_order = sorted(found, key=lambda area: area.aoi_id)
        end = offset + limit
        return Subregions(
            total=len(found),
            subregions=in_order[offset:end],
            next_offset=end if end < len(found) else None,
        )

    async def admin_within(self, parent, level: Optional[int]) -> List[AoiSubregion]:
        if parent.covers_globe():
            return await self.admin.within(None, level or 0)
        if parent.type != "admin":
            raise UnsupportedSubregionsError(
                "Admin subregions can only be listed for admin areas"
            )
        parent_id = parent.ids[0]
        parent_level = admin_level(parent_id)
        level = parent_level + 1 if level is None else level
        if level <= parent_level:
            raise UnsupportedSubregionsError(
                f"Level {level} is not below {parent_id}, at level {parent_level}"
            )
        found = await self.admin.within(parent_id, level)
        if not found:
            # Raises when the parent doesn't exist, rather than listing nothing.
            await self.geometries.load(parent)
        return found

    async def intersecting_within(self, parent, area_type: str) -> List[AoiSubregion]:
        if area_type not in self.intersecting or parent.covers_globe():
            raise UnsupportedSubregionsError(
                f"Subregions of type {area_type} can't be listed for this area"
            )
        geometries, _ = await self.geometries.load(parent)
        # Merging a single, possibly very detailed, geometry only costs time.
        area = geometries[0] if len(geometries) == 1 else unary_union(geometries)
        return await self.intersecting[area_type].within(area)
