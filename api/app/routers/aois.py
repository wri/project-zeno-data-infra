from dataclasses import asdict
from typing import Callable, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import ORJSONResponse
from shapely.geometry import box, mapping

from app.authentication import require_resource_watch_admin
from app.dependencies import (
    get_aoi_geometry_repository,
    get_aoi_name_search,
    get_custom_aoi_repository,
    get_list_subregions,
)
from app.domain.repositories.aoi_geometry_repository import (
    AoiGeometryRepository,
    AoiNotFoundError,
)
from app.domain.repositories.custom_aoi_repository import CustomAoiRepository
from app.models.aois import (
    AoiFeature,
    AoiFeatureResponse,
    AoiMatchOut,
    AoiSearchResponse,
    AoiSubregionOut,
    AoiSubregionsResponse,
    AoiType,
    SearchableAoiType,
    SubregionType,
    aoi_from_path,
    subregion_type_and_level,
)
from app.use_cases.aois.aoi_name_search import AoiNameSearch
from app.use_cases.aois.list_subregions import (
    ListSubregions,
    UnsupportedSubregionsError,
)

router = APIRouter(
    prefix="/v0/aois",
    tags=["AOIs"],
    dependencies=[Depends(require_resource_watch_admin)],
)


def get_custom_aoi_repository_factory() -> Callable[[], CustomAoiRepository]:
    """The custom AOI store, created only when a search includes a user's AOIs."""
    return get_custom_aoi_repository


@router.get(
    "/search",
    response_class=ORJSONResponse,
    response_model=AoiSearchResponse,
    summary="Search AOIs by name",
    description=(
        "AOIs whose names best match `q`, best first, ignoring case and "
        "accents. With `user_id`, that user's custom AOIs are included and "
        "ranked above other AOIs that match as well. Use the returned type and "
        "id to request an AOI's geometry or analyses."
    ),
)
async def search_aois(
    q: str = Query(..., min_length=1, max_length=100),
    type: Optional[List[SearchableAoiType]] = Query(None),
    limit: int = Query(10, ge=1, le=50),
    user_id: Optional[str] = Query(None, min_length=1),
    name_search: AoiNameSearch = Depends(get_aoi_name_search),
    custom_aoi_repository: Callable[[], CustomAoiRepository] = Depends(
        get_custom_aoi_repository_factory
    ),
):
    custom_aois = (
        await custom_aoi_repository().names_owned_by(user_id) if user_id else []
    )
    matches = await name_search.search(
        q, aoi_types=type, limit=limit, custom_aois=custom_aois
    )
    return AoiSearchResponse(data=[AoiMatchOut(**asdict(m)) for m in matches])


@router.get(
    "/{aoi_type}/{aoi_id}",
    response_class=ORJSONResponse,
    response_model=AoiFeatureResponse,
    summary="Get an AOI's geometry",
)
async def get_aoi(
    aoi_type: AoiType,
    aoi_id: str,
    geometry_repository: AoiGeometryRepository = Depends(get_aoi_geometry_repository),
):
    try:
        aoi = aoi_from_path(aoi_type, aoi_id)
    except ValueError:
        raise HTTPException(status_code=422, detail=f"Invalid {aoi_type} id.")
    if aoi.covers_globe():
        return AoiFeatureResponse(
            data=AoiFeature(
                id=aoi_id,
                geometry=mapping(box(-180, -90, 180, 90)),
                properties={"aoi_type": aoi_type, "area_ha": None},
            )
        )
    try:
        geometries, areas_ha = await geometry_repository.load(aoi)
        names = await geometry_repository.names(aoi)
    except AoiNotFoundError:
        raise HTTPException(status_code=404, detail=f"No {aoi_type} AOI {aoi_id}.")
    return AoiFeatureResponse(
        data=AoiFeature(
            id=aoi_id,
            geometry=mapping(geometries[0]),
            properties={
                "aoi_type": aoi_type,
                "area_ha": areas_ha[0],
                "name": names[0],
                "bbox": list(geometries[0].bounds),
            },
        )
    )


@router.get(
    "/{aoi_type}/{aoi_id}/subregions",
    response_class=ORJSONResponse,
    response_model=AoiSubregionsResponse,
    summary="List the AOIs within an AOI",
    description=(
        "The AOIs of one type that lie within this AOI, such as the states of a "
        "country or the protected areas of a state. The world (`global/global`) "
        "contains every country. Results come a page at a time, in id order."
    ),
)
async def list_subregions(
    aoi_type: AoiType,
    aoi_id: str,
    subregion_type: SubregionType = Query(
        SubregionType.admin,
        description=(
            "AOIs that overlap this one count, even if they extend past it; "
            "neighbors that only share a border don't."
        ),
    ),
    limit: int = Query(50, ge=1, le=1000, description="The most AOIs to return."),
    offset: int = Query(
        0, ge=0, description="How many to skip: the previous page's `next_offset`."
    ),
    subregions: ListSubregions = Depends(get_list_subregions),
):
    try:
        parent = aoi_from_path(aoi_type, aoi_id)
    except ValueError:
        raise HTTPException(status_code=422, detail=f"Invalid {aoi_type} id.")
    try:
        area_type, level = subregion_type_and_level(subregion_type)
        found = await subregions.within(parent, area_type, level, limit, offset)
    except AoiNotFoundError:
        raise HTTPException(status_code=404, detail=f"No {aoi_type} AOI {aoi_id}.")
    except UnsupportedSubregionsError as error:
        raise HTTPException(status_code=422, detail=str(error))
    except TimeoutError:
        # Listing reads every candidate's geometry, so a large area with many
        # small AOIs (such as Canada's mining claims) can take too long.
        raise HTTPException(
            status_code=503,
            detail=(
                f"Listing {subregion_type.value} within {aoi_type} {aoi_id} took "
                "too long. Try a smaller area, such as one of its admin subregions."
            ),
        )
    return AoiSubregionsResponse(
        total=found.total,
        next_offset=found.next_offset,
        data=[
            AoiSubregionOut(
                aoi_type=area.aoi_type,
                aoi_id=area.aoi_id,
                name=area.name,
                bbox=area.bbox,
            )
            for area in found.subregions
        ],
    )
