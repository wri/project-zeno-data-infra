from fastapi import APIRouter, BackgroundTasks, Depends, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import get_aoi_geometry_repository, get_environment
from app.domain.analyzers.tree_cover_loss_analyzer import (
    INPUT_URIS,
    TreeCoverLossAnalyzer,
)
from app.domain.models.environment import Environment, resolve_uris
from app.domain.repositories.analysis_repository import AnalysisRepository
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.domain.repositories.zarr_dataset_repository import ZarrDatasetRepository
from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    AwsDynamoDbS3AnalysisRepository,
)
from app.models.common.analysis import AnalyticsOut
from app.models.common.base import DataMartResourceLinkResponse
from app.models.land_change.tree_cover_loss import (
    ANALYTICS_NAME,
    TreeCoverLossAnalytics,
    TreeCoverLossAnalyticsIn,
    TreeCoverLossAnalyticsResponse,
)
from app.routers.common_analytics import create_analysis, get_analysis
from app.use_cases.analysis.analysis_service import AnalysisService

router = APIRouter(prefix=f"/{ANALYTICS_NAME}")


def get_analysis_repository(request: Request) -> AnalysisRepository:
    return AwsDynamoDbS3AnalysisRepository(
        ANALYTICS_NAME, request.app.state.dynamodb_table, request.app.state.s3_client
    )


def create_analysis_service(
    request: Request,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
    environment: Environment = Depends(get_environment),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
) -> AnalysisService:

    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=TreeCoverLossAnalyzer(
            dask_client_router=request.app.state.dask_client_router,
            dataset_repository=ZarrDatasetRepository(),
            aoi_geometry_repository=aoi_geometry_repository,
            input_uris=resolve_uris(INPUT_URIS, environment),
        ),
        event=ANALYTICS_NAME,
    )


@router.post(
    "/analytics",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create Tree Cover Loss Analysis Task",
    openapi_extra={
        "x-dataset": {
            "measures": "Area of tree cover loss (ha) and resulting carbon emissions",
            "time_basis": (
                "annual; driver intersection returns one total for the " "whole period"
            ),
            "coverage": "2001-2025",
            "baseline": (
                "Tree cover in 2000 at the chosen canopy cover; the natural "
                "forest filter uses the 2020 natural forest map instead"
            ),
            "prefer_for": (
                "Forest or tree cover loss, including loss in a named forest "
                "using the forest filter, and attributing loss to a cause "
                "using the driver intersection"
            ),
        },
        "x-map-layers": [
            {
                "name": "tree_cover_loss",
                "title": "Tree cover loss",
                "tile_url": "https://tiles.globalforestwatch.org/umd_tree_cover_loss/v1.13/dynamic/{z}/{x}/{y}.png?tree_cover_density_threshold={canopy_cover}&render_type=true_color",  # noqa: E501
                "parameters": {"canopy_cover": "the payload's canopy_cover"},
            },
            {
                "name": "tree_cover_loss_by_driver",
                "title": "Tree cover loss by dominant driver",
                "tile_url": "https://tiles.globalforestwatch.org/wri_google_tree_cover_loss_drivers/v1.13/dynamic/{z}/{x}/{y}.png?tree_cover_density_threshold={canopy_cover}&render_type=true_color",  # noqa: E501
                "intersection": "driver",
                "parameters": {"canopy_cover": "the payload's canopy_cover"},
            },
            {
                "name": "tree_cover_loss_from_fires",
                "title": "Tree cover loss from fires",
                "tile_url": "https://tiles.globalforestwatch.org/umd_tree_cover_loss_from_fires/v1.13/dynamic/{z}/{x}/{y}.png?tree_cover_density_threshold={canopy_cover}&render_type=true_color",  # noqa: E501
                "intersection": "fire",
                "parameters": {"canopy_cover": "the payload's canopy_cover"},
            },
        ],
    },
)
async def create(
    *,
    data: TreeCoverLossAnalyticsIn,
    request: Request,
    background_tasks: BackgroundTasks,
    service: AnalysisService = Depends(create_analysis_service),
):
    return await create_analysis(
        data=data,
        service=service,
        request=request,
        background_tasks=background_tasks,
        resource_link_callback=_datamart_resource_link_response,
    )


def _datamart_resource_link_response(request, service) -> str:
    return str(
        request.url_for(
            "get_tcl_analytics_result", resource_id=service.resource_thumbprint()
        )
    )


@router.get(
    "/analytics/{resource_id}",
    response_class=ORJSONResponse,
    response_model=TreeCoverLossAnalyticsResponse,
    status_code=200,
)
async def get_tcl_analytics_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )

    return TreeCoverLossAnalyticsResponse(
        data=TreeCoverLossAnalytics(**analytics_out.model_dump()), status="success"
    )
