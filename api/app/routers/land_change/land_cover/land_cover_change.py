from fastapi import APIRouter, BackgroundTasks, Depends, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import get_aoi_geometry_repository, get_environment
from app.domain.analyzers.land_cover_change_analyzer import (
    INPUT_URIS,
    LandCoverChangeAnalyzer,
)
from app.domain.models.environment import Environment, resolve_uris
from app.domain.repositories.analysis_repository import AnalysisRepository
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    AwsDynamoDbS3AnalysisRepository,
)
from app.models.common.analysis import AnalyticsOut
from app.models.common.base import DataMartResourceLinkResponse
from app.models.land_change.land_cover_change import (
    ANALYTICS_NAME,
    LandCoverChangeAnalytics,
    LandCoverChangeAnalyticsIn,
    LandCoverChangeAnalyticsResponse,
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
        analyzer=LandCoverChangeAnalyzer(
            aoi_geometry_repository=aoi_geometry_repository,
            compute_engine=request.app.state.dask_client,
            query_service=DuckDbPrecalcQueryService(
                table_uri=resolve_uris(INPUT_URIS, environment)["admin_results_uri"],
            ),
            input_uris=resolve_uris(INPUT_URIS, environment),
        ),
        event=ANALYTICS_NAME,
    )


@router.post(
    "/analytics",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create Land Cover Change Analysis Task",
    openapi_extra={
        "x-dataset": {
            "measures": "Area that changed from one land cover class to another (ha)",
            "time_basis": "two snapshots compared; net change only, no yearly trend",
            "coverage": "2015 compared with 2024",
            "baseline": (
                "Land cover classes; tree cover means trees 5 m or taller, "
                "including plantations"
            ),
            "prefer_for": (
                "Net conversion between land cover classes, such as tree "
                "cover to built-up"
            ),
        },
        "x-map-layers": [
            {
                "name": "land_cover",
                "title": "Global land cover",
                "tile_url": "https://eoapi-cache.globalnaturewatch.org/raster/collections/global-land-cover-v-2/items/global-land-cover-{year}/tiles/WebMercatorQuad/{z}/{x}/{y}.png?colormap=%7B%221%22%3A%20%5B254%2C%20254%2C%20204%2C%20255%5D%2C%20%222%22%3A%20%5B185%2C%20185%2C%2030%5D%2C%20%223%22%3A%20%5B36%2C%20110%2C%2036%5D%2C%20%224%22%3A%20%5B116%2C%20214%2C%20180%5D%2C%20%225%22%3A%20%5B107%2C%20174%2C%20214%5D%2C%20%226%22%3A%20%5B172%2C%20209%2C%20232%5D%2C%20%227%22%3A%20%5B255%2C%20241%2C%20131%5D%2C%20%228%22%3A%20%5B232%2C%20118%2C%2093%5D%2C%20%229%22%3A%20%5B255%2C%20205%2C%20115%5D%7D&assets=asset&expression=asset%2A%28asset%3C10%29%2A%28asset%3E0%29&asset_as_band=True",  # noqa: E501
                "parameters": {"year": "2015 or 2024"},
            }
        ],
    },
)
async def create(
    *,
    data: LandCoverChangeAnalyticsIn,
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
            "get_land_cover_change_analytics_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/analytics/{resource_id}",
    response_class=ORJSONResponse,
    response_model=LandCoverChangeAnalyticsResponse,
    status_code=200,
)
async def get_land_cover_change_analytics_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )

    return LandCoverChangeAnalyticsResponse(
        data=LandCoverChangeAnalytics(**analytics_out.model_dump()), status="success"
    )
