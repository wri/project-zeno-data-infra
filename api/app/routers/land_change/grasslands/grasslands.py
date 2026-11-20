from fastapi import APIRouter, BackgroundTasks, Depends, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import get_aoi_geometry_repository, get_environment
from app.domain.analyzers.grasslands_analyzer import INPUT_URIS, GrasslandsAnalyzer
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
from app.models.land_change.grasslands import (
    ANALYTICS_NAME,
    GrasslandsAnalytics,
    GrasslandsAnalyticsIn,
    GrasslandsAnalyticsResponse,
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
        analyzer=GrasslandsAnalyzer(
            aoi_geometry_repository=aoi_geometry_repository,
            compute_engine=request.app.state.dask_client,
            duckdb_query_service=DuckDbPrecalcQueryService(
                table_uri=resolve_uris(INPUT_URIS, environment)[
                    "admin_results_table_uri"
                ]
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
    summary="Create Grasslands Analysis Task",
    openapi_extra={
        "x-dataset": {
            "measures": "Grassland area (ha)",
            "time_basis": "annual",
            "coverage": "2000-2024",
        },
        "x-map-layers": [
            {
                "name": "grasslands",
                "title": "Natural/semi-natural grassland",
                "tile_url": "https://eoapi-cache.globalnaturewatch.org/raster/collections/grasslands-v-1/items/grasslands-{year}/tiles/WebMercatorQuad/{z}/{x}/{y}.png?colormap=%7B%220%22%3A%20%5B0%2C%200%2C%200%2C%200%5D%2C%20%221%22%3A%20%5B0%2C%200%2C%200%2C%200%5D%2C%20%222%22%3A%20%5B255%2C%20153%2C%2022%2C%20255%5D%2C%20%223%22%3A%20%5B0%2C%200%2C%200%2C%200%5D%7D&assets=asset&expression=asset%2A%28asset%3C4%29%2A%28asset%3E%3D0%29&asset_as_band=True",  # noqa: E501
                "parameters": {
                    "year": "a year from 2000 to 2024, usually the payload's end_year"
                },
            }
        ],
    },
)
async def create(
    *,
    data: GrasslandsAnalyticsIn,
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
            "get_grasslands_analytics_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/analytics/{resource_id}",
    response_class=ORJSONResponse,
    response_model=GrasslandsAnalyticsResponse,
    status_code=200,
)
async def get_grasslands_analytics_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )

    return GrasslandsAnalyticsResponse(
        data=GrasslandsAnalytics(**analytics_out.model_dump()), status="success"
    )
