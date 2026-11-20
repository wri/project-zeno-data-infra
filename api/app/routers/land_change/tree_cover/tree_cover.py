from fastapi import APIRouter, BackgroundTasks, Depends, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import get_aoi_geometry_repository, get_environment
from app.domain.analyzers.tree_cover_analyzer import INPUT_URIS, TreeCoverAnalyzer
from app.domain.compute_engines.compute_engine import ComputeEngine
from app.domain.compute_engines.handlers.otf_implementations.flox_otf_handler import (
    FloxOTFHandler,
)
from app.domain.compute_engines.handlers.precalc_implementations.precalc_handlers import (
    TreeCoverPrecalcHandler,
)
from app.domain.compute_engines.handlers.precalc_implementations.precalc_sql_query_builder import (
    PrecalcSqlQueryBuilder,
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
from app.models.land_change.tree_cover import (
    ANALYTICS_NAME,
    TreeCoverAnalytics,
    TreeCoverAnalyticsIn,
    TreeCoverAnalyticsResponse,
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
    analysis_repository=Depends(get_analysis_repository),
    environment: Environment = Depends(get_environment),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
) -> AnalysisService:
    compute_engine = ComputeEngine(
        handler=TreeCoverPrecalcHandler(
            precalc_query_builder=PrecalcSqlQueryBuilder(),
            precalc_query_service=DuckDbPrecalcQueryService(
                table_uri=resolve_uris(INPUT_URIS, environment)["admin_results_uri"]
            ),
            next_handler=FloxOTFHandler(
                environment=environment,
                aoi_geometry_repository=aoi_geometry_repository,
                dask_client_router=request.app.state.dask_client_router,
            ),
        )
    )

    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=TreeCoverAnalyzer(
            compute_engine=compute_engine,
            input_uris=resolve_uris(INPUT_URIS, environment),
        ),
        event=ANALYTICS_NAME,
    )


@router.post(
    "/analytics",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create Tree Cover Analysis Task",
    openapi_extra={
        "x-dataset": {
            "measures": "Tree cover extent (ha)",
            "time_basis": "single snapshot",
            "coverage": "2000",
            "baseline": "Tree cover in 2000 at the chosen canopy cover",
        },
        "x-map-layers": [
            {
                "name": "tree_cover",
                "title": "Tree cover (2000)",
                "tile_url": "https://tiles.globalforestwatch.org/umd_tree_cover_density_2000/v1.8/tcd_{canopy_cover}/{z}/{x}/{y}.png",  # noqa: E501
                "parameters": {"canopy_cover": "the payload's canopy_cover"},
            }
        ],
    },
)
async def create(
    *,
    data: TreeCoverAnalyticsIn,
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
            "get_tree_cover_analytics_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/analytics/{resource_id}",
    response_class=ORJSONResponse,
    response_model=TreeCoverAnalyticsResponse,
    status_code=200,
)
async def get_tree_cover_analytics_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )

    return TreeCoverAnalyticsResponse(
        data=TreeCoverAnalytics(**analytics_out.model_dump()), status="success"
    )
