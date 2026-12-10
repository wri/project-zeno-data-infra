import os

import boto3
from async_lru import alru_cache
from cachetools.func import ttl_cache
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import (
    get_aoi_geometry_repository,
    get_custom_aoi_repository,
    get_environment,
)
from app.domain.analyzers.integrated_alerts_analyzer import (
    IntegratedAlertsAnalyzer,
    build_input_uris,
)
from app.domain.analyzers.integrated_alerts_points_analyzer import (
    IntegratedAlertsPointsAnalyzer,
)
from app.domain.analyzers.integrated_alerts_points_export_analyzer import (
    IntegratedAlertsPointsExportAnalyzer,
)
from app.domain.models.environment import Environment
from app.domain.repositories.analysis_repository import AnalysisRepository
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.domain.repositories.precomputed_table import (
    PrecomputedAdminLevels,
    PrecomputedSource,
)
from app.infrastructure.export.alert_points_files import ALERT_POINTS_FILE_TYPES
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    RESULTS_BUCKET_NAME,
    AwsDynamoDbS3AnalysisRepository,
)
from app.infrastructure.persistence.parquet_alert_points_repository import (
    ParquetAlertPointsRepository,
    build_points_input_uris,
)
from app.infrastructure.persistence.results_table_coverage import (
    ResultsTableCoverage,
)
from app.infrastructure.persistence.s3_export_file_store import (
    S3ExportFileStore,
)
from app.models.common.analysis import AnalysisStatus, AnalyticsOut
from app.models.common.base import DataMartResourceLinkResponse
from app.models.land_change.integrated_alerts import (
    ANALYTICS_NAME,
    POINTS_ANALYTICS_NAME,
    POINTS_EXPORT_ANALYTICS_NAME,
    IntegratedAlertsAnalytics,
    IntegratedAlertsAnalyticsIn,
    IntegratedAlertsAnalyticsResponse,
    IntegratedAlertsLatest,
    IntegratedAlertsLatestResponse,
    IntegratedAlertsPoints,
    IntegratedAlertsPointsAnalyticsIn,
    IntegratedAlertsPointsExport,
    IntegratedAlertsPointsExportIn,
    IntegratedAlertsPointsExportResponse,
    IntegratedAlertsPointsResponse,
    decode_cursor,
)
from app.routers.common_analytics import (
    create_analysis,
    get_analysis,
    reject_unsaved_custom_aois,
)
from app.use_cases.analysis.analysis_service import AnalysisService
from app.use_cases.integrated_alerts.latest_alert_date import (
    IntegratedAlertsLatestDate,
    LatestAlertDateNotFound,
)

router = APIRouter(prefix=f"/{ANALYTICS_NAME}")


def get_analysis_repository(request: Request) -> AnalysisRepository:
    return AwsDynamoDbS3AnalysisRepository(
        ANALYTICS_NAME, request.app.state.dynamodb_table, request.app.state.s3_client
    )


@ttl_cache(maxsize=1, ttl=3600)
def get_latest_integrated_alerts_version() -> str:
    client = boto3.client("s3")
    try:
        response = client.get_object(
            Bucket="lcl-analytics", Key="zonal-statistics/integrated-alerts/latest"
        )
    except client.exceptions.NoSuchKey as error:
        raise HTTPException(
            status_code=503,
            detail="Integrated alerts 'latest' version marker not found in S3.",
        ) from error
    return response["Body"].read().decode("utf-8").strip()


def listed_results_source(table_uri: str) -> PrecomputedSource:
    """Serve the listed areas that have rows in the results table."""
    results = DuckDbPrecalcQueryService(table_uri=table_uri)
    return PrecomputedSource(results, ResultsTableCoverage(results))


def create_analysis_service(
    request: Request,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
    environment: Environment = Depends(get_environment),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
    version: str = Depends(get_latest_integrated_alerts_version),
) -> AnalysisService:
    input_uris = build_input_uris(version, environment)
    admin_results = DuckDbPrecalcQueryService(
        table_uri=input_uris["admin_results_table_uri"]
    )
    custom_results = DuckDbPrecalcQueryService(
        table_uri=input_uris["custom_results_table_uri"]
    )
    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=IntegratedAlertsAnalyzer(
            precomputed_sources={
                # Levels 0 to 2 cover every area; deeper areas are in their own
                # table, when on a dashboard.
                "admin": [
                    PrecomputedSource(admin_results, PrecomputedAdminLevels()),
                    listed_results_source(
                        input_uris["admin_subdistrict_results_table_uri"]
                    ),
                ],
                "custom_aoi": [
                    PrecomputedSource(
                        custom_results, ResultsTableCoverage(custom_results)
                    )
                ],
                "protected_area": [
                    listed_results_source(
                        input_uris["protected_area_results_table_uri"]
                    )
                ],
                "key_biodiversity_area": [
                    listed_results_source(
                        input_uris["key_biodiversity_area_results_table_uri"]
                    )
                ],
                "indigenous_land": [
                    listed_results_source(
                        input_uris["indigenous_land_results_table_uri"]
                    )
                ],
            },
            aoi_geometry_repository=aoi_geometry_repository,
            compute_engine=request.app.state.dask_client,
            input_uris=input_uris,
            otf_timeout_seconds=float(os.environ.get("OTF_TIMEOUT_SECONDS", 600)),
        ),
        event=ANALYTICS_NAME,
    )


@router.post(
    "/analytics",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create Integrated Alerts Analysis Task",
    openapi_extra={
        "x-dataset": {
            "measures": (
                "Area of forest and vegetation disturbance alerts combining "
                "DIST-ALERT, GLAD-L, GLAD-S2 and RADD (ha). Disturbance, not "
                "confirmed deforestation or tree cover loss"
            ),
            "time_basis": "daily",
            "coverage": "1 December 2023-present, global, 10 m",
        },
        "x-map-layers": [
            {
                "name": "integrated_alerts",
                "title": "Integrated deforestation alerts",
                "tile_url": "https://tiles.globalforestwatch.org/gfw_integrated_dist_alerts/latest/dynamic/{z}/{x}/{y}.png?render_type=true_color",  # noqa: E501
            }
        ],
    },
)
async def create(
    *,
    data: IntegratedAlertsAnalyticsIn,
    request: Request,
    background_tasks: BackgroundTasks,
    service: AnalysisService = Depends(create_analysis_service),
    version: str = Depends(get_latest_integrated_alerts_version),
):
    await reject_unsaved_custom_aois(data.aoi, get_custom_aoi_repository)
    data._version = version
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
            "get_integrated_alerts_analytics_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/analytics/{resource_id}",
    response_class=ORJSONResponse,
    response_model=IntegratedAlertsAnalyticsResponse,
    status_code=200,
)
async def get_integrated_alerts_analytics_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )

    return IntegratedAlertsAnalyticsResponse(
        data=IntegratedAlertsAnalytics(**analytics_out.model_dump()), status="success"
    )


# A version's latest alert date never changes, so cache by version.
@alru_cache(maxsize=1)
async def get_latest_alert_date(
    version: str = Depends(get_latest_integrated_alerts_version),
    environment: Environment = Depends(get_environment),
) -> str:
    input_uris = build_input_uris(version, environment)
    try:
        return await IntegratedAlertsLatestDate(
            DuckDbPrecalcQueryService(table_uri=input_uris["admin_results_table_uri"])
        ).get()
    except LatestAlertDateNotFound as error:
        raise HTTPException(
            status_code=503,
            detail="No integrated alerts dates found for the latest version.",
        ) from error


@router.get(
    "/latest",
    response_class=ORJSONResponse,
    response_model=IntegratedAlertsLatestResponse,
    status_code=200,
    summary="Get Latest Integrated Alerts Date",
)
async def get_latest(
    latest_alert_date: str = Depends(get_latest_alert_date),
    version: str = Depends(get_latest_integrated_alerts_version),
):
    return IntegratedAlertsLatestResponse(
        data=IntegratedAlertsLatest(alert_date=latest_alert_date, version=version)
    )


def get_points_analysis_repository(request: Request) -> AnalysisRepository:
    return AwsDynamoDbS3AnalysisRepository(
        POINTS_ANALYTICS_NAME,
        request.app.state.dynamodb_table,
        request.app.state.s3_client,
    )


async def get_points_request_version(
    request: Request,
    latest_version: str = Depends(get_latest_integrated_alerts_version),
) -> str:
    """The alerts version a points request is served from: a cursor's own version,
    so a list keeps paging through the version it started on, else the latest one.
    The pipeline builds a version's points table before marking it latest."""
    try:
        body = await request.json()
    except ValueError:
        return latest_version
    raw_cursor = body.get("cursor") if isinstance(body, dict) else None
    if not raw_cursor:
        return latest_version
    try:
        return decode_cursor(raw_cursor).version
    except ValueError:
        # Request validation reports the malformed cursor as a 422.
        return latest_version


def create_points_analysis_service(
    analysis_repository: AnalysisRepository = Depends(get_points_analysis_repository),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
    version: str = Depends(get_points_request_version),
) -> AnalysisService:
    input_uris = build_points_input_uris(version)
    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=IntegratedAlertsPointsAnalyzer(
            points_repository=ParquetAlertPointsRepository(
                input_uris["alert_points_table_uri"]
            ),
            geometry_repository=aoi_geometry_repository,
            input_uris=input_uris,
        ),
        event=POINTS_ANALYTICS_NAME,
    )


@router.post(
    "/points",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create Integrated Alerts Points Task",
    description=(
        "List the newest integrated alerts in one admin or saved custom area, "
        "one row per alert pixel with its pixel center (lat, lon), date, "
        "confidence and SBTN natural lands class, newest date first. Only the "
        "most recent alerts are stored; the result metadata gives the stored and "
        "served date ranges, whether the list was cut at `limit`, and a "
        "`next_cursor` to pass as `cursor` for the next page."
    ),
)
async def create_points(
    *,
    data: IntegratedAlertsPointsAnalyticsIn,
    request: Request,
    background_tasks: BackgroundTasks,
    service: AnalysisService = Depends(create_points_analysis_service),
    version: str = Depends(get_points_request_version),
):
    await reject_unsaved_custom_aois(data.aoi, get_custom_aoi_repository)
    data._version = version
    return await create_analysis(
        data=data,
        service=service,
        request=request,
        background_tasks=background_tasks,
        resource_link_callback=_points_resource_link_response,
    )


def _points_resource_link_response(request, service) -> str:
    return str(
        request.url_for(
            "get_integrated_alerts_points_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/points/{resource_id}",
    response_class=ORJSONResponse,
    response_model=IntegratedAlertsPointsResponse,
    status_code=200,
)
async def get_integrated_alerts_points_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_points_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )

    return IntegratedAlertsPointsResponse(
        data=IntegratedAlertsPoints(**analytics_out.model_dump()), status="success"
    )


# Long enough to start a large download, short enough that a shared link lapses.
DOWNLOAD_URL_EXPIRES_SECONDS = 3600


def get_points_export_analysis_repository(request: Request) -> AnalysisRepository:
    return AwsDynamoDbS3AnalysisRepository(
        POINTS_EXPORT_ANALYTICS_NAME,
        request.app.state.dynamodb_table,
        request.app.state.s3_client,
    )


def get_export_file_store(request: Request) -> S3ExportFileStore:
    if RESULTS_BUCKET_NAME is None:
        raise RuntimeError("ANALYSIS_RESULTS_BUCKET_NAME is not set.")
    return S3ExportFileStore(request.app.state.s3_client, RESULTS_BUCKET_NAME)


def create_points_export_analysis_service(
    analysis_repository: AnalysisRepository = Depends(
        get_points_export_analysis_repository
    ),
    file_store: S3ExportFileStore = Depends(get_export_file_store),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
    version: str = Depends(get_latest_integrated_alerts_version),
) -> AnalysisService:
    input_uris = build_points_input_uris(version)
    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=IntegratedAlertsPointsExportAnalyzer(
            points_repository=ParquetAlertPointsRepository(
                input_uris["alert_points_table_uri"]
            ),
            file_store=file_store,
            geometry_repository=aoi_geometry_repository,
            file_types=ALERT_POINTS_FILE_TYPES,
            page_size=100_000,
            input_uris=input_uris,
        ),
        event=POINTS_EXPORT_ANALYTICS_NAME,
    )


@router.post(
    "/points/exports",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create Integrated Alerts Points Export Task",
    description=(
        "Write the integrated alerts in one admin or saved custom area to a CSV "
        "or zipped shapefile, one row per alert pixel with the same columns as "
        "`/points`, "
        "newest first. Only the most recent alerts are stored, and at most "
        "1,000,000 are written; the result metadata gives the stored and served "
        "date ranges and whether the file was cut at that cap. Once saved, the "
        "result's `download_url` fetches the file for an hour; poll again for a "
        "fresh one."
    ),
)
async def create_points_export(
    *,
    data: IntegratedAlertsPointsExportIn,
    request: Request,
    background_tasks: BackgroundTasks,
    service: AnalysisService = Depends(create_points_export_analysis_service),
    version: str = Depends(get_latest_integrated_alerts_version),
):
    await reject_unsaved_custom_aois(data.aoi, get_custom_aoi_repository)
    data._version = version
    return await create_analysis(
        data=data,
        service=service,
        request=request,
        background_tasks=background_tasks,
        resource_link_callback=_points_export_resource_link_response,
    )


def _points_export_resource_link_response(request, service) -> str:
    return str(
        request.url_for(
            "get_integrated_alerts_points_export_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/points/exports/{resource_id}",
    response_class=ORJSONResponse,
    response_model=IntegratedAlertsPointsExportResponse,
    status_code=200,
)
async def get_integrated_alerts_points_export_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(
        get_points_export_analysis_repository
    ),
    file_store: S3ExportFileStore = Depends(get_export_file_store),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )
    points_export = IntegratedAlertsPointsExport(**analytics_out.model_dump())
    if (
        points_export.status == AnalysisStatus.saved
        and points_export.result is not None
    ):
        # The stored result keeps the file's key; links are made per request so
        # a cached result never hands out an expired one.
        stored = points_export.result
        points_export.result = {
            "download_url": await file_store.presign_download_url(
                stored["file_key"],
                stored["filename"],
                DOWNLOAD_URL_EXPIRES_SECONDS,
            ),
            "filename": stored["filename"],
            "format": stored["format"],
            "point_count": stored["point_count"],
        }
    return IntegratedAlertsPointsExportResponse(data=points_export, status="success")
