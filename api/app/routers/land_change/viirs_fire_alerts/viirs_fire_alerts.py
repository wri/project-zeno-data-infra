import os
from typing import Dict

import boto3
from async_lru import alru_cache
from cachetools.func import ttl_cache
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import (
    get_aoi_geometry_repository,
    get_custom_aoi_catalog,
    get_custom_aoi_repository,
    get_environment,
)
from app.domain.analyzers.viirs_fire_alerts_analyzer import ViirsFireAlertsAnalyzer
from app.domain.analyzers.viirs_fire_alerts_points_export_analyzer import (
    ViirsFireAlertsPointsExportAnalyzer,
)
from app.domain.models.environment import Environment
from app.domain.repositories.analysis_repository import AnalysisRepository
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.domain.repositories.fire_alert_points_repository import (
    FireAlertPointsRepository,
)
from app.infrastructure.export.alert_points_files import ALERT_POINTS_FILE_TYPES
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    AwsDynamoDbS3AnalysisRepository,
)
from app.infrastructure.persistence.iceberg_fire_alert_points_repository import (
    IcebergFireAlertPointsRepository,
)
from app.infrastructure.persistence.s3_export_file_store import (
    S3ExportFileStore,
)
from app.models.common.alert_points_export import POINTS_EXPORT_MAX_POINTS
from app.models.common.analysis import AnalysisStatus, AnalyticsOut
from app.models.common.base import DataMartResourceLinkResponse
from app.models.land_change.viirs_fire_alerts import (
    ANALYTICS_NAME,
    POINTS_EXPORT_ANALYTICS_NAME,
    ViirsFireAlertsAnalytics,
    ViirsFireAlertsAnalyticsIn,
    ViirsFireAlertsAnalyticsResponse,
    ViirsFireAlertsLatest,
    ViirsFireAlertsLatestResponse,
    ViirsFireAlertsPointsExport,
    ViirsFireAlertsPointsExportIn,
    ViirsFireAlertsPointsExportResponse,
)
from app.routers.alert_points_exports import (
    download_result,
    get_export_file_store,
)
from app.routers.common_analytics import (
    create_analysis,
    get_analysis,
    reject_unsaved_custom_aois,
)
from app.use_cases.analysis.analysis_service import AnalysisService
from app.use_cases.viirs_fire_alerts.alert_date_range import (
    AlertDateRange,
    AlertDatesNotFound,
    ViirsFireAlertsDateRange,
)

router = APIRouter(prefix=f"/{ANALYTICS_NAME}")

# The points table the VIIRS pipeline appends to daily, in the same catalog as
# custom AOIs.
ALERT_POINTS_TABLE = "alerts.viirs_fire_alerts"

# The daily pipeline writes each version under this prefix, then moves the
# `latest` marker to it (pipelines/viirs_fire_alerts/prefect_flows/
# viirs_admin_counts_flow.py).
BUCKET = "lcl-analytics"
PREFIX = "zonal-statistics/viirs-fire-alerts"


def build_input_uris(version: str) -> Dict[str, str]:
    """The counts parquet of a version. The counts live only in production, so
    every environment reads the same file."""
    return {
        "admin_results_table_uri": (
            f"s3://{BUCKET}/{PREFIX}/{version}/admin-viirs-fire-alerts.parquet"
        )
    }


# The marker is the only thing that changes in place, so re-read it at most
# hourly: after the daily update, the API serves the old version for up to an
# hour.
@ttl_cache(maxsize=1, ttl=3600)
def get_latest_viirs_fire_alerts_version() -> str:
    client = boto3.client("s3")
    try:
        response = client.get_object(Bucket=BUCKET, Key=f"{PREFIX}/latest")
    except client.exceptions.NoSuchKey as error:
        raise HTTPException(
            status_code=503,
            detail="VIIRS fire alerts 'latest' version marker not found in S3.",
        ) from error
    return response["Body"].read().decode("utf-8").strip()


# A version's file never changes, so neither does its date range: cache by
# version. A failed lookup raises, so it isn't cached and the next call retries.
@alru_cache(maxsize=1)
async def get_alert_date_range(
    version: str = Depends(get_latest_viirs_fire_alerts_version),
    environment: Environment = Depends(get_environment),
) -> AlertDateRange:
    table_uri = build_input_uris(version)["admin_results_table_uri"]
    try:
        return await ViirsFireAlertsDateRange(
            DuckDbPrecalcQueryService(table_uri=table_uri)
        ).get()
    except AlertDatesNotFound as error:
        raise HTTPException(
            status_code=503,
            detail="No VIIRS fire alert dates found for the latest version.",
        ) from error


def get_analysis_repository(request: Request) -> AnalysisRepository:
    return AwsDynamoDbS3AnalysisRepository(
        ANALYTICS_NAME, request.app.state.dynamodb_table, request.app.state.s3_client
    )


def get_alert_points_repository() -> FireAlertPointsRepository:
    """The alert points the VIIRS pipeline appends daily; every area without
    precomputed counts is counted from them. The table is in the same catalog as
    custom AOIs."""
    return IcebergFireAlertPointsRepository(get_custom_aoi_catalog, ALERT_POINTS_TABLE)


def create_analysis_service(
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
    alert_points: FireAlertPointsRepository = Depends(get_alert_points_repository),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
    version: str = Depends(get_latest_viirs_fire_alerts_version),
) -> AnalysisService:
    input_uris = build_input_uris(version)
    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=ViirsFireAlertsAnalyzer(
            counts_table=DuckDbPrecalcQueryService(
                table_uri=input_uris["admin_results_table_uri"]
            ),
            alert_points=alert_points,
            aoi_geometry_repository=aoi_geometry_repository,
            input_uris=input_uris,
            otf_timeout_seconds=float(os.environ.get("OTF_TIMEOUT_SECONDS", "600")),
        ),
        event=ANALYTICS_NAME,
    )


@router.post(
    "/analytics",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create VIIRS Fire Alerts Analysis Task",
    openapi_extra={
        "x-dataset": {
            "measures": (
                "Number of VIIRS active fire detections (NOAA-20, 375 m), by "
                "day and confidence. Detections of active fires, not burned area"
            ),
            "time_basis": "daily",
            "coverage": (
                "last 365 days, global, GADM admin levels 0-5, protected "
                "areas, key biodiversity areas, indigenous lands, saved and "
                "drawn custom areas"
            ),
        }
    },
)
async def create(
    *,
    data: ViirsFireAlertsAnalyticsIn,
    request: Request,
    background_tasks: BackgroundTasks,
    service: AnalysisService = Depends(create_analysis_service),
    version: str = Depends(get_latest_viirs_fire_alerts_version),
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
            "get_viirs_fire_alerts_analytics_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/analytics/{resource_id}",
    response_class=ORJSONResponse,
    response_model=ViirsFireAlertsAnalyticsResponse,
    status_code=200,
)
async def get_viirs_fire_alerts_analytics_result(
    resource_id: UUID5,
    response: FastAPIResponse,
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
):
    analytics_out: AnalyticsOut = await get_analysis(
        resource_id=resource_id,
        analysis_repository=analysis_repository,
        response=response,
    )
    return ViirsFireAlertsAnalyticsResponse(
        data=ViirsFireAlertsAnalytics(**analytics_out.model_dump()), status="success"
    )


@router.get(
    "/latest",
    response_class=ORJSONResponse,
    response_model=ViirsFireAlertsLatestResponse,
    status_code=200,
    summary="Get Latest VIIRS Fire Alerts Date",
)
async def get_latest(
    date_range: AlertDateRange = Depends(get_alert_date_range),
    version: str = Depends(get_latest_viirs_fire_alerts_version),
):
    return ViirsFireAlertsLatestResponse(
        data=ViirsFireAlertsLatest(
            alert_date=date_range.latest,
            first_alert_date=date_range.first,
            version=version,
        )
    )


def get_points_export_analysis_repository(request: Request) -> AnalysisRepository:
    return AwsDynamoDbS3AnalysisRepository(
        POINTS_EXPORT_ANALYTICS_NAME,
        request.app.state.dynamodb_table,
        request.app.state.s3_client,
    )


def create_points_export_analysis_service(
    analysis_repository: AnalysisRepository = Depends(
        get_points_export_analysis_repository
    ),
    alert_points: FireAlertPointsRepository = Depends(get_alert_points_repository),
    file_store: S3ExportFileStore = Depends(get_export_file_store),
    aoi_geometry_repository: AoiGeometryRepository = Depends(
        get_aoi_geometry_repository
    ),
    version: str = Depends(get_latest_viirs_fire_alerts_version),
    date_range: AlertDateRange = Depends(get_alert_date_range),
) -> AnalysisService:
    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=ViirsFireAlertsPointsExportAnalyzer(
            points_repository=alert_points,
            file_store=file_store,
            geometry_repository=aoi_geometry_repository,
            file_types=ALERT_POINTS_FILE_TYPES,
            version=version,
            date_range=date_range,
            # The counts version sets the days served, so it keys the result.
            input_uris={
                **build_input_uris(version),
                "alert_points_table": ALERT_POINTS_TABLE,
            },
            otf_timeout_seconds=float(os.environ.get("OTF_TIMEOUT_SECONDS", "600")),
        ),
        event=POINTS_EXPORT_ANALYTICS_NAME,
    )


@router.post(
    "/points/exports",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create VIIRS Fire Alerts Points Export Task",
    description=(
        "Write the VIIRS fire detections in one admin, saved custom, protected, key "
        "biodiversity or indigenous area to a CSV or zipped shapefile, one row per "
        "detection with its point (lat, lon), date, UTC time, confidence, fire "
        "radiative power and brightness temperatures, newest first. Only the days the "
        "daily counts cover are served (the last 365, through the latest complete "
        f"day), and at most {POINTS_EXPORT_MAX_POINTS:,} detections are written; the "
        "result metadata gives the stored and served date ranges and whether the file "
        "was cut at that cap. Once saved, the result's `download_url` fetches the file "
        "for an hour; poll again for a fresh one."
    ),
)
async def create_points_export(
    *,
    data: ViirsFireAlertsPointsExportIn,
    request: Request,
    background_tasks: BackgroundTasks,
    service: AnalysisService = Depends(create_points_export_analysis_service),
    version: str = Depends(get_latest_viirs_fire_alerts_version),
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
            "get_viirs_fire_alerts_points_export_result",
            resource_id=service.resource_thumbprint(),
        )
    )


@router.get(
    "/points/exports/{resource_id}",
    response_class=ORJSONResponse,
    response_model=ViirsFireAlertsPointsExportResponse,
    status_code=200,
)
async def get_viirs_fire_alerts_points_export_result(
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
    points_export = ViirsFireAlertsPointsExport(**analytics_out.model_dump())
    if (
        points_export.status == AnalysisStatus.saved
        and points_export.result is not None
    ):
        points_export.result = await download_result(points_export.result, file_store)
    return ViirsFireAlertsPointsExportResponse(data=points_export, status="success")
