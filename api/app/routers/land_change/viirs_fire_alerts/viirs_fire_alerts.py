from datetime import datetime
from typing import Dict

import boto3
from async_lru import alru_cache
from cachetools.func import ttl_cache
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request
from fastapi import Response as FastAPIResponse
from fastapi.responses import ORJSONResponse
from pydantic import UUID5

from app.dependencies import get_environment
from app.domain.analyzers.viirs_fire_alerts_analyzer import ViirsFireAlertsAnalyzer
from app.domain.models.environment import Environment
from app.domain.repositories.analysis_repository import AnalysisRepository
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    AwsDynamoDbS3AnalysisRepository,
)
from app.models.common.analysis import AnalyticsOut
from app.models.common.base import DataMartResourceLinkResponse
from app.models.land_change.viirs_fire_alerts import (
    ANALYTICS_NAME,
    ViirsFireAlertsAnalytics,
    ViirsFireAlertsAnalyticsIn,
    ViirsFireAlertsAnalyticsResponse,
    ViirsFireAlertsLatest,
    ViirsFireAlertsLatestResponse,
)
from app.routers.common_analytics import create_analysis, get_analysis
from app.use_cases.analysis.analysis_service import AnalysisService
from app.use_cases.viirs_fire_alerts.alert_date_range import (
    AlertDateRange,
    AlertDatesNotFound,
    ViirsFireAlertsDateRange,
)

router = APIRouter(prefix=f"/{ANALYTICS_NAME}")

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


def create_analysis_service(
    analysis_repository: AnalysisRepository = Depends(get_analysis_repository),
    version: str = Depends(get_latest_viirs_fire_alerts_version),
) -> AnalysisService:
    input_uris = build_input_uris(version)
    return AnalysisService(
        analysis_repository=analysis_repository,
        analyzer=ViirsFireAlertsAnalyzer(
            counts_table=DuckDbPrecalcQueryService(
                table_uri=input_uris["admin_results_table_uri"]
            ),
            input_uris=input_uris,
        ),
        event=ANALYTICS_NAME,
    )


def parse_date(value: str):
    # strptime, not date.fromisoformat: the request pattern allows unpadded
    # months and days (2026-8-1), which fromisoformat rejects.
    return datetime.strptime(value, "%Y-%m-%d").date()


def reject_start_before_the_data(
    analytics_in: ViirsFireAlertsAnalyticsIn, date_range: AlertDateRange
) -> None:
    """Reject a start date before the first alert date, before an analysis is
    created. The counts cover a rolling year, so that date moves daily."""
    if parse_date(analytics_in.start_date) < parse_date(date_range.first):
        raise HTTPException(
            status_code=422,
            detail=(
                f"start_date must be on or after {date_range.first}, the first "
                "date in the VIIRS fire alerts data."
            ),
        )


@router.post(
    "/analytics",
    response_class=ORJSONResponse,
    response_model=DataMartResourceLinkResponse,
    status_code=202,
    summary="Create VIIRS Fire Alerts Analysis Task",
    openapi_extra={
        "x-dataset": {
            # TODO(PZB-1633): verify the source switch date with AJ. The
            # pipeline README describes NOAA-20 data throughout.
            "measures": (
                "Number of VIIRS active fire detections (375 m), by day and "
                "confidence. Detections of active fires, not burned area. The "
                "source changed from Suomi NPP to NOAA-20 on 25 October 2026, "
                "so counts can shift at that date"
            ),
            "time_basis": "daily",
            "coverage": "last 365 days, global, GADM admin levels 0-2",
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
    date_range: AlertDateRange = Depends(get_alert_date_range),
):
    reject_start_before_the_data(data, date_range)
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
        data=ViirsFireAlertsLatest(alert_date=date_range.latest, version=version)
    )
