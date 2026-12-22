"""Routes for VIIRS fire alert counts (PZB-1633, PZB-1634).

These cover the ticket's API tests: the latest endpoint, the 422s, windows
reaching past the data, the default confidence and the round trip. S3 is
replaced through FastAPI's dependency overrides: the latest version, the data's
date range, and an analysis service over a tiny counts table, with results
stored in /tmp.
Ordered for TDD.

Names the router module needs (rename freely, here and there):
- get_latest_viirs_fire_alerts_version(): the version in the S3 `latest` marker
- get_alert_date_range(version, environment): cached by version
- create_analysis_service, get_analysis_repository: as in integrated alerts
- ViirsFireAlertsDateRange: imported into the router module, so a test can
  replace it there
"""

import uuid
from datetime import date
from test.integration import delete_resource_files
from test.unit.domain.analyzers.test_viirs_fire_alerts_analyzer import (
    make_analyzer,
    write_counts_table,
)
from test.unit.domain.analyzers.test_viirs_fire_alerts_points_export_analyzer import (
    FakeGeometryRepository,
    InMemoryAlertDetails,
    detection,
)

import pytest
from fastapi.testclient import TestClient

from app.domain.analyzers.viirs_fire_alerts_points_export_analyzer import (
    ViirsFireAlertsPointsExportAnalyzer,
)
from app.domain.models.analysis import Analysis
from app.domain.models.environment import Environment
from app.infrastructure.export.alert_points_files import ALERT_POINTS_FILE_TYPES
from app.infrastructure.persistence.file_system_analysis_repository import (
    FileSystemAnalysisRepository,
)
from app.main import app
from app.models.land_change.viirs_fire_alerts import (
    ANALYTICS_NAME,
    POINTS_EXPORT_ANALYTICS_NAME,
    UNSUPPORTED_AREA_TYPE,
)
from app.routers.land_change.viirs_fire_alerts import viirs_fire_alerts
from app.routers.land_change.viirs_fire_alerts.viirs_fire_alerts import (
    get_alert_date_range,
    get_latest_viirs_fire_alerts_version,
)
from app.use_cases.analysis.analysis_service import AnalysisService
from app.use_cases.viirs_fire_alerts.alert_date_range import (
    AlertDateRange,
    AlertDatesNotFound,
)

client = TestClient(app)

URL = "/v0/land_change/viirs_fire_alerts"
VERSION = "v20261208"
DATE_RANGE = AlertDateRange(first="2025-12-09", latest="2026-12-08")


@pytest.fixture
def api(tmp_path):
    """The app with the latest version, the data's date range and the analysis
    service replaced, and everything undone afterwards."""
    table = write_counts_table(
        tmp_path / "counts.parquet",
        [
            ("BRA.14", date(2026, 8, 10), "high", 3),
            ("BRA.14", date(2026, 8, 10), "nominal", 5),
        ],
    )
    repository = FileSystemAnalysisRepository(ANALYTICS_NAME)

    def analysis_service():
        return AnalysisService(
            analysis_repository=repository,
            analyzer=make_analyzer(table),
            event=ANALYTICS_NAME,
        )

    app.dependency_overrides[get_latest_viirs_fire_alerts_version] = lambda: VERSION
    app.dependency_overrides[get_alert_date_range] = lambda: DATE_RANGE
    app.dependency_overrides[viirs_fire_alerts.create_analysis_service] = (
        analysis_service
    )
    app.dependency_overrides[viirs_fire_alerts.get_analysis_repository] = (
        lambda: repository
    )
    resource_ids = []
    yield resource_ids
    app.dependency_overrides.clear()
    for resource_id in resource_ids:
        delete_resource_files(ANALYTICS_NAME, resource_id)


def request(**overrides) -> dict:
    """A valid analytics request body, with any field replaced."""
    return {
        "aoi": {"type": "admin", "ids": ["BRA.14"]},
        "start_date": "2026-08-01",
        "end_date": "2026-08-31",
        **overrides,
    }


def post_analytics(resource_ids, body):
    """POST a request, noting the resource to delete when the test ends."""
    response = client.post(f"{URL}/analytics", json=body)
    if response.status_code == 202:
        resource_ids.append(response.json()["data"]["link"].rsplit("/", 1)[1])
    return response


def stop_before_analysis():
    # Building an analysis would then fail with a 500, so a 422 shows the
    # request was rejected before one was created.
    app.dependency_overrides[viirs_fire_alerts.create_analysis_service] = lambda: None


# 1. GET /latest, the smallest route. AC: "returns alert_date and version",
# and the first date, where the counts begin.
def test_latest_returns_alert_date_first_alert_date_and_version(api):
    response = client.get(f"{URL}/latest")

    assert response.status_code == 200
    assert response.json() == {
        "data": {
            "alert_date": "2026-12-08",
            "first_alert_date": "2025-12-09",
            "version": VERSION,
        },
        "status": "success",
    }


# 2. The date range is read once per version: a version's file never changes,
# and the daily update makes a new version, so a new cache key.
@pytest.mark.asyncio
async def test_alert_date_range_is_queried_once_per_version(monkeypatch):
    queried = []

    class FakeDateRange:
        def __init__(self, duckdb_query_service):
            self.table_uri = duckdb_query_service.table_uri

        async def get(self) -> AlertDateRange:
            queried.append(self.table_uri)
            return DATE_RANGE

    monkeypatch.setattr(viirs_fire_alerts, "ViirsFireAlertsDateRange", FakeDateRange)
    get_alert_date_range.cache_clear()
    try:
        for version in ["v20261207", "v20261207", "v20261208"]:
            assert (
                await get_alert_date_range(version, Environment.production)
                == DATE_RANGE
            )
    finally:
        get_alert_date_range.cache_clear()

    assert len(queried) == 2
    assert "v20261207" in queried[0] and "v20261208" in queried[1]


# 3. No dates means a bad pipeline run: 503, and not cached, so the next call
# tries again.
def test_latest_returns_503_and_retries_when_the_data_has_no_dates(monkeypatch):
    queried = []

    class FakeEmptyDateRange:
        def __init__(self, duckdb_query_service):
            pass

        async def get(self) -> AlertDateRange:
            queried.append(True)
            raise AlertDatesNotFound()

    monkeypatch.setattr(
        viirs_fire_alerts, "ViirsFireAlertsDateRange", FakeEmptyDateRange
    )
    app.dependency_overrides[get_latest_viirs_fire_alerts_version] = lambda: VERSION
    get_alert_date_range.cache_clear()
    try:
        responses = [client.get(f"{URL}/latest") for _ in range(2)]
    finally:
        app.dependency_overrides.clear()
        get_alert_date_range.cache_clear()

    assert [response.status_code for response in responses] == [503, 503]
    assert len(queried) == 2


# 4. Area types other than admin and custom areas get a 422 naming the
# supported ones.
def test_analytics_request_for_an_unsupported_area_type_gets_422(api):
    stop_before_analysis()

    response = post_analytics(
        api, request(aoi={"type": "protected_area", "ids": ["555625448"]})
    )

    assert response.status_code == 422
    assert UNSUPPORTED_AREA_TYPE in response.text


# 5. A start date before the data isn't an error: rolling windows built from
# today's date can start a day early. The counts begin at the data's first
# date, and the metadata states it. The analyzer reads the date from the
# fixture's table, so it is the table's first date, not DATE_RANGE's.
def test_analytics_request_starting_before_the_data_counts_from_its_first_date(
    api,
):
    created = post_analytics(api, request(start_date="2024-01-01"))
    result = client.get(created.json()["data"]["link"].replace("http://testserver", ""))

    assert created.status_code == 202
    data = result.json()["data"]
    assert data["result"]["alert_date"] == ["2026-08-10"]
    assert data["metadata"]["first_alert_date"] == "2026-08-10"


# 6. Dates the pattern allows but the calendar doesn't.
def test_analytics_request_with_a_date_not_on_the_calendar_gets_422(api):
    stop_before_analysis()

    response = post_analytics(
        api, request(start_date="2026-02-30", end_date="2026-03-01")
    )

    assert response.status_code == 422
    assert "2026-02-30 is not a valid calendar date" in response.text


def test_analytics_request_ending_before_it_starts_gets_422(api):
    stop_before_analysis()

    response = post_analytics(
        api, request(start_date="2026-08-11", end_date="2026-08-01")
    )

    assert response.status_code == 422
    assert "end_date must be on or after start_date" in response.text


# 7. AC: POST gets a job link, and GET on it returns counts per day and
# confidence: high only without alert_confidence.
def test_analytics_post_then_get_returns_high_confidence_counts(api):
    created = post_analytics(api, request())
    link = created.json()["data"]["link"]
    result = client.get(link.replace("http://testserver", ""))

    assert created.status_code == 202
    assert link.startswith(f"http://testserver{URL}/analytics/")
    data = result.json()["data"]
    assert data["status"] == "saved"
    assert data["result"] == {
        "aoi_id": ["BRA.14"],
        "aoi_type": ["admin"],
        "alert_date": ["2026-08-10"],
        "alert_confidence": ["high"],
        "alert_count": [3],
    }


# 8. AC: chosen confidence levels, end to end.
def test_analytics_returns_the_chosen_confidence_levels(api):
    created = post_analytics(api, request(alert_confidence=["high", "nominal"]))
    result = client.get(created.json()["data"]["link"].replace("http://testserver", ""))

    assert result.json()["data"]["result"]["alert_confidence"] == ["high", "nominal"]
    assert result.json()["data"]["result"]["alert_count"] == [3, 5]


# 9. AC: "Given an end date after the latest data ... the result stops at the
# latest alert date and states that date." The analyzer reads the date from
# the fixture's table, so it is the table's newest date, not DATE_RANGE's.
def test_analytics_result_states_the_latest_date_when_the_window_runs_past_it(api):
    created = post_analytics(api, request(end_date="2026-12-31"))
    result = client.get(created.json()["data"]["link"].replace("http://testserver", ""))

    assert result.json()["data"]["metadata"]["latest_alert_date"] == "2026-08-10"


# 10. A saved custom area the API doesn't have yet gets a 404, so Zeno sends
# its geometry instead.
def test_analytics_request_for_an_unsaved_custom_area_gets_404(api, monkeypatch):
    class NoSavedIds:
        async def list_saved_ids(self, aoi_ids):
            return set()

    monkeypatch.setattr(viirs_fire_alerts, "get_custom_aoi_repository", NoSavedIds)
    stop_before_analysis()

    response = post_analytics(
        api, request(aoi={"type": "custom_aoi", "ids": ["not-yet-saved"]})
    )

    assert response.status_code == 404


# 11. Polling right after the POST can find the analysis stored but not yet
# started: DynamoDB then holds no status. That is "still initializing", not
# an error.
def test_result_request_while_the_analysis_initializes_says_to_retry(api):
    class InitializingAnalysis:
        async def load_analysis(self, resource_id):
            return Analysis(metadata=request(), result=None, status=None)

    app.dependency_overrides[viirs_fire_alerts.get_analysis_repository] = (
        InitializingAnalysis
    )
    resource_id = uuid.uuid5(uuid.NAMESPACE_DNS, "viirs-initializing")

    response = client.get(f"{URL}/analytics/{resource_id}")

    assert response.status_code == 200
    assert response.headers["Retry-After"] == "1"
    assert response.json()["data"]["status"] is None


# ── Points export ──────────────────────────────────────────────────────────

EXPORT_URL = f"{URL}/points/exports"


class FakeExportFileStore:
    def __init__(self):
        self.files = {}

    async def write_file(self, key, path, content_type):
        self.files[key] = path.read_bytes()

    async def presign_download_url(self, key, filename, expires_seconds):
        return (
            f"https://downloads.test/{key}?filename={filename}"
            f"&expires={expires_seconds}"
        )


@pytest.fixture
def export_api():
    """The app with the export's version, date range, analysis service and
    file store replaced, and everything undone afterwards."""
    repository = FileSystemAnalysisRepository(POINTS_EXPORT_ANALYTICS_NAME)
    file_store = FakeExportFileStore()

    def export_service():
        return AnalysisService(
            analysis_repository=repository,
            analyzer=ViirsFireAlertsPointsExportAnalyzer(
                points_repository=InMemoryAlertDetails(
                    [detection(0.5, 0.2, date(2026, 8, 10))]
                ),
                file_store=file_store,
                geometry_repository=FakeGeometryRepository(),
                file_types=ALERT_POINTS_FILE_TYPES,
                version=VERSION,
                date_range=DATE_RANGE,
                input_uris={"admin_results_table_uri": "counts.parquet"},
                otf_timeout_seconds=60,
            ),
            event=POINTS_EXPORT_ANALYTICS_NAME,
        )

    app.dependency_overrides[get_latest_viirs_fire_alerts_version] = lambda: VERSION
    app.dependency_overrides[
        viirs_fire_alerts.create_points_export_analysis_service
    ] = export_service
    app.dependency_overrides[
        viirs_fire_alerts.get_points_export_analysis_repository
    ] = lambda: repository
    app.dependency_overrides[viirs_fire_alerts.get_export_file_store] = (
        lambda: file_store
    )
    resource_ids = []
    yield resource_ids, file_store
    app.dependency_overrides.clear()
    for resource_id in resource_ids:
        delete_resource_files(POINTS_EXPORT_ANALYTICS_NAME, resource_id)


@pytest.mark.parametrize(
    "request_body",
    [
        {"aoi": {"type": "admin", "ids": ["BRA.14"]}},
        {"aoi": {"type": "admin", "ids": ["BRA.14", "BRA.1"]}, "format": "csv"},
        {"aoi": {"type": "admin", "ids": ["BRA.14"]}, "format": "geojson"},
        {
            "aoi": {"type": "admin", "ids": ["BRA.14"]},
            "format": "csv",
            "alert_confidence": ["highest"],
        },
        {
            "aoi": {"type": "admin", "ids": ["BRA.14"]},
            "format": "csv",
            "start_date": "2026-09-01",
            "end_date": "2026-08-01",
        },
        {
            "aoi": {
                "type": "feature_collection",
                "feature_collection": {"type": "FeatureCollection", "features": []},
            },
            "format": "csv",
        },
    ],
    ids=[
        "no_format",
        "two_aois",
        "unknown_format",
        "unknown_confidence",
        "end_before_start",
        "drawn_area",
    ],
)
def test_export_request_that_is_not_one_saved_area_and_known_options_gets_422(
    export_api, request_body
):
    app.dependency_overrides[
        viirs_fire_alerts.create_points_export_analysis_service
    ] = lambda: None

    response = client.post(EXPORT_URL, json=request_body)

    assert response.status_code == 422


def test_export_post_then_get_returns_a_fresh_download_url(export_api):
    resource_ids, file_store = export_api

    created = client.post(
        EXPORT_URL,
        json={"aoi": {"type": "admin", "ids": ["BRA.14"]}, "format": "csv"},
    )
    link = created.json()["data"]["link"]
    resource_ids.append(link.rsplit("/", 1)[1])
    result = client.get(f"{EXPORT_URL}/{resource_ids[0]}")

    assert created.status_code == 202
    assert link.startswith(f"http://testserver{EXPORT_URL}/")
    data = result.json()["data"]
    assert data["status"] == "saved"
    (file_key,) = file_store.files
    assert file_key.startswith(f"{POINTS_EXPORT_ANALYTICS_NAME}/{VERSION}/")
    filename = "viirs_fire_alerts_BRA.14_2025-12-09_2026-12-08.csv"
    assert data["result"] == {
        "download_url": (
            f"https://downloads.test/{file_key}?filename={filename}&expires=3600"
        ),
        "filename": filename,
        "format": "csv",
        "point_count": 1,
    }
    assert data["metadata"]["alerts"]["version"] == VERSION
    assert data["metadata"]["truncated"] == {"BRA.14": False}


def test_export_request_for_an_unsaved_custom_area_gets_404(export_api, monkeypatch):
    class NoSavedIds:
        async def list_saved_ids(self, aoi_ids):
            return set()

    monkeypatch.setattr(viirs_fire_alerts, "get_custom_aoi_repository", NoSavedIds)
    # Building an analysis would fail, so a 404 shows the request stopped first.
    app.dependency_overrides[
        viirs_fire_alerts.create_points_export_analysis_service
    ] = lambda: None

    response = client.post(
        EXPORT_URL,
        json={"aoi": {"type": "custom_aoi", "ids": ["not-yet-saved"]}, "format": "csv"},
    )

    assert response.status_code == 404
    assert "not-yet-saved" in response.json()["detail"]
