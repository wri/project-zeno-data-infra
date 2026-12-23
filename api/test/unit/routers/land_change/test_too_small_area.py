"""Follow a too-small area from the analyzer through storage to the GET response."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.analysis.common.analysis import FeatureTooSmallError
from app.domain.analyzers.analyzer import Analyzer
from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    AwsDynamoDbS3AnalysisRepository,
)
from app.routers.land_change.tree_cover import tree_cover
from app.use_cases.analysis.analysis_service import AnalysisService

SQUARE = [[0, 0], [0, 0.00001], [0.00001, 0.00001], [0.00001, 0], [0, 0]]
REQUEST = {
    "aoi": {
        "type": "feature_collection",
        "feature_collection": {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "id": "tiny",
                    "properties": {},
                    "geometry": {"type": "Polygon", "coordinates": [SQUARE]},
                }
            ],
        },
    },
    "canopy_cover": 30,
}


class FakeTable:
    def __init__(self):
        self.items = {}

    async def get_item(self, Key, **kwargs):
        item = self.items.get(Key["resource_id"])
        return {"Item": item} if item else {}

    async def put_item(self, Item):
        self.items[Item["resource_id"]] = Item


class FakeS3:
    """Geometry storage only: no result is ever saved for a failed analysis."""

    def __init__(self):
        self.objects = {}

    async def head_object(self, Bucket, Key):
        return {}

    async def delete_object(self, Bucket, Key):
        return {}

    async def get_object(self, Bucket, Key):
        body = MagicMock()
        stream = AsyncMock()
        stream.read.return_value = json.dumps(
            REQUEST["aoi"]["feature_collection"]
        ).encode()
        body.__aenter__ = AsyncMock(return_value=stream)
        body.__aexit__ = AsyncMock(return_value=False)
        return {"Body": body}


@pytest.fixture
def client():
    repository = AwsDynamoDbS3AnalysisRepository("tree_cover", FakeTable(), FakeS3())
    analyzer = MagicMock(spec=Analyzer)
    analyzer.thumbprint.return_value = "uris"
    analyzer.analyze = AsyncMock(side_effect=FeatureTooSmallError())

    app = FastAPI()
    app.include_router(tree_cover.router)
    app.dependency_overrides[tree_cover.get_analysis_repository] = lambda: repository
    app.dependency_overrides[tree_cover.create_analysis_service] = (
        lambda: AnalysisService(repository, analyzer, "tree_cover")
    )
    return TestClient(app)


def test_get_reports_a_too_small_area_by_code(client):
    path = next(
        route.path
        for route in client.app.routes
        if getattr(route, "methods", None) == {"POST"}
    )
    created = client.post(path, json=REQUEST)
    assert created.status_code == 202, created.text

    fetched = client.get(created.json()["data"]["link"])

    assert fetched.status_code == 200, fetched.text
    data = fetched.json()["data"]
    assert data["status"] == "failed"
    assert data["error_code"] == "area_too_small"
    assert data["message"] == (
        "Geometry specified is too small to be be analyzed. "
        "Please choose a larger geometry."
    )
    assert data["result"] is None

    assert client.post(path, json=REQUEST).json()["status"] == "failed"
