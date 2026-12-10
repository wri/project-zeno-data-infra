import httpx
import pytest

from mcp_server.analysis_runner import AnalysisRunner
from mcp_server.analytics_client import (
    AnalysisState,
    AnalyticsRequestError,
    AreaMatch,
    Subregion,
    SubregionList,
)
from mcp_server.server import McpTools, build_server

LINK = "http://api/v0/land_change/tree_cover_loss/analytics/abc"
OPENAPI_DOCUMENT = {
    "paths": {
        "/v0/land_change/tree_cover_loss/analytics": {
            "post": {
                "summary": "Tree Cover Loss",
                "requestBody": {
                    "content": {"application/json": {"schema": {"type": "object"}}}
                },
            }
        },
        "/v0/land_change/tree_cover_loss/latest": {
            "get": {"summary": "Latest Tree Cover Loss Data"}
        },
    }
}
LATEST = {"alert_date": "2026-10-12", "version": "v20261014"}


class FakeClient:
    def __init__(self):
        self.created = []
        self.searches = []

    async def search_areas(self, name, area_types, limit):
        self.searches.append((name, area_types, limit))
        return [
            AreaMatch(
                name="Acre",
                display_name="Acre, Brazil",
                aoi={"type": "admin", "ids": ["BRA.1"]},
                bbox=[-74.0, -11.1, -66.6, -7.1],
            )
        ]

    async def openapi_document(self):
        return OPENAPI_DOCUMENT

    async def data_catalog(self, dataset):
        self.browsed = dataset
        return {"type": "Collection", "id": dataset}

    def geometry_link(self, aoi):
        return f"http://analytics/v0/aois/{aoi['type']}/{aoi['ids'][0]}"

    async def subregions(self, aoi, area_type, level, limit):
        self.listed = (aoi, area_type, level, limit)
        return SubregionList(
            total=34,
            areas=[Subregion(name="Papua", aoi={"type": "admin", "ids": ["IDN.24"]})],
        )

    async def latest_data(self, path):
        return LATEST

    async def create_analysis(self, path, payload):
        self.created.append((path, payload))
        return LINK

    async def get_analysis(self, link):
        return AnalysisState(
            link=link,
            status="saved",
            message="Analysis completed successfully.",
            retry_after_seconds=None,
            result={"area_ha": [1.5]},
            metadata=None,
        )


async def no_sleep(seconds):
    pass


class FakeClients:
    def __init__(self, client):
        self.client = client
        self.authorizations = []

    def for_caller(self, authorization, host):
        self.authorizations.append(authorization)
        return self.client


def server_with(client):
    runner = AnalysisRunner(no_sleep, max_wait_seconds=10)
    return build_server(McpTools(FakeClients(client), runner))


async def call_tool(server, name, arguments):
    """Calls a tool over HTTP, as MCP clients do, returning the tool result."""
    app = server.streamable_http_app(
        streamable_http_path="/", stateless_http=True, json_response=True
    )
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }
    async with server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://localhost:8000"
        ) as http_client:
            response = await http_client.post(
                "/",
                json=request,
                headers={
                    "Authorization": "Bearer caller-token",
                    "Accept": "application/json, text/event-stream",
                },
            )
    return response.json()["result"]


@pytest.mark.asyncio
async def test_run_analysis_posts_to_the_dataset_endpoint_and_returns_result():
    client = FakeClient()
    server = server_with(client)

    result = await call_tool(
        server, "run_analysis", {"dataset": "tree_cover_loss", "payload": {"aoi": {}}}
    )

    assert client.created == [
        ("/v0/land_change/tree_cover_loss/analytics", {"aoi": {}})
    ]
    assert result["structuredContent"]["result"] == {"area_ha": [1.5]}


@pytest.mark.asyncio
async def test_expected_failures_reach_the_model_with_their_message():
    server = server_with(FakeClient())

    result = await call_tool(server, "describe_dataset", {"dataset": "tree_cover"})

    assert result["isError"]
    assert "Available datasets: tree_cover_loss" in result["content"][0]["text"]


@pytest.mark.asyncio
async def test_search_areas_returns_payloads_ready_for_analysis():
    client = FakeClient()
    server = server_with(client)

    result = await call_tool(
        server, "search_areas", {"name": "Acre", "area_types": ["admin"]}
    )

    assert client.searches == [("Acre", ["admin"], 10)]
    assert result["structuredContent"]["result"] == [
        {
            "name": "Acre",
            "display_name": "Acre, Brazil",
            "aoi": {"type": "admin", "ids": ["BRA.1"]},
            "bbox": [-74.0, -11.1, -66.6, -7.1],
        }
    ]


@pytest.mark.asyncio
async def test_list_subregions_returns_areas_ready_for_analysis():
    client = FakeClient()
    server = server_with(client)

    result = await call_tool(
        server, "list_subregions", {"aoi": {"type": "admin", "ids": ["IDN"]}}
    )

    assert client.listed == ({"type": "admin", "ids": ["IDN"]}, "admin", None, 50)
    assert result["structuredContent"] == {
        "total": 34,
        "areas": [{"name": "Papua", "aoi": {"type": "admin", "ids": ["IDN.24"]}}],
    }


@pytest.mark.asyncio
async def test_browse_data_catalog_returns_a_dataset_collection():
    client = FakeClient()
    server = server_with(client)

    result = await call_tool(
        server, "browse_data_catalog", {"dataset": "tree_cover_loss"}
    )

    assert client.browsed == "tree_cover_loss"
    assert result["structuredContent"]["id"] == "tree_cover_loss"


@pytest.mark.asyncio
async def test_get_area_geometry_returns_a_link_instead_of_the_polygon():
    server = server_with(FakeClient())

    result = await call_tool(
        server, "get_area_geometry", {"aoi": {"type": "admin", "ids": ["PER.26.3.2"]}}
    )

    assert result["structuredContent"] == {
        "link": "http://analytics/v0/aois/admin/PER.26.3.2"
    }


class UnavailableLatestClient(FakeClient):
    async def latest_data(self, path):
        raise AnalyticsRequestError("Analytics API returned 503: unavailable")


@pytest.mark.asyncio
async def test_describe_dataset_includes_the_latest_available_data():
    server = server_with(FakeClient())

    result = await call_tool(server, "describe_dataset", {"dataset": "tree_cover_loss"})

    assert result["structuredContent"]["latest"] == LATEST


@pytest.mark.asyncio
async def test_describe_dataset_still_describes_when_latest_data_is_unavailable():
    server = server_with(UnavailableLatestClient())

    result = await call_tool(server, "describe_dataset", {"dataset": "tree_cover_loss"})

    assert not result.get("isError")
    assert "latest" not in result["structuredContent"]
    assert result["structuredContent"]["name"] == "tree_cover_loss"
