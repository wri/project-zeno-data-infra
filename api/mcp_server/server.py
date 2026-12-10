from contextlib import contextmanager
from dataclasses import asdict
from typing import Any

from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_server.analysis_runner import AnalysisRunner
from mcp_server.analytics_client import (
    AnalyticsClient,
    AnalyticsClients,
    AnalyticsRequestError,
)
from mcp_server.catalog import ApiCatalog, UnknownDatasetError

INSTRUCTIONS = """Land change analytics for areas of interest.
Call search_areas to find the area a question is about, list_datasets, then
describe_dataset for the request schema of the chosen dataset, then
run_analysis with a payload matching that schema, using the aoi returned by
search_areas. If the analysis is still pending when run_analysis returns, call
get_analysis with its link."""


@contextmanager
def errors_visible_to_model():
    try:
        yield
    except (AnalyticsRequestError, UnknownDatasetError) as error:
        raise ToolError(str(error)) from error


class McpTools:
    """Tools that call the analytics API as the caller, using the
    authorization their MCP request carried."""

    def __init__(self, clients: AnalyticsClients, runner: AnalysisRunner):
        self.clients = clients
        self.runner = runner

    async def search_areas(
        self,
        name: str,
        ctx: Context,
        area_types: list[str] | None = None,
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        """Find areas by place name, best match first. Each match includes the
        aoi to use in run_analysis payloads. area_types can narrow the search
        to admin, key_biodiversity_area, protected_area or indigenous_land."""
        with errors_visible_to_model():
            client = self.caller_client(ctx)
            matches = await client.search_areas(name, area_types, limit)
            return [asdict(match) for match in matches]

    async def list_datasets(self, ctx: Context) -> list[dict[str, Any]]:
        """List the datasets that can be analyzed."""
        with errors_visible_to_model():
            catalog = await self.catalog(self.caller_client(ctx))
            return [asdict(dataset) for dataset in catalog.datasets()]

    async def describe_dataset(self, dataset: str, ctx: Context) -> dict[str, Any]:
        """Describe a dataset, its cautions, the payload schema it accepts and,
        when the dataset reports it, its latest available data."""
        with errors_visible_to_model():
            client = self.caller_client(ctx)
            catalog = await self.catalog(client)
            description = asdict(catalog.describe(dataset))
            latest_path = catalog.latest_path(dataset)
            if latest_path:
                description.update(await self.latest(client, latest_path))
            return description

    async def run_analysis(
        self, dataset: str, payload: dict[str, Any], ctx: Context
    ) -> dict[str, Any]:
        """Run an analysis of a dataset with a payload matching its schema."""
        with errors_visible_to_model():
            client = self.caller_client(ctx)
            path = (await self.catalog(client)).describe(dataset).path
            return asdict(await self.runner.run(client, path, payload))

    async def get_analysis(self, link: str, ctx: Context) -> dict[str, Any]:
        """Check on an analysis that was still pending, using its link."""
        with errors_visible_to_model():
            client = self.caller_client(ctx)
            return asdict(await self.runner.wait(client, link))

    async def latest(self, client: AnalyticsClient, path: str) -> dict[str, Any]:
        """The latest available data, left out when it cannot be read so the
        rest of the description still reaches the model."""
        try:
            return {"latest": await client.latest_data(path)}
        except AnalyticsRequestError:
            return {}

    def caller_client(self, ctx: Context) -> AnalyticsClient:
        headers = ctx.headers or {}
        return self.clients.for_caller(
            headers.get("authorization"), headers.get("host")
        )

    async def catalog(self, client: AnalyticsClient) -> ApiCatalog:
        return ApiCatalog(await client.openapi_document())


def build_server(tools: McpTools) -> MCPServer:
    server = MCPServer(name="gnw-analytics", instructions=INSTRUCTIONS)
    server.add_tool(tools.search_areas)
    server.add_tool(tools.list_datasets)
    server.add_tool(tools.describe_dataset)
    server.add_tool(tools.run_analysis)
    server.add_tool(tools.get_analysis)
    return server
