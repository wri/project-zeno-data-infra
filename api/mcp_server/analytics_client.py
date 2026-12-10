from dataclasses import dataclass
from typing import Any, Protocol

FINISHED_STATUSES = ("saved", "failed")


class AnalyticsRequestError(Exception):
    pass


@dataclass(frozen=True)
class AnalysisState:
    link: str
    status: str
    message: str
    retry_after_seconds: float | None
    result: dict[str, Any] | None
    metadata: dict[str, Any] | None

    @property
    def is_finished(self) -> bool:
        return self.status in FINISHED_STATUSES


@dataclass(frozen=True)
class AreaMatch:
    """An area found by name, with the area of interest to request analyses
    for it."""

    name: str
    display_name: str
    aoi: dict[str, Any]
    bbox: list[float] | None = None


@dataclass(frozen=True)
class Subregion:
    """An area within another, with the area of interest to request analyses
    for it."""

    name: str
    aoi: dict[str, Any]


@dataclass(frozen=True)
class SubregionList:
    """The largest subregions of an area, and how many it has in all."""

    total: int
    areas: list[Subregion]


class AnalyticsClient(Protocol):
    async def openapi_document(self) -> dict[str, Any]: ...

    async def search_areas(
        self, name: str, area_types: list[str] | None, limit: int
    ) -> list[AreaMatch]: ...

    async def latest_data(self, path: str) -> dict[str, Any]: ...

    async def create_analysis(self, path: str, payload: dict[str, Any]) -> str:
        """Start an analysis and return the link to poll for its state."""
        ...

    async def subregions(
        self,
        aoi: dict[str, Any],
        area_type: str,
        level: int | None,
        limit: int,
    ) -> SubregionList: ...

    async def get_analysis(self, link: str) -> AnalysisState: ...

    def geometry_link(self, aoi: dict[str, Any]) -> str:
        """Where the area's boundary can be downloaded as GeoJSON."""
        ...

    async def data_catalog(self, dataset: str | None) -> dict[str, Any]:
        """The STAC catalog of the data behind the datasets, or one dataset's
        collection."""
        ...


class AnalyticsClients(Protocol):
    def for_caller(
        self, authorization: str | None, host: str | None
    ) -> AnalyticsClient:
        """A client that calls the API with the caller's authorization and
        host."""
        ...
