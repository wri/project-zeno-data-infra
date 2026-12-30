import asyncio
from typing import Dict, Optional, Tuple

import geopandas as gpd
import newrelic.agent as nr_agent
import pandas as pd
from shapely.geometry import shape

from app.domain.analyzers.analyzer import Analyzer
from app.domain.models.analysis import Analysis
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.domain.repositories.fire_alert_points_repository import (
    FireAlertPointsRepository,
)
from app.domain.repositories.precomputed_table import sql_string_list
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.models.land_change.viirs_fire_alerts import (
    ViirsFireAlertsAnalyticsIn,
    parse_date,
)
from app.use_cases.viirs_fire_alerts.alert_date_range import (
    AlertDatesNotFound,
    ViirsFireAlertsDateRange,
)

GROUP_COLUMNS = ["aoi_id", "alert_date", "alert_confidence"]
RESULT_COLUMNS = ["aoi_id", "aoi_type", "alert_date", "alert_confidence", "alert_count"]


class ViirsFireAlertsAnalyzer(Analyzer):
    """Count VIIRS fire alerts by day and confidence: admin areas down to
    level 2 from the precomputed admin counts, other areas on the fly from the
    alert points.
    The metadata states the first and latest alert dates in the admin counts,
    so a window reaching past either end shows where the counts begin and
    stop."""

    input_model = ViirsFireAlertsAnalyticsIn

    def __init__(
        self,
        counts_table: DuckDbPrecalcQueryService,
        alert_points: FireAlertPointsRepository,
        aoi_geometry_repository: AoiGeometryRepository,
        input_uris: Dict[str, str],
        otf_timeout_seconds: float,
    ):
        self.counts_table = counts_table
        self.alert_points = alert_points
        self.aoi_geometry_repository = aoi_geometry_repository
        self.input_uris = input_uris
        self.otf_timeout_seconds = otf_timeout_seconds

    @nr_agent.function_trace(name="ViirsFireAlertsAnalyzer.analyze")
    async def analyze(self, analysis: Analysis) -> None:
        analytics_in = self.input_model(**analysis.metadata)
        first_alert_date, latest_alert_date = await self.alert_date_range()

        if analytics_in.aoi.has_precomputed_results():
            result = await self.counts_table.execute(
                self.build_precomputed_query(analytics_in, analytics_in.aoi.ids)
            )
        else:
            # Bounded so a hung read fails the analysis instead of leaving it
            # pending.
            result = await asyncio.wait_for(
                self.count_areas_on_the_fly(
                    analytics_in, first_alert_date, latest_alert_date
                ),
                timeout=self.otf_timeout_seconds,
            )

        analysis.result = result
        analysis.metadata = {
            **analysis.metadata,
            "first_alert_date": first_alert_date,
            "latest_alert_date": latest_alert_date,
        }

    async def alert_date_range(self) -> Tuple[Optional[str], Optional[str]]:
        """Read the first and newest alert dates in the counts, from the parquet
        footer like integrated alerts' latest date; Nones if the counts are
        empty."""
        try:
            date_range = await ViirsFireAlertsDateRange(self.counts_table).get()
        except AlertDatesNotFound:
            return None, None
        return date_range.first, date_range.latest

    async def count_areas_on_the_fly(
        self,
        analytics_in: ViirsFireAlertsAnalyticsIn,
        first_alert_date: Optional[str],
        latest_alert_date: Optional[str],
    ) -> Dict[str, list]:
        """Count the alert points in each area, over the request's days that the
        admin counts hold."""
        if first_alert_date is None or latest_alert_date is None:
            return {column: [] for column in RESULT_COLUMNS}
        # The raw points still hold the partial newest day, which the admin
        # counts leave out; counting the same days keeps both in step.
        start_date = max(
            parse_date(analytics_in.start_date), parse_date(first_alert_date)
        )
        end_date = min(parse_date(analytics_in.end_date), parse_date(latest_alert_date))
        if start_date > end_date:
            return {column: [] for column in RESULT_COLUMNS}

        areas = await self.read_areas(analytics_in)
        alerts = await asyncio.to_thread(
            self.alert_points.read_alert_points,
            list(areas.bounds.itertuples(index=False, name=None)),
            start_date,
            end_date,
            analytics_in.alert_confidence,
        )
        counts = await asyncio.to_thread(
            count_alerts_in_areas, alerts, areas, analytics_in.aoi.type
        )
        return counts.to_dict(orient="list")

    async def read_areas(
        self, analytics_in: ViirsFireAlertsAnalyticsIn
    ) -> gpd.GeoDataFrame:
        """Read the request's areas as aoi_id and geometry: a drawn area from its
        features, any other from the geometry repository, once per id."""
        aoi = analytics_in.aoi
        if aoi.type == "feature_collection":
            geometries = [
                shape(feature["geometry"])
                for feature in aoi.feature_collection["features"]
            ]
        else:
            # A repeated id would load its area twice and count its alerts
            # twice; drawn areas already reject repeated feature ids.
            aoi = aoi.model_copy(update={"ids": list(dict.fromkeys(aoi.ids))})
            geometries, _ = await self.aoi_geometry_repository.load(aoi)
        return gpd.GeoDataFrame({"aoi_id": aoi.ids}, geometry=geometries, crs=4326)

    def build_precomputed_query(
        self, analytics_in: ViirsFireAlertsAnalyticsIn, aoi_ids
    ) -> str:
        # The precomputed parquets are keyed by aoi_id (preaggregated to each GADM
        # level for admin areas), so a single scan filtered by aoi_id serves every
        # request.
        start_date = analytics_in.start_date
        end_date = analytics_in.end_date
        id_list = sql_string_list(aoi_ids)
        desired_conf = sql_string_list(analytics_in.alert_confidence)

        return (
            "SELECT aoi_id, "
            "aoi_type, "
            "STRFTIME(alert_date, '%Y-%m-%d') AS alert_date, "
            "alert_confidence, "
            "alert_count "
            "FROM data_source "
            f"WHERE aoi_id IN ({id_list}) "
            f"AND alert_confidence IN ({desired_conf}) "
            f"AND alert_date BETWEEN DATE '{start_date}' AND DATE '{end_date}' "
            "ORDER BY aoi_id, alert_date, alert_confidence"
        )


def count_alerts_in_areas(
    alerts: gpd.GeoDataFrame, areas: gpd.GeoDataFrame, aoi_type: str
) -> pd.DataFrame:
    """Count alert points per area, date and confidence, in the admin result's
    columns and order. A point in two overlapping areas counts in both."""
    # The same join as the admin counts pipeline, so a point exactly on an
    # edge is left out of both.
    joined = alerts.sjoin(areas[["aoi_id", "geometry"]], predicate="within")
    counts = (
        joined.groupby(GROUP_COLUMNS, observed=True)
        .size()
        .rename("alert_count")
        .reset_index()
    )
    counts["alert_date"] = pd.to_datetime(counts.alert_date).dt.strftime("%Y-%m-%d")
    counts["aoi_type"] = aoi_type
    return counts[RESULT_COLUMNS].sort_values(GROUP_COLUMNS, ignore_index=True)
