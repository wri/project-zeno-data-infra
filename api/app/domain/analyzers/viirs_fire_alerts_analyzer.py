from typing import Dict, Optional, Tuple

import newrelic.agent as nr_agent

from app.domain.analyzers.analyzer import Analyzer
from app.domain.models.analysis import Analysis
from app.domain.repositories.precomputed_table import sql_string_list
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.models.land_change.viirs_fire_alerts import ViirsFireAlertsAnalyticsIn
from app.use_cases.viirs_fire_alerts.alert_date_range import (
    AlertDatesNotFound,
    ViirsFireAlertsDateRange,
)


class ViirsFireAlertsAnalyzer(Analyzer):
    """Count VIIRS fire alerts by day and confidence for admin areas, from the
    precomputed admin counts. The metadata states the first and latest alert
    dates in the data, so a window reaching past either end shows where the
    counts begin and stop."""

    input_model = ViirsFireAlertsAnalyticsIn

    def __init__(
        self, counts_table: DuckDbPrecalcQueryService, input_uris: Dict[str, str]
    ):
        self.counts_table = counts_table
        self.input_uris = input_uris

    @nr_agent.function_trace(name="ViirsFireAlertsAnalyzer.analyze")
    async def analyze(self, analysis: Analysis) -> None:
        analytics_in = self.input_model(**analysis.metadata)

        query = self.build_precomputed_query(analytics_in, analytics_in.aoi.ids)

        result = await self.counts_table.execute(query)
        first_alert_date, latest_alert_date = await self.alert_date_range()

        analysis.result = result
        analysis.metadata = {
            **analysis.metadata,
            "first_alert_date": first_alert_date,
            "latest_alert_date": latest_alert_date,
        }

    async def alert_date_range(self) -> Tuple[Optional[str], Optional[str]]:
        """The first and newest alert dates in the counts, from the parquet
        footer like integrated alerts' latest date; Nones if the counts are
        empty."""
        try:
            date_range = await ViirsFireAlertsDateRange(self.counts_table).get()
        except AlertDatesNotFound:
            return None, None
        return date_range.first, date_range.latest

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
