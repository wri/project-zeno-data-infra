from typing import Dict

from app.domain.analyzers.analyzer import Analyzer
from app.domain.models.analysis import Analysis
from app.domain.repositories.precomputed_table import sql_string_list
from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.models.land_change.viirs_fire_alerts import ViirsFireAlertsAnalyticsIn


class ViirsFireAlertsAnalyzer(Analyzer):
    """List the newest VIIRS alert pixels in an admin area
    (one per request) date and confidence"""

    input_model = ViirsFireAlertsAnalyticsIn

    def __init__(
        self, counts_table: DuckDbPrecalcQueryService, input_uris: Dict[str, str]
    ):
        self.counts_table = counts_table
        self.input_uris = input_uris

    async def analyze(self, analysis: Analysis) -> None:
        analytics_in = self.input_model(**analysis.metadata)

        query = self.build_precomputed_query(analytics_in, analytics_in.aoi.ids)

        result = await self.counts_table.execute(query)

        analysis.result = result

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
