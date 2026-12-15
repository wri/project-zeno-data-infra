from dataclasses import dataclass


class AlertDatesNotFound(Exception):
    """The admin counts have no alert dates to report."""


@dataclass(frozen=True)
class AlertDateRange:
    """The first and latest alert dates in the counts, as YYYY-MM-DD."""

    first: str
    latest: str


class ViirsFireAlertsDateRange:
    """First and latest dates with any alert in the VIIRS admin counts. The
    pipeline keeps a rolling year, so both move daily."""

    def __init__(self, duckdb_query_service):
        self.duckdb_query_service = duckdb_query_service

    async def get(self) -> AlertDateRange:
        data = await self.duckdb_query_service.execute(self.build_date_range_query())
        first, latest = data["first_date"][0], data["latest_date"][0]
        if first is None or latest is None:
            raise AlertDatesNotFound()
        return AlertDateRange(first=first, latest=latest)

    @staticmethod
    def build_date_range_query() -> str:
        # The parquet footer stores the min and max alert_date of each row group,
        # so reading the metadata avoids scanning the whole column. An empty file
        # has no statistics, so both come back NULL.
        return (
            "SELECT "
            "STRFTIME(MIN(CAST(stats_min_value AS DATE)), '%Y-%m-%d') AS first_date, "
            "STRFTIME(MAX(CAST(stats_max_value AS DATE)), '%Y-%m-%d') AS latest_date "
            "FROM parquet_metadata(data_source) "
            "WHERE path_in_schema = 'alert_date'"
        )
