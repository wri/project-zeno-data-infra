"""The first and latest alert dates in the VIIRS admin counts (PZB-1633).

The pipeline keeps a rolling 365 days, so both ends move daily. The API needs:
- the first date, to reject a start date before it with a 422 that names it;
- the latest date, for GET /latest and to say where a result stops.

Like IntegratedAlertsLatestDate, read them from the parquet footer's per-row-group
min/max statistics rather than scanning the column. Ordered for TDD.
"""

from datetime import date
from test.unit.domain.analyzers.test_viirs_fire_alerts_analyzer import COUNTS_SCHEMA

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.infrastructure.external_services.duck_db_query_service import (
    DuckDbPrecalcQueryService,
)
from app.use_cases.viirs_fire_alerts.alert_date_range import (
    AlertDateRange,
    AlertDatesNotFound,
    ViirsFireAlertsDateRange,
)


def write_counts_table(path, rows, row_group_size=None):
    """Like the analyzer test's helper, but can split the file into row groups,
    since each row group carries its own min/max statistics."""
    df = pd.DataFrame(
        rows, columns=["aoi_id", "alert_date", "alert_confidence", "alert_count"]
    )
    df.insert(1, "aoi_type", "admin")
    table = pa.Table.from_pandas(df, schema=COUNTS_SCHEMA, preserve_index=False)
    pq.write_table(table, path, row_group_size=row_group_size)
    return path


async def date_range_of(table_path) -> AlertDateRange:
    return await ViirsFireAlertsDateRange(
        DuckDbPrecalcQueryService(table_uri=str(table_path))
    ).get()


class TestViirsFireAlertsDateRange:
    # 1. Simplest case: one row, so the first and latest dates are the same.
    @pytest.mark.asyncio
    async def test_one_alert_date_is_both_first_and_latest(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [("BRA.14", date(2026, 8, 10), "high", 3)],
        )

        assert await date_range_of(table) == AlertDateRange(
            first="2026-08-10", latest="2026-08-10"
        )

    # 2. The pipeline sorts by aoi_id, not date, so the extremes can be in any
    # row group and for any area or confidence. Put them in the middle ones.
    @pytest.mark.asyncio
    async def test_finds_the_extremes_across_row_groups(self, tmp_path):
        table = write_counts_table(
            tmp_path / "counts.parquet",
            [
                ("BRA", date(2026, 6, 1), "high", 1),
                ("BRA.14", date(2025, 12, 9), "low", 2),  # first, row group 2
                ("IDN", date(2026, 12, 8), "nominal", 3),  # latest, row group 3
                ("IDN.24", date(2026, 7, 1), "high", 4),
            ],
            row_group_size=1,
        )

        assert await date_range_of(table) == AlertDateRange(
            first="2025-12-09", latest="2026-12-08"
        )

    # 3. No dates at all means the pipeline wrote something wrong. Raise, so the
    # router can answer 503 like integrated alerts' /latest does, instead of
    # reporting a range of None.
    @pytest.mark.asyncio
    async def test_raises_when_the_table_has_no_alerts(self, tmp_path):
        table = write_counts_table(tmp_path / "counts.parquet", [])

        with pytest.raises(AlertDatesNotFound):
            await date_range_of(table)
