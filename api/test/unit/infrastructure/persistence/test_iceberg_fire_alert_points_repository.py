from datetime import date

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DateType, DoubleType, NestedField, StringType

from app.infrastructure.persistence.iceberg_fire_alert_points_repository import (
    IcebergFireAlertPointsRepository,
)

TABLE = "alerts.viirs_fire_alerts"

# The columns the adapter reads, in the pipeline's types
# (pipelines/viirs_fire_alerts/iceberg_alert_store.py). The real table has
# more columns.
ALERT_SCHEMA = Schema(
    NestedField(1, "latitude", DoubleType(), required=True),
    NestedField(2, "longitude", DoubleType(), required=True),
    NestedField(3, "acq_date", DateType(), required=True),
    NestedField(4, "confidence", StringType(), required=False),
)


@pytest.fixture
def catalog(tmp_path):
    catalog = SqlCatalog(
        "test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}"
    )
    catalog.create_namespace("alerts")
    catalog.create_table(TABLE, ALERT_SCHEMA)
    return catalog


def append_alerts(catalog, rows):
    """Append rows of (longitude, latitude, acq_date, confidence code)."""
    longitudes, latitudes, dates, confidences = zip(*rows)
    catalog.load_table(TABLE).append(
        pa.table(
            {
                "latitude": pa.array(latitudes, pa.float64()),
                "longitude": pa.array(longitudes, pa.float64()),
                "acq_date": pa.array(dates, pa.date32()),
                "confidence": pa.array(confidences, pa.string()),
            },
            schema=ALERT_SCHEMA.as_arrow(),
        )
    )


def test_reads_only_points_in_bounds_dates_and_confidences(catalog):
    append_alerts(
        catalog,
        [
            (0.5, 0.5, date(2026, 8, 10), "h"),  # kept
            (0.5, 0.5, date(2026, 8, 10), "n"),  # kept, as nominal
            (0.5, 0.5, date(2026, 8, 10), "l"),  # confidence not asked for
            (1.5, 0.5, date(2026, 8, 10), "h"),  # east of the bounds
            (0.5, 0.5, date(2026, 8, 21), "h"),  # after the window
        ],
    )
    repository = IcebergFireAlertPointsRepository(lambda: catalog, TABLE)

    alerts = repository.read_alert_points(
        [(0, 0, 1, 1)], date(2026, 8, 1), date(2026, 8, 20), ["high", "nominal"]
    ).sort_values("alert_confidence")

    assert alerts.crs == "EPSG:4326"
    assert list(zip(alerts.geometry.x, alerts.geometry.y)) == [(0.5, 0.5)] * 2
    assert list(alerts.alert_date) == [date(2026, 8, 10)] * 2
    assert list(alerts.alert_confidence) == ["high", "nominal"]


def test_reads_only_points_in_one_of_the_boxes(catalog):
    append_alerts(
        catalog,
        [
            (0.5, 0.5, date(2026, 8, 10), "h"),  # in the first box
            (10.5, 10.5, date(2026, 8, 10), "h"),  # in the second box
            (5.5, 5.5, date(2026, 8, 10), "h"),  # between them
        ],
    )
    repository = IcebergFireAlertPointsRepository(lambda: catalog, TABLE)

    alerts = repository.read_alert_points(
        [(0, 0, 1, 1), (10, 10, 11, 11)],
        date(2026, 8, 1),
        date(2026, 8, 20),
        ["high"],
    )

    assert sorted(alerts.geometry.x) == [0.5, 10.5]


# The pipeline's full schema, as the export reads it.
DETAIL_SCHEMA = Schema(
    NestedField(1, "latitude", DoubleType(), required=True),
    NestedField(2, "longitude", DoubleType(), required=True),
    NestedField(3, "acq_date", DateType(), required=True),
    NestedField(4, "acq_time", StringType(), required=True),
    NestedField(5, "confidence", StringType(), required=False),
    NestedField(6, "bright_ti4", DoubleType(), required=False),
    NestedField(7, "bright_ti5", DoubleType(), required=False),
    NestedField(8, "frp", DoubleType(), required=False),
)


def test_reads_point_details_in_the_box_dates_and_confidences(tmp_path):
    catalog = SqlCatalog(
        "test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}"
    )
    catalog.create_namespace("alerts")
    catalog.create_table(TABLE, DETAIL_SCHEMA)
    catalog.load_table(TABLE).append(
        pa.table(
            {
                "latitude": [0.5, 0.25, 0.5, 0.5],
                "longitude": [0.5, 0.75, 1.5, 0.5],
                "acq_date": pa.array(
                    [date(2026, 8, 10), date(2026, 8, 11)] * 2, pa.date32()
                ),
                # An archived row may have lost an early time's leading zero.
                "acq_time": ["130", "1342", "1200", "1200"],
                "confidence": ["h", "n", "h", "l"],
                "bright_ti4": [330.5, 340.0, 330.0, 330.0],
                "bright_ti5": [290.5, 295.0, 290.0, 290.0],
                "frp": [1.5, 12.25, 1.0, 1.0],
            },
            schema=DETAIL_SCHEMA.as_arrow(),
        )
    )
    repository = IcebergFireAlertPointsRepository(lambda: catalog, TABLE)

    details = repository.read_alert_point_details(
        (0, 0, 1, 1), date(2026, 8, 1), date(2026, 8, 20), ["high", "nominal"]
    ).sort_values("alert_time", ignore_index=True)

    assert details.to_dict(orient="list") == {
        "lat": [0.5, 0.25],
        "lon": [0.5, 0.75],
        "alert_date": [date(2026, 8, 10), date(2026, 8, 11)],
        "alert_time": ["0130", "1342"],
        "alert_confidence": ["high", "nominal"],
        "frp": [1.5, 12.25],
        "bright_ti4": [330.5, 340.0],
        "bright_ti5": [290.5, 295.0],
    }
