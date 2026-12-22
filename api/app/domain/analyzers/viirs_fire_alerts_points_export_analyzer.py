import asyncio
import tempfile
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, Iterator, Optional, Tuple, Type

import newrelic.agent as nr_agent
import numpy as np
import pandas as pd
import shapely
from shapely.geometry.base import BaseGeometry

from app.domain.analyzers.analyzer import Analyzer
from app.domain.models.analysis import Analysis
from app.domain.repositories.alert_points_file import AlertPointsFile
from app.domain.repositories.aoi_geometry_repository import AoiGeometryRepository
from app.domain.repositories.fire_alert_points_repository import (
    EXPORT_DETAIL_COLUMNS,
    FireAlertPointsRepository,
)
from app.models.common.alert_points_export import POINTS_EXPORT_MAX_POINTS
from app.models.land_change.viirs_fire_alerts import (
    CONFIDENCE_ORDER,
    POINTS_EXPORT_ANALYTICS_NAME,
    ViirsFireAlertsPointsExportIn,
    parse_date,
)
from app.use_cases.viirs_fire_alerts.alert_date_range import AlertDateRange

# Newest first, then by place, so the same request always writes the same file.
SORT_COLUMNS = ["alert_date", "alert_time", "lat", "lon"]
SORT_ASCENDING = [False, False, True, True]


class ViirsFireAlertsPointsExportAnalyzer(Analyzer):
    """Write the newest VIIRS fire detections in one area, up to the export cap,
    to a file in the requested format in an export file store.

    Only the days the admin counts hold are served (date_range), so the file
    covers the same days as the daily totals: the last 365, without the
    incomplete newest day. The points table has no cursor, so detections are
    read a calendar month at a time, newest month first. The table is
    partitioned by month, so each read touches one partition, and memory stays
    bounded by a month of detections in the area's bounding box rather than the
    cap.
    """

    def __init__(
        self,
        points_repository: FireAlertPointsRepository,
        file_store,
        geometry_repository: AoiGeometryRepository,
        file_types: Dict[str, Type[AlertPointsFile]],
        version: str,
        date_range: AlertDateRange,
        input_uris: Dict[str, str],
        otf_timeout_seconds: float,
    ):
        self.points_repository = points_repository
        self.file_store = file_store
        self.geometry_repository = geometry_repository
        self.file_types = file_types
        self.version = version
        self.date_range = date_range
        self.input_uris = input_uris
        self.otf_timeout_seconds = otf_timeout_seconds

    @nr_agent.function_trace(name="ViirsFireAlertsPointsExportAnalyzer.analyze")
    async def analyze(self, analysis: Analysis) -> None:
        analytics_in = ViirsFireAlertsPointsExportIn(**analysis.metadata)
        (aoi_id,) = analytics_in.aoi.ids
        (geometry,), _ = await self.geometry_repository.load(analytics_in.aoi)
        start_date, end_date = self.served_dates(analytics_in)
        alerts = self.served_alerts_metadata(start_date, end_date)

        file_type = self.file_types[analytics_in.format]
        name = (
            f"viirs_fire_alerts_{aoi_id}_"
            f"{alerts['start_date'] or 'none'}_{alerts['end_date'] or 'none'}"
        )
        # The thumbprint holds the version too, but the version in the key
        # keeps each day's files together.
        file_key = (
            f"{POINTS_EXPORT_ANALYTICS_NAME}/{self.version}/"
            f"{analytics_in.thumbprint()}.{file_type.extension}"
        )
        with tempfile.TemporaryDirectory() as export_dir:
            path = Path(export_dir) / f"{name}.{file_type.extension}"
            export_file = file_type(path)
            point_count, more = 0, False
            # The requested dates lie outside the served days, so nothing is
            # served.
            if start_date <= end_date:
                # Bounded so a hung read fails the analysis instead of leaving
                # it pending.
                point_count, more = await asyncio.wait_for(
                    self.write_points(
                        export_file, geometry, start_date, end_date, analytics_in
                    ),
                    timeout=self.otf_timeout_seconds,
                )
            if point_count == 0:
                # Pages are written only when they hold points, so write the
                # header (or the empty layer) here.
                empty = pd.DataFrame(columns=EXPORT_DETAIL_COLUMNS)
                await asyncio.to_thread(export_file.append, empty)
            await asyncio.to_thread(export_file.close)
            await self.file_store.write_file(file_key, path, file_type.content_type)

        analysis.result = {
            "file_key": file_key,
            "filename": f"{name}.{file_type.extension}",
            "format": analytics_in.format,
            "point_count": point_count,
        }
        analysis.metadata = {
            **analysis.metadata,
            "alerts": alerts,
            "truncated": {aoi_id: more},
        }

    async def write_points(
        self,
        export_file: AlertPointsFile,
        geometry: BaseGeometry,
        start_date: date,
        end_date: date,
        analytics_in: ViirsFireAlertsPointsExportIn,
    ) -> Tuple[int, bool]:
        """Write the newest detections inside geometry to the file a month at a
        time, up to the export cap. Returns how many were written and whether
        more matched."""
        shapely.prepare(geometry)
        confidences = analytics_in.alert_confidence or list(CONFIDENCE_ORDER)
        point_count = 0
        for month_start, month_end in months_newest_first(start_date, end_date):
            alerts = await asyncio.to_thread(
                self.points_repository.read_alert_point_details,
                geometry.bounds,
                month_start,
                month_end,
                confidences,
            )
            page = await asyncio.to_thread(newest_inside, alerts, geometry)
            room = POINTS_EXPORT_MAX_POINTS - point_count
            if len(page) > room:
                if room > 0:
                    await asyncio.to_thread(export_file.append, page.head(room))
                return POINTS_EXPORT_MAX_POINTS, True
            if len(page) > 0:
                await asyncio.to_thread(export_file.append, page)
                point_count += len(page)
        return point_count, False

    def served_dates(
        self, analytics_in: ViirsFireAlertsPointsExportIn
    ) -> Tuple[date, date]:
        """The request's date range clipped to the days the counts hold. start >
        end when they don't overlap."""
        first = parse_date(self.date_range.first)
        latest = parse_date(self.date_range.latest)
        start = _parse_optional_date(analytics_in.start_date)
        end = _parse_optional_date(analytics_in.end_date)
        return (
            first if start is None else max(start, first),
            latest if end is None else min(end, latest),
        )

    def served_alerts_metadata(
        self, start_date: date, end_date: date
    ) -> Dict[str, Optional[str]]:
        """The version and the stored and served date ranges, in the keys the
        integrated alerts export uses. The served dates are None when nothing
        overlaps."""
        served = start_date <= end_date
        return {
            "version": self.version,
            "latest_alert_date": self.date_range.latest,
            "stored_start_date": self.date_range.first,
            "stored_end_date": self.date_range.latest,
            "start_date": start_date.isoformat() if served else None,
            "end_date": end_date.isoformat() if served else None,
        }


def _parse_optional_date(value: Optional[str]) -> Optional[date]:
    return None if value is None else parse_date(value)


def months_newest_first(start: date, end: date) -> Iterator[Tuple[date, date]]:
    """Split start to end (both included) at month starts, newest month
    first."""
    month_end = end
    while month_end >= start:
        month_start = max(month_end.replace(day=1), start)
        yield month_start, month_end
        month_end = month_start - timedelta(days=1)


def newest_inside(alerts: pd.DataFrame, geometry: BaseGeometry) -> pd.DataFrame:
    """The detections inside geometry, newest first, with ISO dates and plain
    string confidences, ready to write."""
    # The same test as the counts' "within" join, so a point exactly on an
    # edge is left out of both.
    inside = alerts[
        shapely.contains_xy(
            geometry,
            alerts["lon"].to_numpy(dtype=float),
            alerts["lat"].to_numpy(dtype=float),
        )
    ]
    inside = inside.sort_values(
        SORT_COLUMNS, ascending=SORT_ASCENDING, ignore_index=True
    )
    # A month holds at most 31 distinct dates, so format those once and index
    # into them rather than formatting every row.
    date_codes, dates = pd.factorize(inside["alert_date"])
    iso_dates = np.array([d.isoformat() for d in dates], dtype=object)
    return inside.assign(
        alert_date=iso_dates[date_codes],
        alert_confidence=inside["alert_confidence"].astype(str),
    )[EXPORT_DETAIL_COLUMNS]
