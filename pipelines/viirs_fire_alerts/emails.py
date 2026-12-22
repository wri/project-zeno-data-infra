"""Daily Fires emails: new VIIRS fire detections in subscribers' dashboard areas.

Emails count detections through the last complete day: the day the latest
admin counts version (viirs_admin_counts_flow) is named after, the day before the
newest alert date, whose alerts are still arriving. So an email normally covers
the whole of the previous UTC day, like the dashboards' daily counts, and the
newest day's detections wait for the next run.

A detection is new if it was appended to the alerts table since the last emails
were sent, whatever its acquisition date, so detections that reach the table
late are still emailed once. Alerts have no ids or append times, so the flow
keeps the keys of the recent detections already emailed
(EMAILED_DETECTIONS_URI), and the new ones are the table's recent detections
without a key there.

A run first saves the new detections as a pending batch (PENDING_PREFIX), then
emails it, recording a sent marker per subscriber. Once every email is sent the
batch's keys are added to the emailed keys and the batch is deleted. A failed run
leaves the batch, and the next run first sends only its unsent emails, then
makes and sends a new batch of the detections appended since, so nothing is
sent twice or missed.

GADM areas at levels 0-2 are instead counted from the daily admin counts
(viirs_admin_counts_flow), so their large geometries are never read. Those
counts have no individual detections, so the new detections in an admin area are
its current counts by date and confidence minus the counts saved when the last
emails were sent (EMAILED_ADMIN_COUNTS_URI), over the same days. A batch keeps
the admin counts it was made from, which become the emailed counts once it's
sent. Since counts only show dates, emails give detection dates, not times.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import partial
from typing import Callable, Optional

import fsspec
import geopandas as gpd
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyarrow import fs as pafs
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, In, LessThanOrEqual
from pyiceberg.table import Table

from pipelines.aois.sources import aoi_geoparquet_uri_by_name
from pipelines.globals import ANALYTICS_BUCKET, GADM_AOIS_URI
from pipelines.subscription_emails import subscriptions as subscriptions_module
from pipelines.subscription_emails.formatting import (
    DASHBOARDS_URL,
    MANAGE_URL,
    MAX_DASHBOARDS,
    dashboard_url,
    format_count,
    format_dates,
)
from pipelines.subscription_emails.sent_markers import SentMarkers
from pipelines.viirs_fire_alerts.firms_area_api import alert_key_columns
from pipelines.zeno_api import Subscription

# The subscriptions' dataset name for VIIRS fire alerts.
VIIRS_DATASET = "viirs"
# The email counts high and nominal confidence detections, not low.
EMAIL_CONFIDENCES = {"h": "high", "n": "nominal"}
DETECTION_COLUMNS = [*alert_key_columns(), "confidence"]
# Detections with acquisition dates more than this many days before the last
# complete day are never emailed, so the emailed keys only need to cover these
# days. The alerts flow only appends alerts from its newest stored date on, so
# late alerts are at most a day or two old; this only matters after an outage.
LOOKBACK_DAYS = 7
# Where the emailed keys, the pending batch and the sent markers live.
VIIRS_FIRE_ALERTS_EMAILS_PREFIX = (
    f"s3://{ANALYTICS_BUCKET}/zonal-statistics/viirs-fire-alerts/subscription-emails"
)
EMAILED_DETECTIONS_URI = f"{VIIRS_FIRE_ALERTS_EMAILS_PREFIX}/emailed_detections.parquet"
EMAILED_ADMIN_COUNTS_URI = (
    f"{VIIRS_FIRE_ALERTS_EMAILS_PREFIX}/emailed_admin_counts.parquet"
)
PENDING_PREFIX = f"{VIIRS_FIRE_ALERTS_EMAILS_PREFIX}/pending"
# Each batch's emails are marked sent per subscriber, with the batch id as run id.
SENT_MARKERS = SentMarkers(f"{VIIRS_FIRE_ALERTS_EMAILS_PREFIX}/sent")


def _fs(uri: str) -> tuple[fsspec.AbstractFileSystem, str]:
    return fsspec.core.url_to_fs(uri)


def email_subscriptions(
    subscriptions: list[Subscription],
) -> tuple[list[Subscription], list[Subscription]]:
    """Split subscriptions into the Fires ones on the AOI types the email covers,
    and the rest (see subscriptions.email_subscriptions)."""
    return subscriptions_module.email_subscriptions(
        subscriptions, VIIRS_DATASET, AOI_GEOMETRY_READERS
    )


# Detections


def lookback_start(last_day: date) -> date:
    return last_day - timedelta(days=LOOKBACK_DAYS - 1)


def read_recent_detections(table: Table, start: date, last_day: date) -> pd.DataFrame:
    """The high and nominal confidence detections acquired from start through
    last_day."""
    rows = table.scan(
        row_filter=And(
            GreaterThanOrEqual("acq_date", start.isoformat()),
            LessThanOrEqual("acq_date", last_day.isoformat()),
            In("confidence", list(EMAIL_CONFIDENCES)),
        ),
        selected_fields=tuple(DETECTION_COLUMNS),
    ).to_arrow()
    return rows.select(DETECTION_COLUMNS).to_pandas()


def new_detections(
    recent: pd.DataFrame, emailed_detections: pd.DataFrame
) -> pd.DataFrame:
    """The recent detections whose keys aren't among the emailed keys."""
    keys = alert_key_columns()
    merged = recent.merge(
        emailed_detections[keys].drop_duplicates(), on=keys, how="left", indicator=True
    )
    return (
        merged[merged["_merge"] == "left_only"]
        .drop(columns="_merge")
        .reset_index(drop=True)
    )


def read_emailed_detections() -> Optional[pd.DataFrame]:
    """The keys of the recent detections already emailed, or None before the
    first run."""
    fs, path = _fs(EMAILED_DETECTIONS_URI)
    if not fs.exists(path):
        return None
    return pd.read_parquet(EMAILED_DETECTIONS_URI)


def write_emailed_detections(detections: pd.DataFrame, start: date) -> None:
    """Save the keys of these emailed detections acquired from start on."""
    keys = detections.loc[detections["acq_date"] >= start, alert_key_columns()]
    fs, path = _fs(EMAILED_DETECTIONS_URI)
    fs.makedirs(fs._parent(path), exist_ok=True)
    keys.reset_index(drop=True).to_parquet(EMAILED_DETECTIONS_URI, index=False)


# The pending batch


def new_batch_id(now: datetime) -> str:
    """A batch id like 20261207T060512.123456Z. To the microsecond, so that a
    run that finishes a pending batch never gives its new batch the same id
    (whose sent markers would then skip the new batch's emails)."""
    return now.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")


def batch_date(batch_id: str) -> date:
    return datetime.strptime(batch_id[:8], "%Y%m%d").date()


@dataclass(frozen=True)
class Batch:
    """New detections to email, as one batch.

    detections: the new detection points, counted in every area except GADM
        levels 0-2.
    admin_counts: the admin counts the batch was made from (see
        read_admin_counts), which become the emailed admin counts once it's
        sent.
    new_admin_counts: admin_counts minus the emailed admin counts, as rows of
        ADMIN_COUNT_COLUMNS with a positive alert_count.
    """

    batch_id: str
    detections: pd.DataFrame
    admin_counts: pd.DataFrame
    new_admin_counts: pd.DataFrame

    def is_empty(self) -> bool:
        return self.detections.empty and self.new_admin_counts.empty


def _pending_uri(batch_id: str, name: str) -> str:
    return f"{PENDING_PREFIX}/{batch_id}/{name}.parquet"


def read_pending_batch() -> Optional[tuple[str, pd.DataFrame, pd.DataFrame]]:
    """The batch id, detections and admin counts of the batch a failed run left
    unsent, if any."""
    fs, path = _fs(PENDING_PREFIX)
    if not fs.exists(path):
        return None
    batch_ids = sorted(
        p.rstrip("/").rsplit("/", 1)[-1] for p in fs.ls(path, detail=False)
    )
    if not batch_ids:
        return None
    if len(batch_ids) > 1:
        raise RuntimeError(f"More than one pending VIIRS email batch: {batch_ids}")
    (batch_id,) = batch_ids
    return (
        batch_id,
        pd.read_parquet(_pending_uri(batch_id, "detections")),
        pd.read_parquet(_pending_uri(batch_id, "admin_counts")),
    )


def write_pending_batch(batch: Batch) -> None:
    fs, path = _fs(f"{PENDING_PREFIX}/{batch.batch_id}")
    fs.makedirs(path, exist_ok=True)
    batch.detections.to_parquet(_pending_uri(batch.batch_id, "detections"), index=False)
    batch.admin_counts.to_parquet(
        _pending_uri(batch.batch_id, "admin_counts"), index=False
    )


def delete_pending_batch(batch_id: str) -> None:
    fs, path = _fs(f"{PENDING_PREFIX}/{batch_id}")
    fs.rm(path, recursive=True)


# Admin counts (GADM levels 0-2)

ADMIN_COUNT_COLUMNS = ["aoi_id", "alert_date", "alert_confidence", "alert_count"]


def read_last_complete_day(latest_uri: str) -> Optional[date]:
    """The last complete day: the date of the latest admin counts version (e.g.
    v20261214), from its latest marker, or None if there's no marker yet."""
    fs, path = _fs(latest_uri)
    if not fs.exists(path):
        return None
    with fs.open(path, "r") as f:
        version = f.read().strip()
    return datetime.strptime(version, "v%Y%m%d").date()


def is_counted_admin_area(aoi_id: str) -> bool:
    """Whether a GADM aoi_id is at level 0-2 (e.g. BRA, BRA.14 or BRA.14.3), so
    it's in the admin counts."""
    return aoi_id.count(".") <= 2


def read_admin_counts(uri: str, start: date, last_day: date) -> pd.DataFrame:
    """The high and nominal confidence counts of every admin area by alert date
    from start through last_day, from an admin counts file
    (viirs_admin_counts_flow). The file normally ends on last_day already; the
    filter also keeps out a partial newest day from an older file."""
    counts = pd.read_parquet(
        uri,
        columns=ADMIN_COUNT_COLUMNS,
        filters=[
            ("alert_date", ">=", start),
            ("alert_date", "<=", last_day),
            ("alert_confidence", "in", list(EMAIL_CONFIDENCES.values())),
        ],
    )
    counts["alert_confidence"] = counts["alert_confidence"].astype(str)
    return counts.reset_index(drop=True)


def read_emailed_admin_counts() -> Optional[pd.DataFrame]:
    """The admin counts when the last emails were sent, or None before the
    first run."""
    fs, path = _fs(EMAILED_ADMIN_COUNTS_URI)
    if not fs.exists(path):
        return None
    return pd.read_parquet(EMAILED_ADMIN_COUNTS_URI)


def write_emailed_admin_counts(counts: pd.DataFrame, start: date) -> None:
    """Save these emailed admin counts, from start on."""
    fs, path = _fs(EMAILED_ADMIN_COUNTS_URI)
    fs.makedirs(fs._parent(path), exist_ok=True)
    counts[counts["alert_date"] >= start].reset_index(drop=True).to_parquet(
        EMAILED_ADMIN_COUNTS_URI, index=False
    )


def new_admin_counts(
    current: pd.DataFrame, emailed_admin_counts: pd.DataFrame
) -> pd.DataFrame:
    """The current admin counts minus the emailed ones, by area, date and
    confidence, keeping the rows with new detections. Counts only grow as
    detections are appended, so the difference counts those appended since."""
    keys = ADMIN_COUNT_COLUMNS[:-1]
    merged = current.merge(
        emailed_admin_counts[ADMIN_COUNT_COLUMNS],
        on=keys,
        how="left",
        suffixes=("", "_emailed"),
    )
    merged["alert_count"] = merged["alert_count"] - merged[
        "alert_count_emailed"
    ].fillna(0).astype("int64")
    new = merged[merged["alert_count"] > 0][ADMIN_COUNT_COLUMNS]
    return new.reset_index(drop=True)


def summarize_admin_counts(counts: pd.DataFrame) -> pd.DataFrame:
    """Sum admin counts by area into columns COUNT_COLUMNS."""
    if counts.empty:
        return pd.DataFrame(columns=COUNT_COLUMNS)
    grouped = counts.groupby("aoi_id")
    summary = pd.DataFrame(
        {
            name: counts["alert_count"]
            .where(counts["alert_confidence"] == name, 0)
            .groupby(counts["aoi_id"])
            .sum()
            for name in EMAIL_CONFIDENCES.values()
        }
    )
    summary["first_date"] = grouped["alert_date"].min()
    summary["last_date"] = grouped["alert_date"].max()
    return summary.rename_axis("aoi_id").reset_index()[COUNT_COLUMNS]


# Counts by area

# The index of each aoi_id's row group, written beside an AOI GeoParquet.
ROW_GROUP_INDEX_NAME = "aoi_row_groups.parquet"


def _read_geoparquet_geometries(uri: str, aoi_ids: list[str]) -> gpd.GeoDataFrame:
    """The geometries of these aoi_ids from an AOI GeoParquet, reading only the
    row groups that hold them.

    The AOI pipeline (pipelines/aois/stages.write_geoparquet) sorts the files
    spatially, for the API's queries of the AOIs in an area, so their aoi_id
    statistics can't narrow a read by id (a filter on aoi_id would read all 5 GB
    of WDPA). It writes an index of each id's row group beside each file
    (aoi_row_groups.parquet), which is used instead, as the API does. A file
    without an index, like the GADM AOIs, which are sorted by id, is narrowed
    by its aoi_id statistics."""
    filesystem, path = pafs.FileSystem.from_uri(uri)
    parquet_file = pq.ParquetFile(path, filesystem=filesystem, pre_buffer=True)
    ids = pa.array(aoi_ids, type=pa.string())
    index_path = path.rsplit("/", 1)[0] + "/" + ROW_GROUP_INDEX_NAME
    if filesystem.get_file_info(index_path).type == pafs.FileType.File:
        index = pq.read_table(index_path, filesystem=filesystem)
        listed = index.filter(pc.is_in(index["aoi_id"], value_set=ids))
        row_groups = sorted(set(listed["row_group"].to_pylist()))
    else:
        row_groups = _row_groups_spanning(parquet_file.metadata, aoi_ids)
    table = parquet_file.read_row_groups(row_groups, columns=["aoi_id", "geometry"])
    table = table.filter(pc.is_in(table["aoi_id"], value_set=ids))
    return gpd.GeoDataFrame.from_arrow(table)


def _row_groups_spanning(metadata: pq.FileMetaData, aoi_ids: list[str]) -> list[int]:
    """The row groups whose aoi_id range covers any of the ids (or that have no
    aoi_id statistics). Selective only in a file sorted by id."""
    names = [metadata.schema.column(i).path for i in range(metadata.num_columns)]
    column = names.index("aoi_id")
    spanning = []
    for group in range(metadata.num_row_groups):
        statistics = metadata.row_group(group).column(column).statistics
        if (
            statistics is None
            or not statistics.has_min_max
            or any(statistics.min <= aoi_id <= statistics.max for aoi_id in aoi_ids)
        ):
            spanning.append(group)
    return spanning


def read_custom_aoi_geometries(aoi_ids: list[str]) -> gpd.GeoDataFrame:
    """The geometries of custom AOIs, as currently saved by the API."""
    table = load_catalog("aois").load_table("custom.custom_aois")
    rows = (
        table.scan(
            row_filter=In("aoi_id", aoi_ids), selected_fields=("aoi_id", "geometry")
        )
        .to_arrow()
        .to_pandas()
    )
    return gpd.GeoDataFrame(
        {"aoi_id": rows["aoi_id"]},
        geometry=gpd.GeoSeries.from_wkb(rows["geometry"]),
        crs="EPSG:4326",
    )


# How the email reads each AOI type's geometries (names are read as in the
# integrated alerts email).
AOI_GEOMETRY_READERS: dict[str, Callable[[list[str]], gpd.GeoDataFrame]] = {
    "admin": partial(_read_geoparquet_geometries, GADM_AOIS_URI),
    "custom": read_custom_aoi_geometries,
    "protected_area": lambda ids: _read_geoparquet_geometries(
        aoi_geoparquet_uri_by_name("wdpa"), ids
    ),
    "key_biodiversity_area": lambda ids: _read_geoparquet_geometries(
        aoi_geoparquet_uri_by_name("kba"), ids
    ),
    "indigenous_land": lambda ids: _read_geoparquet_geometries(
        aoi_geoparquet_uri_by_name("landmark"), ids
    ),
}


def read_geometries(
    aoi_ids_by_type: dict[str, list[str]],
) -> dict[str, gpd.GeoDataFrame]:
    return {
        aoi_type: AOI_GEOMETRY_READERS[aoi_type](aoi_ids)
        for aoi_type, aoi_ids in aoi_ids_by_type.items()
    }


COUNT_COLUMNS = ["aoi_id", "high", "nominal", "first_date", "last_date"]


def count_detections(detections: pd.DataFrame, aois: gpd.GeoDataFrame) -> pd.DataFrame:
    """Count the detections within each AOI by confidence, with the first and
    last acquisition dates, as columns COUNT_COLUMNS. AOIs without detections
    have no row."""
    if detections.empty or aois.empty:
        return pd.DataFrame(columns=COUNT_COLUMNS)
    points = gpd.GeoDataFrame(
        {
            "confidence": detections["confidence"].to_numpy(),
            "acq_date": detections["acq_date"].to_numpy(),
        },
        geometry=gpd.points_from_xy(detections["longitude"], detections["latitude"]),
        crs="EPSG:4326",
    )
    joined = points.sjoin(aois[["aoi_id", "geometry"]].to_crs(4326), predicate="within")
    if joined.empty:
        return pd.DataFrame(columns=COUNT_COLUMNS)
    grouped = joined.groupby("aoi_id")
    counts = pd.DataFrame(
        {
            confidence_name: joined["confidence"]
            .eq(code)
            .groupby(joined["aoi_id"])
            .sum()
            for code, confidence_name in EMAIL_CONFIDENCES.items()
        }
    )
    counts["first_date"] = grouped["acq_date"].min()
    counts["last_date"] = grouped["acq_date"].max()
    return counts.rename_axis("aoi_id").reset_index()[COUNT_COLUMNS]


# Emails


def build_emails(
    subscriptions: list[Subscription],
    counts: dict[str, pd.DataFrame],
    names: dict[str, dict[str, str]],
) -> dict[str, dict]:
    """The SparkPost substitution_data of each subscriber's email, by email
    address. Counts and names are by AOI type, then aoi_id. Each dashboard with
    new detections is a row; rows are ranked by total count and only the top
    MAX_DASHBOARDS are shown. Subscribers whose dashboards have no new
    detections get no email."""
    counts_by_aoi = {
        aoi_type: type_counts.set_index("aoi_id")
        for aoi_type, type_counts in counts.items()
    }
    dashboards_by_email: dict[str, dict[str, dict]] = defaultdict(dict)
    for subscription in subscriptions:
        type_counts = counts_by_aoi.get(subscription.aoi_type)
        if type_counts is None or subscription.aoi_id not in type_counts.index:
            continue
        row = type_counts.loc[subscription.aoi_id]
        high, nominal = int(row.high), int(row.nominal)
        if high + nominal == 0:
            continue
        type_names = names.get(subscription.aoi_type, {})
        # Keyed by dashboard, so a dashboard subscribed twice is shown once.
        dashboards_by_email[subscription.user_email][subscription.dashboard_id] = {
            "dashboard_id": subscription.dashboard_id,
            "name": type_names.get(subscription.aoi_id, subscription.aoi_id),
            "high": high,
            "nominal": nominal,
            "total": high + nominal,
            "first_date": row.first_date,
            "last_date": row.last_date,
        }

    emails = {}
    for email, dashboards in dashboards_by_email.items():
        ranked = sorted(dashboards.values(), key=lambda d: (-d["total"], d["name"]))
        shown = ranked[:MAX_DASHBOARDS]
        detection_count = sum(d["total"] for d in ranked)
        emails[email] = {
            "detection_count": detection_count,
            "total_detections": format_count(detection_count),
            "dashboard_count": len(ranked),
            "more_dashboard_count": len(ranked) - len(shown),
            "detection_dates": format_dates(
                min(d["first_date"] for d in ranked),
                max(d["last_date"] for d in ranked),
            ),
            "dashboards_url": DASHBOARDS_URL,
            "manage_url": MANAGE_URL,
            "dashboards": [
                {
                    "dashboard_id": d["dashboard_id"],
                    "name": d["name"],
                    "url": dashboard_url(d["dashboard_id"]),
                    "total": format_count(d["total"]),
                    "high": format_count(d["high"]),
                    "nominal": format_count(d["nominal"]),
                }
                for d in shown
            ],
        }
    return emails


def delete_old_sent_markers(today: date) -> int:
    """Delete the sent markers of batches made more than SENT_MARKER_DAYS days
    before today, and return how many batches' markers were deleted."""
    return SENT_MARKERS.delete_old(today, batch_date)
