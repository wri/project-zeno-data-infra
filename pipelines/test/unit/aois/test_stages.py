import geopandas as gpd
import pyarrow.parquet as pq
import pytest
from pipelines.aois.geometry_repair import repair_geometries
from pipelines.aois.stages import (
    changed_aois,
    drop_missing_ids,
    normalize,
    with_area_ha,
    write_geoparquet,
)
from pipelines.aois.vector_file_source import VectorFileSource
from shapely import Point, Polygon, box

SOURCE = VectorFileSource(
    source="wdpa",
    version="v202512",
    uri="s3://bucket/wdpa.gdb.zip",
    id_column="site_pid",
)


@pytest.fixture
def raw_features():
    return gpd.GeoDataFrame(
        {"SITE_PID": [101, 102], "NAME": ["Yosemite", "Iguazu"]},
        geometry=[box(0, 0, 1, 1), box(1, 1, 2, 2)],
        crs="EPSG:4326",
    )


def features(ids, geometries, **columns):
    return gpd.GeoDataFrame(
        {"aoi_id": ids, **columns}, geometry=geometries, crs="EPSG:4326"
    )


def test_normalize_assigns_string_ids_and_keeps_lowercased_attributes(
    raw_features,
):
    normalized = normalize(raw_features, SOURCE)

    assert list(normalized.aoi_id) == ["101", "102"]
    assert list(normalized.name) == ["Yosemite", "Iguazu"]


def test_normalize_drops_the_source_columns_named_in_any_case(raw_features):
    source = VectorFileSource(
        source="kba",
        version="v20250911",
        uri="s3://bucket/kba.zip",
        id_column="site_pid",
        dropped_columns=("shape_area",),
    )
    raw = raw_features.assign(Shape_Area=[1.0, 2.0])

    assert "shape_area" not in normalize(raw, source).columns


def test_rows_without_an_id_are_dropped():
    identified = features(["1", None], [box(0, 0, 1, 1), box(1, 1, 2, 2)])

    assert list(drop_missing_ids(identified).aoi_id) == ["1"]


def test_changed_aois_report_removed_and_repaired_features():
    bowtie = Polygon([(0, 0), (2, 2), (2, 0), (0, 2), (0, 0)])
    collinear = Polygon([(0, 0), (1, 1), (2, 2), (0, 0)])
    normalized = features(
        [None, "2", "3", "4"],
        [box(0, 0, 1, 1), bowtie, collinear, box(0, 0, 1, 1)],
        name=["A", "B", "C", "D"],
    )
    identified = drop_missing_ids(normalized)
    _, repair_report = repair_geometries(identified)

    report = changed_aois(normalized, identified, repair_report)

    assert report.drop(columns="detail").to_dict("records") == [
        {
            "aoi_id": None,
            "change": "removed",
            "reason": "missing_id",
            "source_attributes": '{"name":"A"}',
        },
        {
            "aoi_id": "2",
            "change": "repaired",
            "reason": "invalid_geometry",
            "source_attributes": '{"name":"B"}',
        },
        {
            "aoi_id": "3",
            "change": "removed",
            "reason": "invalid_geometry",
            "source_attributes": '{"name":"C"}',
        },
    ]
    assert report.detail.tolist()[1] == "Self-intersection[1 1]"


def test_normalize_reprojects_to_wgs84(raw_features):
    normalized = normalize(raw_features.to_crs("EPSG:3857"), SOURCE)

    assert normalized.crs == "EPSG:4326"


def test_area_is_geodesic_hectares():
    # a 1x1 degree cell at the equator is ~1,230,000 ha
    area_ha = with_area_ha(features(["1"], [box(0, 0, 1, 1)])).area_ha.iloc[0]

    assert area_ha == pytest.approx(1_230_000, rel=0.01)


def test_geoparquet_round_trips_with_covering_bbox(tmp_path):
    uri = str(tmp_path / "aois.parquet")

    write_geoparquet(
        features(["2", "1"], [box(0, 0, 1, 1), box(1, 1, 2, 2)]),
        uri,
        str(tmp_path / "aoi_row_groups.parquet"),
    )

    assert gpd.read_parquet(uri).crs == "EPSG:4326"
    assert "bbox" in pq.read_schema(uri).names


def test_row_groups_hold_nearby_features(tmp_path):
    # lets bounding-box reads skip every row group far from the area asked for
    uri = str(tmp_path / "aois.parquet")
    places = [box(0, 0, 1, 1), box(100, 50, 101, 51), box(1, 0, 2, 1)]
    places.append(box(101, 50, 102, 51))

    write_geoparquet(
        features(["1", "2", "3", "4"], places),
        uri,
        str(tmp_path / "aoi_row_groups.parquet"),
        row_group_bytes=200,
    )

    parquet_file = pq.ParquetFile(uri)
    groups = [
        sorted(parquet_file.read_row_group(group)["aoi_id"].to_pylist())
        for group in range(parquet_file.num_row_groups)
    ]
    assert sorted(groups) == [["1", "3"], ["2", "4"]]


def test_row_group_index_finds_each_id(tmp_path):
    uri = str(tmp_path / "aois.parquet")
    index_uri = str(tmp_path / "aoi_row_groups.parquet")
    places = [box(0, 0, 1, 1), box(100, 50, 101, 51), box(1, 0, 2, 1)]

    write_geoparquet(
        features(["1", "2", "3"], places), uri, index_uri, row_group_bytes=200
    )

    parquet_file = pq.ParquetFile(uri)
    index = pq.read_table(index_uri).to_pylist()
    assert [row["aoi_id"] for row in index] == ["1", "2", "3"]
    for row in index:
        ids = parquet_file.read_row_group(row["row_group"])["aoi_id"].to_pylist()
        assert row["aoi_id"] in ids


def test_row_groups_hold_fewer_large_features_than_small_ones(tmp_path):
    uri = str(tmp_path / "aois.parquet")
    small = [box(0, 0, 1, 1)] * 6  # 93 bytes each
    large = [Point(0, 0).buffer(1, quad_segs=32)] * 2  # about 2 KB each

    write_geoparquet(
        features([str(i) for i in range(8)], small + large),
        uri,
        str(tmp_path / "aoi_row_groups.parquet"),
        row_group_bytes=300,
    )

    metadata = pq.ParquetFile(uri).metadata
    rows_per_group = [
        metadata.row_group(group).num_rows for group in range(metadata.num_row_groups)
    ]
    assert sorted(rows_per_group) == [1, 1, 3, 3]


def test_changed_aois_is_empty_with_columns_when_nothing_changed():
    normalized = features(["1"], [box(0, 0, 1, 1)], name=["A"])
    identified = drop_missing_ids(normalized)
    _, repair_report = repair_geometries(identified)

    report = changed_aois(normalized, identified, repair_report)

    assert report.empty
    assert list(report.columns) == [
        "aoi_id",
        "change",
        "reason",
        "detail",
        "source_attributes",
    ]
