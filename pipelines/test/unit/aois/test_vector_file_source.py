import json
from pathlib import Path

from pipelines.aois.vector_file_source import VectorFileSource


class LocalFileS3Client:
    """Stands in for boto3's S3 client by copying a local file on download."""

    def __init__(self, path: Path):
        self.path = path

    def download_file(self, bucket, key, filename, ExtraArgs=None):
        Path(filename).write_bytes(self.path.read_bytes())


def feature(landmark_id, x):
    return {
        "type": "Feature",
        "properties": {"landmark_id": landmark_id, "name": f"Area {landmark_id}"},
        "geometry": {
            "type": "MultiPolygon",
            "coordinates": [[[[x, 0], [x + 1, 0], [x + 1, 1], [x, 1], [x, 0]]]],
        },
    }


def test_newline_delimited_geojson_is_read(tmp_path, monkeypatch):
    # the Data API's exports, such as the Landmark release Zeno ingests
    export = tmp_path / "default.ndjson"
    export.write_text(
        "\n".join(json.dumps(f) for f in (feature("BRA1", 0), feature("BRA2", 2)))
    )
    monkeypatch.setattr(
        "pipelines.aois.vector_file_source.boto3.client",
        lambda service: LocalFileS3Client(export),
    )
    source = VectorFileSource(
        source="landmark",
        version="v20250625",
        uri="s3://bucket/landmark/v20250625/default.ndjson",
        id_column="landmark_id",
    )

    features = source.load()

    assert list(features.landmark_id) == ["BRA1", "BRA2"]
    assert features.crs == "EPSG:4326"
