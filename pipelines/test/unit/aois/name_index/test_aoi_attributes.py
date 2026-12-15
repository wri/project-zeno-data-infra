import pyarrow as pa
import pyarrow.parquet as pq
from pipelines.aois.name_index.aoi_attributes import read_aoi_attributes


def test_attributes_keep_the_bounding_box_as_a_list_and_drop_the_geometry(tmp_path):
    uri = str(tmp_path / "aois.parquet")
    bbox = pa.array(
        [{"xmin": -58.9, "ymin": -9.8, "xmax": -46.1, "ymax": 2.6}],
        type=pa.struct(
            [(edge, pa.float64()) for edge in ("xmin", "ymin", "xmax", "ymax")]
        ),
    )
    pq.write_table(
        pa.table({"aoi_id": ["BRA.14"], "geometry": [b"\x00"], "bbox": bbox}), uri
    )

    attributes = read_aoi_attributes(uri)

    assert "geometry" not in attributes.columns
    assert attributes["bbox"].tolist() == [[-58.9, -9.8, -46.1, 2.6]]
