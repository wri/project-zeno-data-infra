import pandas as pd
import pyarrow as pa
from shapely.geometry import box

from pipelines.subscription_emails import aoi_names
from pipelines.test.unit.conftest import custom_aoi_rows


def test_custom_aoi_names_are_their_saved_names(custom_aoi_table):
    rows = custom_aoi_rows({"a1": box(0, 0, 1, 1), "b2": box(0, 0, 1, 1)})
    name = rows.schema.field("name")
    names = pa.array(["My farm", "River buffer"], type=name.type)
    custom_aoi_table.append(rows.set_column(1, name, names))

    assert aoi_names.read_custom_aoi_names(["a1"]) == {"a1": "My farm"}


def test_names_are_read_from_each_types_own_source(monkeypatch):
    def names_of(aoi_ids):
        return {aoi_id: f"name of {aoi_id}" for aoi_id in aoi_ids}

    monkeypatch.setattr(
        aoi_names, "AOI_NAME_READERS", {"admin": names_of, "custom": lambda ids: {}}
    )

    assert aoi_names.read_names({"admin": ["BRA.16"], "custom": ["8f0c-saved"]}) == {
        "admin": {"BRA.16": "name of BRA.16"},
        "custom": {},
    }


def test_named_area_names_are_read_from_their_dataset(tmp_path, monkeypatch):
    uri = str(tmp_path / "aois.parquet")
    pd.DataFrame(
        {"aoi_id": ["6060", "7070"], "natname": ["Salonga", "Other"]}
    ).to_parquet(uri)
    monkeypatch.setattr(
        aoi_names, "aoi_geoparquet_uri_by_name", {"kba": uri}.__getitem__
    )

    assert aoi_names.read_dataset_aoi_names("kba", "natname", ["6060"]) == {
        "6060": "Salonga"
    }


def test_admin_aoi_names_go_from_aoi_up_to_country():
    aois = pd.DataFrame(
        {
            "aoi_id": ["BRA", "BRA.16", "BRA.16.1", "BRA.16.1.4"],
            "adm_level": [0, 1, 2, 3],
            "country": ["Brazil"] * 4,
            "name_1": [None, "Paraná", "Paraná", "Paraná"],
            "name_2": [None, None, "Abatiá", "Abatiá"],
            "name_3": [None, None, None, "Centro"],
            "name_4": [None] * 4,
            "name_5": [None] * 4,
        }
    )

    assert aoi_names.admin_aoi_names(aois) == {
        "BRA": "Brazil",
        "BRA.16": "Paraná, Brazil",
        "BRA.16.1": "Abatiá, Paraná, Brazil",
        "BRA.16.1.4": "Centro, Abatiá, Paraná, Brazil",
    }
