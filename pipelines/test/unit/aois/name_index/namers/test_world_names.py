import pandas as pd
from pipelines.aois.name_index.namers.world_names import WorldNames


def test_the_world_is_one_global_area_with_its_alternate_names():
    gadm = pd.DataFrame(
        {
            "aoi_id": ["CHE", "FRA", "CHE.18_1"],
            "adm_level": [0, 0, 1],
            "area_ha": [4.0e6, 5.0e7, 9.0e4],
            "is_disputed": [False, False, False],
        }
    )

    (world,) = (
        WorldNames(alternate_names=("World", "Earth")).names(gadm).to_dict("records")
    )

    assert WorldNames.aoi_type == "global"
    assert (world["aoi_id"], world["name"], world["display_name"]) == (
        "global",
        "Global",
        "Global",
    )
    assert world["alternate_names"] == ["World", "Earth"]
    assert world["area_ha"] == 5.4e7
    assert world["bbox"] == [-180.0, -90.0, 180.0, 90.0]
