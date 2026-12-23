import pandas as pd
import pytest

from pipelines.deforestation_luc_emissions_factor.factor_tables import (
    reshape_factor_table,
)

REPORTING_YEARS = [2020, 2021]


def district_table(*rows) -> pd.DataFrame:
    """A GCSC district table for 2020 to 2022 from (GID_2, crop code, base value) rows.

    Each year's emissions, production and factor are the base value plus the year's
    offset (0, 1, 2) times 10, 100 and 1, so every cell can be traced.
    """
    columns: dict[str, list] = {"GID_0": [], "GID_1": [], "GID_2": [], "crop_type": []}
    for gid_2, crop, base in rows:
        columns["GID_0"].append(gid_2[:3])
        columns["GID_1"].append(None)
        columns["GID_2"].append(gid_2)
        columns["crop_type"].append(crop)
        for offset, year in enumerate([2020, 2021, 2022]):
            columns.setdefault(f"LD_{year}", []).append(base + 10 * offset)
            columns.setdefault(f"production_{year}", []).append(base + 100 * offset)
            columns.setdefault(f"EF_{year}", []).append(base + offset)
    return pd.DataFrame(columns)


def test_each_reporting_year_becomes_one_row_with_factor_emissions_and_production():
    wide = district_table(("USA.11.1_1", "COTT", 5.0))

    long = reshape_factor_table(
        wide, id_column="GID_2", gas_type="CO2e", years=REPORTING_YEARS
    )

    assert long.to_dict("records") == [
        {
            "aoi_id": "USA.11.1",
            "crop_type": "Cotton",
            "gas_type": "CO2e",
            "year": 2020,
            "emissions_factor_tCO2e_per_tonne_production": 5.0,
            "emissions_tCO2e": 5.0,
            "production_tonnes": 5.0,
            "aoi_type": "admin",
        },
        {
            "aoi_id": "USA.11.1",
            "crop_type": "Cotton",
            "gas_type": "CO2e",
            "year": 2021,
            "emissions_factor_tCO2e_per_tonne_production": 6.0,
            "emissions_tCO2e": 15.0,
            "production_tonnes": 105.0,
            "aoi_type": "admin",
        },
    ]


def test_admin_ids_lose_any_gadm_version_suffix():
    wide = district_table(("COL.11.1_2", "MAIZ", 1.0), ("CHN.HKG.1", "MAIZ", 1.0))

    long = reshape_factor_table(
        wide, id_column="GID_2", gas_type="CO2", years=REPORTING_YEARS
    )

    assert sorted(set(long["aoi_id"])) == ["CHN.HKG.1", "COL.11.1"]


def test_rows_whose_admin_id_is_not_under_their_country_are_dropped():
    wide = district_table(("UKR.1.1_1", "TOBA", 1.0), ("UKR?", "TOBA", 1.0))
    wide.loc[1, "GID_2"] = "?"
    placeholder_na = district_table(("MCO.1.1_1", "POTA", 1.0))
    placeholder_na.loc[0, "GID_2"] = None

    long = reshape_factor_table(
        pd.concat([wide, placeholder_na], ignore_index=True),
        id_column="GID_2",
        gas_type="N2O",
        years=REPORTING_YEARS,
    )

    assert set(long["aoi_id"]) == {"UKR.1.1"}


def test_country_tables_use_the_country_id():
    wide = district_table(("AFG", "BARL", 1.0)).drop(columns=["GID_1", "GID_2"])

    long = reshape_factor_table(
        wide, id_column="GID_0", gas_type="CH4", years=REPORTING_YEARS
    )

    assert set(long["aoi_id"]) == {"AFG"}
    assert set(long["crop_type"]) == {"Barley"}


def test_an_unknown_crop_code_is_an_error():
    wide = district_table(("USA.11.1_1", "XXXX", 1.0))

    with pytest.raises(ValueError, match="XXXX"):
        reshape_factor_table(
            wide, id_column="GID_2", gas_type="CO2e", years=REPORTING_YEARS
        )
