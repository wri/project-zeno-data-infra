"""Reshape GCSC crop sLUC emission factor tables into the rows the API serves.

GCSC (github.com/wri/GCSC) publishes one wide table per admin level, gas and
crop, with one column per year for allocated emissions (LD_), production and
factor (EF_).
"""

import pandas as pd

# Must match the crop names the API accepts in its crop_types parameter.
CROP_NAMES = {
    "BANA": "Banana",
    "BARL": "Barley",
    "BEAN": "Bean",
    "CASS": "Cassava",
    "CHIC": "Chickpea",
    "CNUT": "Coconut",
    "COCO": "Cocoa",
    "ACOF": "Arabica Coffee",
    "RCOF": "Robusta Coffee",
    "COTT": "Cotton",
    "COWP": "Cowpea",
    "GROU": "Groundnut",
    "LENT": "Lentil",
    "MAIZ": "Maize",
    "PMIL": "Pearl Millet",
    "SMIL": "Small Millet",
    "OILP": "Oil Palm",
    "PIGE": "Pigeon Pea",
    "PLNT": "Plantain",
    "POTA": "Potato",
    "RAPE": "Rapeseed",
    "RICE": "Rice",
    "SESA": "Sesame Seed",
    "SORG": "Sorghum",
    "SOYB": "Soybean",
    "SUGB": "Sugarbeet",
    "SUGC": "Sugarcane",
    "SUNF": "Sunflower",
    "SWPO": "Sweet Potato",
    "TEAS": "Tea",
    "TOBA": "Tobacco",
    "WHEA": "Wheat",
    "YAMS": "Yams",
    "OCER": "Other Cereals",
    "OFIB": "Other Fibre Crops",
    "OOIL": "Other Oil Crops",
    "OPUL": "Other Pulses",
    "ORTS": "Other Roots",
    "REST": "Rest of Crops",
    "TEMF": "Temperate Fruit",
    "TROF": "Tropical Fruit",
    "VEGE": "Vegetables",
}

MEASURE_COLUMNS = {
    "EF": "emissions_factor_tCO2e_per_tonne_production",
    "LD": "emissions_tCO2e",
    "production": "production_tonnes",
}


def reshape_factor_table(
    wide: pd.DataFrame, id_column: str, gas_type: str, years: list[int]
) -> pd.DataFrame:
    """Reshape one GCSC factor table into one row per admin area, crop and year.

    id_column is the table's GID column for its admin level, such as GID_2.
    Rows whose admin id is a placeholder (such as "?" or missing) are dropped.
    """
    aoi_id = wide[id_column].str.replace(r"_\d+$", "", regex=True)
    # GCSC marks areas it could not match to GADM with placeholders; a real id
    # always starts with its country code.
    is_admin_area = aoi_id.str[:3] == wide["GID_0"]

    unknown_crops = set(wide["crop_type"]) - CROP_NAMES.keys()
    if unknown_crops:
        raise ValueError(f"Unknown GCSC crop codes: {sorted(unknown_crops)}")

    keyed = pd.DataFrame(
        {"aoi_id": aoi_id, "crop_type": wide["crop_type"].map(CROP_NAMES)}
    )
    measures = [
        wide[[f"{prefix}_{year}" for year in years]]
        .set_axis(years, axis="columns")
        .stack()
        .rename(name)
        for prefix, name in MEASURE_COLUMNS.items()
    ]
    long = (
        pd.concat(measures, axis="columns")
        .rename_axis(index=["row", "year"])
        .reset_index(level="year")
        .join(keyed)
        .loc[lambda df: is_admin_area.loc[df.index]]
        .assign(gas_type=gas_type, aoi_type="admin")
    )
    return long[
        [
            "aoi_id",
            "crop_type",
            "gas_type",
            "year",
            *MEASURE_COLUMNS.values(),
            "aoi_type",
        ]
    ].reset_index(drop=True)
