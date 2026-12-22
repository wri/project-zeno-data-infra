import re
from dataclasses import dataclass

import geopandas as gpd
import pandas as pd
from pipelines.aois.vector_file_source import VectorFileSource

# Values the GFW concession datasets use for a missing value.
NO_DATA = frozenset(
    {
        "",
        "NA",
        "ND",
        "na",
        "No Data",
        "No group",
        "Unknown",
        "Other / Unknown",
        "DADO NÃO CADASTRADO",  # SIGMINE (Brazil): "data not registered"
    }
)

TEXT_COLUMNS = (
    "conc_name",
    "company",
    "comp_group",
    "conc_type",
    "cont_type",
    "cont_id",
    "mineral",
)

# A holder's share appended to a mining company, such as "IDM Mining Ltd - 100%"
# or "Glencore Canada Corporation (92528) 100 % (responsable)". A number only
# counts as a share when "%" follows it, so "(1981) Limited" stays.
SHARE_PATTERN = re.compile(
    r"\s*(?:\(\d+\)\s*)?(?:-\s*)?\(?\d{1,3}(?:[.,]\d+)?\s*%\)?"
    r"(?:\s*\(responsable\))?"
)


@dataclass(frozen=True)
class ConcessionSource(VectorFileSource):
    """A GFW concession dataset, whose features are named from their
    concession, company, type and country. `name_markers` are `conc_name`
    values that name no concession, such as a territory repeated over
    thousands of rows. `contract_id_in_name` is false where the contract id
    doesn't tell parcels apart."""

    name_markers: frozenset[str] = frozenset()
    contract_id_in_name: bool = True

    def load(self) -> gpd.GeoDataFrame:
        features = super().load()
        for column in TEXT_COLUMNS:
            if column in features.columns:
                markers = self.name_markers if column == "conc_name" else frozenset()
                features[column] = features[column].map(
                    lambda value, markers=markers: clean_text(value, markers)
                )
        if "company" in features.columns:
            features["company"] = features["company"].map(strip_shares)
        features["name"] = features.apply(
            concession_name, axis=1, contract_id_in_name=self.contract_id_in_name
        )
        return features


def clean_text(value: object, markers: frozenset[str] = frozenset()) -> str | None:
    """The value trimmed, or None when it is missing or a no-data marker."""
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    if text in NO_DATA or text in markers:
        return None
    return text


def strip_shares(company: str | None) -> str | None:
    """The company without its holders' ownership shares."""
    if company is None:
        return None
    stripped = SHARE_PATTERN.sub("", company)
    stripped = re.sub(r"\s*,\s*", ", ", stripped).strip(" ,")
    return stripped or None


def concession_name(row: pd.Series, contract_id_in_name: bool = True) -> str:
    """`leaf (contract id), company, type, country`. The leaf is the
    concession's name, else its company, else its company group. A parcel
    with no leaf is named by its type."""
    name = row.get("conc_name")
    company = row.get("company")
    concession_type = row.get("conc_type")
    leaf = name or company or row.get("comp_group")
    head = leaf or concession_type
    contract_id = row.get("cont_id") if contract_id_in_name else None
    if contract_id:
        head = f"{head} ({contract_id})"
    company_part = company if company not in (name, leaf) else None
    type_part = concession_type if leaf else None
    parts = [head, company_part, type_part, row.get("iso3")]
    return ", ".join(part for part in parts if part)
