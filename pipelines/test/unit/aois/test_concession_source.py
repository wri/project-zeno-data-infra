import json

import pandas as pd
import pytest
from pipelines.aois.concession_source import (
    ConcessionSource,
    clean_text,
    concession_name,
    strip_shares,
)
from pipelines.test.unit.aois.test_vector_file_source import LocalFileS3Client


@pytest.mark.parametrize(
    "company, expected",
    [
        ("IDM Mining Ltd - 100%", "IDM Mining Ltd"),
        (
            "18526 Yukon Inc. - 70%, Anthill Resources Ltd. - 30%",
            "18526 Yukon Inc., Anthill Resources Ltd.",
        ),
        ("Desai Miyoba (100%)", "Desai Miyoba"),
        (
            "Glencore Canada Corporation (92528) 100 % (responsable)",
            "Glencore Canada Corporation",
        ),
        (
            "Archer, Cathro & Associates (1981) Limited - 100%",
            "Archer, Cathro & Associates (1981) Limited",
        ),
        (None, None),
    ],
)
def test_ownership_shares_are_stripped_from_companies(company, expected):
    assert strip_shares(company) == expected


@pytest.mark.parametrize("value", [None, float("nan"), "  ", "NA", "Other / Unknown"])
def test_no_data_markers_are_missing_values(value):
    assert clean_text(value) is None


def test_dataset_markers_are_missing_only_when_given():
    assert clean_text("Yukon Territory", frozenset({"Yukon Territory"})) is None
    assert clean_text(" Yukon Territory ") == "Yukon Territory"


def row(**values) -> pd.Series:
    return pd.Series(
        {
            "conc_name": None,
            "company": None,
            "comp_group": None,
            "conc_type": "Oil palm concession",
            "cont_id": None,
            "iso3": "MYS",
            **values,
        }
    )


def test_a_named_parcel_is_named_with_its_company_type_and_country():
    named = row(conc_name="Palong 17", company="FELDA")

    assert concession_name(named) == "Palong 17, FELDA, Oil palm concession, MYS"


def test_the_company_stands_in_for_a_missing_name_once():
    unnamed = row(company="Sime Darby Plantation (Liberia) Inc.", iso3="LBR")

    assert concession_name(unnamed) == (
        "Sime Darby Plantation (Liberia) Inc., Oil palm concession, LBR"
    )


def test_a_parcel_without_any_name_is_named_by_its_type_and_contract():
    unnamed = row(conc_type="Mining concession", iso3="CAN", cont_id="P 42344")

    assert concession_name(unnamed) == "Mining concession (P 42344), CAN"


def concession(gfw_fid, **properties):
    return {
        "type": "Feature",
        "properties": {"gfw_fid": gfw_fid, "iso3": "CAN", **properties},
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
        },
    }


def load(tmp_path, monkeypatch, source, *features):
    export = tmp_path / "default.ndjson"
    export.write_text("\n".join(json.dumps(feature) for feature in features))
    monkeypatch.setattr(
        "pipelines.aois.vector_file_source.boto3.client",
        lambda service: LocalFileS3Client(export),
    )
    return source.load()


def test_loaded_concessions_are_named_after_cleaning(tmp_path, monkeypatch):
    source = ConcessionSource(
        source="mining",
        version="v2025.1",
        uri="s3://bucket/gfw_mining_concessions/v2025/default.ndjson",
        id_column="gfw_fid",
        name_markers=frozenset({"Yukon Territory"}),
    )

    features = load(
        tmp_path,
        monkeypatch,
        source,
        concession(
            7,
            conc_type="Mining concession",
            conc_name="Yukon Territory",
            company="IDM Mining Ltd - 100%",
            cont_id="P 42344",
        ),
    )

    assert list(features.name) == ["IDM Mining Ltd (P 42344), Mining concession, CAN"]


def test_contract_ids_can_be_left_out_of_names(tmp_path, monkeypatch):
    # RSPO's contract id is a membership number shared by thousands of parcels
    source = ConcessionSource(
        source="rspo_oil_palm",
        version="v2025.1",
        uri="s3://bucket/rspo_oil_palm/v2025/default.ndjson",
        id_column="gfw_fid",
        contract_id_in_name=False,
    )

    features = load(
        tmp_path,
        monkeypatch,
        source,
        concession(
            4477,
            conc_type="Oil palm concession (RSPO)",
            company="TDM Plantation Sdn Bhd",
            cont_id="1-0095-11-000-00",
        ),
    )

    assert list(features.name) == [
        "TDM Plantation Sdn Bhd, Oil palm concession (RSPO), CAN"
    ]
