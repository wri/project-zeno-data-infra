import io
import tarfile

import pandas as pd
import pyarrow.parquet as pq

from pipelines.deforestation_luc_emissions_factor.stages import (
    Provenance,
    extract_factor_tables,
    write_factors_parquet,
)

TABLES_IN_ARCHIVE = "GCSC-4146ada0/data/sLUC_emission_factors"


def gcsc_tarball(paths: list[str]) -> io.BytesIO:
    """Build an in-memory GitHub-style tarball holding an empty file at each path."""
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        for path in paths:
            tar.addfile(tarfile.TarInfo(path), io.BytesIO())
    archive.seek(0)
    return archive


def test_only_the_admin_factor_tables_are_extracted(tmp_path):
    archive = gcsc_tarball(
        [
            "GCSC-4146ada0/README.md",
            f"{TABLES_IN_ARCHIVE}/deforestation_emission_factors_adm2/"
            "individual_commodities_CO2e/EF_ADM2_COTT_CO2e.csv",
            f"{TABLES_IN_ARCHIVE}/deforestation_emission_factors_global/"
            "EF_global_CO2e.csv",
            f"{TABLES_IN_ARCHIVE}/low_production_2025_warnings.csv",
        ]
    )

    extract_factor_tables(archive, tmp_path)

    assert [path.name for path in tmp_path.iterdir()] == ["EF_ADM2_COTT_CO2e.csv"]


def test_the_parquet_records_the_sources_it_was_built_from(tmp_path):
    factors = pd.DataFrame({"aoi_id": ["AFG"], "year": [2020]})
    provenance = Provenance(
        gcsc_commit="4146ada05c1ba75906066f275e6e6d3e309b95cc",
        pipelines_image="pipelines:pipelines-ab9d24b",
        years=[2020, 2021],
    )
    output = tmp_path / "factors.parquet"

    write_factors_parquet(factors, str(output), provenance)

    metadata = pq.read_schema(output).metadata
    assert metadata[b"gcsc_commit"] == b"4146ada05c1ba75906066f275e6e6d3e309b95cc"
    assert metadata[b"pipelines_image"] == b"pipelines:pipelines-ab9d24b"
    assert metadata[b"years"] == b"2020,2021"
    pd.testing.assert_frame_equal(pd.read_parquet(output), factors)
