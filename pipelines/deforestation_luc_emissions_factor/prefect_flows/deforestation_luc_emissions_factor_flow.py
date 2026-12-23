import os
import tempfile
from pathlib import Path

from prefect import flow, task

from pipelines.deforestation_luc_emissions_factor import stages
from pipelines.globals import ANALYTICS_BUCKET
from pipelines.utils import s3_uri_exists

# The API serves 2020 to 2024; GCSC's 2025 factors are not in Horizon yet.
YEARS = [2020, 2021, 2022, 2023, 2024]


@task
def download_factor_tables_task(gcsc_commit: str, tables_dir: Path) -> None:
    archive_path = stages.download_gcsc_archive(gcsc_commit, tables_dir.parent)
    with archive_path.open("rb") as archive:
        stages.extract_factor_tables(archive, tables_dir)


# The tables are read and written in one task, so Prefect never hashes or
# stores the 16-million-row frame as a task result.
@task
def write_factors_parquet_task(
    tables_dir: Path, output_uri: str, provenance: stages.Provenance
) -> None:
    factors = stages.read_factor_tables(tables_dir, years=provenance.years)
    stages.write_factors_parquet(factors, output_uri, provenance)
    print(f"Wrote {len(factors):,} rows to {output_uri}")


@flow(
    name="Deforestation LUC emissions factor update",
    log_prints=True,
    description=(
        "Build the admin sLUC emission factor parquet from the factor tables "
        "published in github.com/wri/GCSC at a given commit"
    ),
)
def deforestation_luc_emissions_factor_flow(
    gcsc_commit: str, version: str, overwrite: bool
) -> str:
    """Build the admin sLUC emission factor parquet from GCSC at gcsc_commit."""
    output_uri = (
        f"s3://{ANALYTICS_BUCKET}/zonal-statistics/"
        f"admin-deforestation-luc-emissions-factor-{version}.parquet"
    )
    if not overwrite and s3_uri_exists(output_uri):
        print(f"{output_uri} already exists, skipping")
        return output_uri

    provenance = stages.Provenance(
        gcsc_commit=gcsc_commit,
        pipelines_image=os.environ.get("PIPELINES_IMAGE", "local"),
        years=YEARS,
    )
    with tempfile.TemporaryDirectory() as workdir:
        tables_dir = Path(workdir) / "tables"
        tables_dir.mkdir()
        download_factor_tables_task(gcsc_commit, tables_dir)
        write_factors_parquet_task(tables_dir, output_uri, provenance)
    return output_uri
