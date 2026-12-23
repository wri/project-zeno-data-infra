"""Build the admin sLUC emission factor parquet from a GCSC release."""

import re
import shutil
import tarfile
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import fsspec
import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pipelines.deforestation_luc_emissions_factor.factor_tables import (
    reshape_factor_table,
)

GCSC_ARCHIVE_URL = "https://github.com/wri/GCSC/archive/{commit}.tar.gz"
FACTOR_TABLES_DIR = "data/sLUC_emission_factors/"

# Admin factor tables are named EF_ADM<level>_<crop>_<gas>.csv, e.g.
# EF_ADM2_COTT_CO2e.csv; the global tables and warning lists are not.
FACTOR_TABLE_NAME = re.compile(r"EF_ADM(?P<level>\d)_[A-Z]{4}_(?P<gas>\w+)\.csv")
ADMIN_LEVELS = {"0", "1", "2"}


@dataclass(frozen=True)
class Provenance:
    """Where a built sLUC parquet came from, stored in its file metadata.

    gcsc_commit: the GCSC commit the factor tables were read from.
    pipelines_image: the pipelines image that built it.
    years: the reporting years included.
    """

    gcsc_commit: str
    pipelines_image: str
    years: list[int]


def download_gcsc_archive(gcsc_commit: str, destination: Path) -> Path:
    """Download the GCSC repository at gcsc_commit as a tarball."""
    archive_path = destination / f"GCSC-{gcsc_commit}.tar.gz"
    url = GCSC_ARCHIVE_URL.format(commit=gcsc_commit)
    with httpx.stream("GET", url, follow_redirects=True, timeout=60) as response:
        response.raise_for_status()
        with archive_path.open("wb") as archive:
            for chunk in response.iter_bytes():
                archive.write(chunk)
    return archive_path


def extract_factor_tables(archive: BinaryIO, destination: Path) -> None:
    """Extract the admin factor tables from a GCSC tarball into one directory."""
    with tarfile.open(fileobj=archive, mode="r|gz") as tar:
        for member in tar:
            # GitHub prefixes every path with a "GCSC-<commit>/" folder.
            _, _, path = member.name.partition("/")
            name = path.rpartition("/")[2]
            if not (path.startswith(FACTOR_TABLES_DIR) and name.startswith("EF_ADM")):
                continue
            source = tar.extractfile(member)
            if source is None:
                raise ValueError(f"Expected a file in the GCSC archive: {member.name}")
            with (destination / name).open("wb") as table:
                shutil.copyfileobj(source, table)


def read_factor_tables(tables_dir: Path, years: list[int]) -> pd.DataFrame:
    """Read every admin-level crop factor table in tables_dir as one table."""
    tables = []
    levels_read = set()
    for csv_path in sorted(tables_dir.glob("EF_ADM*.csv")):
        name = FACTOR_TABLE_NAME.fullmatch(csv_path.name)
        if name is None:
            raise ValueError(f"Unexpected sLUC factor table name: {csv_path.name}")
        wide = pd.read_csv(csv_path, dtype={"GID_0": str, "GID_1": str, "GID_2": str})
        tables.append(
            reshape_factor_table(
                wide,
                id_column=f"GID_{name['level']}",
                gas_type=name["gas"],
                years=years,
            )
        )
        levels_read.add(name["level"])
    if levels_read != ADMIN_LEVELS:
        raise FileNotFoundError(
            f"Expected factor tables for admin levels {sorted(ADMIN_LEVELS)}, "
            f"found {sorted(levels_read)} in {tables_dir}"
        )
    return pd.concat(tables, ignore_index=True)


def write_factors_parquet(
    factors: pd.DataFrame, output_uri: str, provenance: Provenance
) -> None:
    """Write the factor table to parquet, with its provenance in the file metadata."""
    table = pa.Table.from_pandas(factors, preserve_index=False)
    provenance_metadata = {
        b"gcsc_commit": provenance.gcsc_commit.encode(),
        b"pipelines_image": provenance.pipelines_image.encode(),
        b"years": ",".join(str(year) for year in provenance.years).encode(),
    }
    table = table.replace_schema_metadata(
        {**table.schema.metadata, **provenance_metadata}
    )
    with fsspec.open(output_uri, "wb") as output:
        pq.write_table(table, output)
