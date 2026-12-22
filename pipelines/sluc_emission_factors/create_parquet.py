"""Build the admin sLUC emission factor parquet from a local GCSC checkout.

Usage:
    python -m pipelines.sluc_emission_factors.create_parquet \
        <gcsc_dir> <gcsc_commit> <output>

<gcsc_dir> is a checkout of github.com/wri/GCSC at <gcsc_commit>, with no local
changes.
"""

import argparse
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pipelines.sluc_emission_factors.factor_tables import reshape_factor_table

FACTOR_TABLES_DIR = "data/sLUC_emission_factors"

# Admin factor tables are named EF_ADM<level>_<crop>_<gas>.csv, e.g.
# EF_ADM2_COTT_CO2e.csv; the global tables and warning lists are not.
FACTOR_TABLE_NAME = re.compile(r"EF_ADM(?P<level>\d)_[A-Z]{4}_(?P<gas>\w+)\.csv")
ADMIN_LEVELS = {"0", "1", "2"}


@dataclass(frozen=True)
class Provenance:
    """Where a built sLUC parquet came from, stored in its file metadata.

    gcsc_commit: the GCSC commit the factor tables were read from.
    pipeline_commit: the commit of this pipeline that built it, with a "-dirty"
        suffix if built with uncommitted changes.
    years: the reporting years included.
    """

    gcsc_commit: str
    pipeline_commit: str
    years: list[int]


def run_git(repo: Path, *args: str) -> str:
    """Run a git command in repo and return its output."""
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def check_gcsc_checkout(gcsc_dir: Path, gcsc_commit: str) -> None:
    """Check that the GCSC checkout is at gcsc_commit and has no local changes."""
    head = run_git(gcsc_dir, "rev-parse", "HEAD")
    pinned = run_git(gcsc_dir, "rev-parse", "--verify", f"{gcsc_commit}^{{commit}}")
    if head != pinned:
        raise ValueError(f"GCSC checkout is at {head}, not {pinned}")
    # Untracked files count too: a stray CSV would be read as a factor table.
    if run_git(gcsc_dir, "status", "--porcelain"):
        raise ValueError(f"GCSC checkout at {gcsc_dir} has local changes")


def read_factor_tables(gcsc_dir: Path, years: list[int]) -> pd.DataFrame:
    """Read every admin-level crop factor table in a GCSC checkout as one table."""
    tables = []
    levels_read = set()
    for csv_path in sorted((gcsc_dir / FACTOR_TABLES_DIR).glob("*/*/EF_ADM*.csv")):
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
            f"found {sorted(levels_read)} under {gcsc_dir}"
        )
    return pd.concat(tables, ignore_index=True)


def write_factors_parquet(
    factors: pd.DataFrame, output: Path, provenance: Provenance
) -> None:
    """Write the factor table to parquet, with its provenance in the file metadata."""
    table = pa.Table.from_pandas(factors, preserve_index=False)
    provenance_metadata = {
        b"gcsc_commit": provenance.gcsc_commit.encode(),
        b"pipeline_commit": provenance.pipeline_commit.encode(),
        b"years": ",".join(str(year) for year in provenance.years).encode(),
    }
    table = table.replace_schema_metadata(
        {**table.schema.metadata, **provenance_metadata}
    )
    pq.write_table(table, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("gcsc_dir", type=Path)
    parser.add_argument("gcsc_commit")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    check_gcsc_checkout(args.gcsc_dir, args.gcsc_commit)

    # The API serves 2020 to 2024; GCSC's 2025 factors are not in Horizon yet.
    years = [2020, 2021, 2022, 2023, 2024]
    factors = read_factor_tables(args.gcsc_dir, years=years)
    provenance = Provenance(
        gcsc_commit=run_git(args.gcsc_dir, "rev-parse", "HEAD"),
        # Excluding tags gives the plain commit id rather than "<tag>-<n>-g<id>".
        pipeline_commit=run_git(
            Path(__file__).parent,
            *["describe", "--always", "--dirty", "--abbrev=40", "--exclude=*"],
        ),
        years=years,
    )
    write_factors_parquet(factors, args.output, provenance)
    print(f"Wrote {len(factors):,} rows to {args.output}")


if __name__ == "__main__":
    main()
