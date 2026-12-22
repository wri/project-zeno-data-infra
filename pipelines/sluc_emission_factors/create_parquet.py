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
from pathlib import Path

import pandas as pd

from pipelines.sluc_emission_factors.factor_tables import reshape_factor_table

FACTOR_TABLES_DIR = "data/sLUC_emission_factors"

# Admin factor tables are named EF_ADM<level>_<crop>_<gas>.csv, e.g.
# EF_ADM2_COTT_CO2e.csv; the global tables and warning lists are not.
FACTOR_TABLE_NAME = re.compile(r"EF_ADM(?P<level>\d)_[A-Z]{4}_(?P<gas>\w+)\.csv")
ADMIN_LEVELS = {"0", "1", "2"}


def check_gcsc_checkout(gcsc_dir: Path, gcsc_commit: str) -> None:
    """Check that the GCSC checkout is at gcsc_commit and has no local changes."""

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(gcsc_dir), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    head = git("rev-parse", "HEAD")
    pinned = git("rev-parse", "--verify", f"{gcsc_commit}^{{commit}}")
    if head != pinned:
        raise ValueError(f"GCSC checkout is at {head}, not {pinned}")
    # Untracked files count too: a stray CSV would be read as a factor table.
    if git("status", "--porcelain"):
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("gcsc_dir", type=Path)
    parser.add_argument("gcsc_commit")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    check_gcsc_checkout(args.gcsc_dir, args.gcsc_commit)

    # The API serves 2020 to 2024; GCSC's 2025 factors are not in Horizon yet.
    factors = read_factor_tables(args.gcsc_dir, years=[2020, 2021, 2022, 2023, 2024])
    factors.to_parquet(args.output, index=False)
    print(f"Wrote {len(factors):,} rows to {args.output}")


if __name__ == "__main__":
    main()
