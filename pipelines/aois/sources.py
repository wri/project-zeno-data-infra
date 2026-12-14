from pathlib import Path

import pandas as pd
from pipelines.aois.aoi_source import AoiSource
from pipelines.aois.concession_source import ConcessionSource
from pipelines.aois.gadm import GadmSource
from pipelines.aois.vector_file_source import VectorFileSource
from pipelines.globals import ANALYTICS_BUCKET


def aoi_sources() -> tuple[AoiSource, ...]:
    """Every AOI dataset the pipeline builds, at its pinned version."""
    gadm_downloads = "https://geodata.ucdavis.edu/gadm/gadm4.1"
    return (
        GadmSource(
            source="gadm",
            version="v4.1.85",
            levels_url=f"{gadm_downloads}/gadm_410-levels.zip",
            all_in_one_url=f"{gadm_downloads}/gadm_410-gpkg.zip",
            cache_prefix="s3://lcl-analytics/vectors/aois/gadm/v4.1.85/source",
            name_fills=pd.read_csv(Path(__file__).parent / "gadm_name_fills.csv"),
        ),
        VectorFileSource(
            source="wdpa",
            version="v202512.1",
            uri="s3://gfw-data-lake/wdpa_protected_areas/v202512/raw/"
            "WDPA_Dec2025_Public.gdb.zip",
            layer="WDPA_poly_Dec2025",
            id_column="site_pid",
        ),
        VectorFileSource(
            source="kba",
            version="v20240904.1",
            uri="s3://gfw-data-lake/birdlife_key_biodiversity_areas/v20240904/raw/"
            "KBAsGlobal_2024_September_03_POL.zip",
            id_column="sitrecid",
            # Esri-computed in the source projection, so stale after reprojecting
            dropped_columns=("shape_leng", "shape_area"),
        ),
        VectorFileSource(
            source="landmark",
            # Zeno ingests this same file. Landmark renumbers ids between
            # releases, so both must read the same one for an id to name the
            # same area. The API reads this release's GeoParquet
            # (api/app/dependencies.py), so change both together.
            version="v20250625.1",
            uri="s3://gfw-data-lake/landmark_ip_lc_and_indicative_poly/v20250625/"
            "vector/epsg-4326/default.ndjson",
            id_column="landmark_id",
            # Esri-computed in the source projection, so stale after reprojecting
            dropped_columns=("shape_length", "shape_area"),
        ),
        *concession_sources(),
    )


def concession_sources() -> tuple[ConcessionSource, ...]:
    """The GFW concession datasets, as the Data API exports them. `gfw_fid` is
    the id GFW's concession map tiles carry."""
    exports = "s3://gfw-data-lake"
    ndjson = "vector/epsg-4326/default.ndjson"
    return (
        ConcessionSource(
            source="oil_palm",
            version="v2025.1",
            uri=f"{exports}/gfw_oil_palm/v2025/{ndjson}",
            id_column="gfw_fid",
        ),
        ConcessionSource(
            source="rspo_oil_palm",
            version="v2025.1",
            uri=f"{exports}/rspo_oil_palm/v2025/{ndjson}",
            id_column="gfw_fid",
            # The contract id is a membership number shared by many parcels.
            contract_id_in_name=False,
        ),
        ConcessionSource(
            source="logging",
            version="v2025.1",
            uri=f"{exports}/gfw_managed_forests/v2025/{ndjson}",
            id_column="gfw_fid",
        ),
        ConcessionSource(
            source="mining",
            version="v2025.1",
            uri=f"{exports}/gfw_mining_concessions/v2025/{ndjson}",
            id_column="gfw_fid",
            # "Yukon Territory" is the concession name of 21,603 Yukon claims.
            name_markers=frozenset(
                {"Yukon Territory", "REFER TO LOT TABLE", "Not found"}
            ),
        ),
        ConcessionSource(
            source="wood_fiber",
            version="v2025.1",
            uri=f"{exports}/gfw_wood_fiber/v2025/{ndjson}",
            id_column="gfw_fid",
        ),
    )


def select_aoi_sources(
    sources: tuple[AoiSource, ...], name: str | None
) -> tuple[AoiSource, ...]:
    if name is None:
        return sources
    by_name = {source.source: source for source in sources}
    if name not in by_name:
        raise ValueError(
            f"Unknown AOI source '{name}'. Accepted values: {', '.join(by_name)}"
        )
    return (by_name[name],)


def aoi_prefix(source: AoiSource) -> str:
    """Where the pipeline writes one AOI source's outputs."""
    return f"s3://{ANALYTICS_BUCKET}/vectors/aois/{source.source}/{source.version}"


def aoi_geoparquet_uri_by_name(name: str) -> str:
    """Locate the GeoParquet of the named AOI source, at its pinned version."""
    (source,) = select_aoi_sources(aoi_sources(), name)
    return f"{aoi_prefix(source)}/aois.parquet"
