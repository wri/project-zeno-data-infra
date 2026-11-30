import asyncio

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import ORJSONResponse

from app.authentication import require_resource_watch_admin
from app.dependencies import get_environment, get_raster_layouts
from app.domain.analyzers import (
    carbon_flux_analyzer,
    grasslands_analyzer,
    integrated_alerts_analyzer,
    land_cover_change_analyzer,
    land_cover_composition_analyzer,
    land_ghg_inventory_analyzer,
    natural_lands_analyzer,
    tree_cover_analyzer,
    tree_cover_gain_analyzer,
    tree_cover_loss_analyzer,
)
from app.domain.models.environment import Environment, resolve_uris
from app.domain.models.pixel_encoding import PixelEncoding
from app.domain.repositories.zarr_dataset_repository import ZarrDatasetRepository
from app.domain.services.data_catalog import (
    DataCatalog,
    RasterLayouts,
    UnknownCollectionError,
)
from app.routers.land_change.integrated_alerts.integrated_alerts import (
    get_latest_integrated_alerts_version,
)

router = APIRouter(
    prefix="/v0/stac",
    tags=["Data catalog"],
    dependencies=[Depends(require_resource_watch_admin)],
)


def get_dataset_files(
    environment: Environment = Depends(get_environment),
    integrated_alerts_version: str = Depends(get_latest_integrated_alerts_version),
) -> dict[str, dict[str, str]]:
    """The files behind each dataset's analyses, by dataset name."""
    analyzers = {
        "tree_cover_loss": tree_cover_loss_analyzer,
        "tree_cover_gain": tree_cover_gain_analyzer,
        "tree_cover": tree_cover_analyzer,
        "carbon_flux": carbon_flux_analyzer,
        "natural_lands": natural_lands_analyzer,
        "grasslands": grasslands_analyzer,
        "land_cover_change": land_cover_change_analyzer,
        "land_cover_composition": land_cover_composition_analyzer,
        "land_ghg_inventory": land_ghg_inventory_analyzer,
    }
    files = {}
    for name, analyzer in analyzers.items():
        files[name] = resolve_uris(analyzer.INPUT_URIS, environment)
    # Its files are versioned, so they are resolved for the latest version.
    files["integrated_alerts"] = integrated_alerts_analyzer.build_input_uris(
        integrated_alerts_version, environment
    )
    return files


def get_pixel_encodings() -> dict[str, PixelEncoding]:
    """What each raster's stored values mean, by asset name."""
    gain_periods = {
        0: "No gain",
        1: "2000-2005",
        2: "2005-2010",
        3: "2010-2015",
        4: "2015-2020",
    }
    land_cover_classes = (
        land_cover_change_analyzer.LandCoverChangeAnalyzer.land_cover_mapping
    )
    tonnes_of_emissions = PixelEncoding(unit="Mg CO2e per pixel")
    return {
        "tree_cover_loss": PixelEncoding(offset=2000, unit="year", nodata=0),
        "tree_cover_gain": PixelEncoding(classes=gain_periods),
        "tree_cover_gain_from_height_zarr": PixelEncoding(classes=gain_periods),
        "tree_cover_loss_drivers": PixelEncoding(
            classes={
                0: "Unknown",
                1: "Permanent agriculture",
                2: "Hard commodities",
                3: "Shifting cultivation",
                4: "Logging",
                5: "Wildfire",
                6: "Settlements & Infrastructure",
                7: "Other natural disturbances",
            }
        ),
        "canopy_cover": PixelEncoding(
            classes={
                0: "Under 10% canopy cover",
                1: "At least 10% canopy cover",
                2: "At least 15% canopy cover",
                3: "At least 20% canopy cover",
                4: "At least 25% canopy cover",
                5: "At least 30% canopy cover",
                6: "At least 50% canopy cover",
                7: "At least 75% canopy cover",
            }
        ),
        "tree_cover_density_2000_zarr": PixelEncoding(unit="percent canopy cover"),
        "natural_forests": PixelEncoding(
            classes={0: "Unknown", 1: "Natural Forest", 2: "Non-natural Forest"}
        ),
        "primary_forest": PixelEncoding(
            classes={0: "Not primary forest", 1: "Primary forest"}
        ),
        "intact_forest": PixelEncoding(
            classes={0: "Not intact forest", 1: "Intact forest landscape"}
        ),
        "mangrove_stock_2000_zarr": PixelEncoding(
            classes={0: "Not mangrove", 1: "Mangrove"}
        ),
        "natural_lands": PixelEncoding(
            classes=natural_lands_analyzer.NATURAL_LANDS_CLASSES
        ),
        "land_cover_zarr": PixelEncoding(classes=land_cover_classes),
        "grasslands_zarr": PixelEncoding(
            classes={2: "Natural or semi-natural grassland"}
        ),
        "area_hectares": PixelEncoding(unit="hectares per pixel"),
        "pixel_area_m2_10m": PixelEncoding(unit="square meters per pixel"),
        "integrated_alerts_zarr": PixelEncoding(
            variables={
                "alert_date": "Alert date as days since 2014-12-31; 0 is no alert",
                "confidence": "Alert confidence: 2 low, 3 high, 4 highest",
            }
        ),
        "carbon_emissions": tonnes_of_emissions,
        "carbon_net_flux_zarr": tonnes_of_emissions,
        "carbon_gross_removals_zarr": tonnes_of_emissions,
        "carbon_gross_emissions_zarr": tonnes_of_emissions,
    }


def data_catalog(
    request: Request,
    dataset_files: dict[str, dict[str, str]] = Depends(get_dataset_files),
    raster_layouts: RasterLayouts = Depends(get_raster_layouts),
    pixel_encodings: dict[str, PixelEncoding] = Depends(get_pixel_encodings),
) -> DataCatalog:
    return DataCatalog(
        dataset_files,
        str(request.url_for("get_catalog")),
        raster_layouts,
        [
            ZarrDatasetRepository.open_kwargs(),
            {"storage_options": {"requester_pays": True}},
        ],
        pixel_encodings,
    )


@router.get(
    "",
    response_class=ORJSONResponse,
    summary="Data catalog",
    description=(
        "A STAC catalog of the files behind each dataset's analyses, with a "
        "collection per dataset, for clients that read the data themselves."
    ),
)
async def get_catalog(catalog: DataCatalog = Depends(data_catalog)):
    return catalog.catalog()


@router.get(
    "/collections/{dataset}",
    response_class=ORJSONResponse,
    summary="Dataset files",
    description=(
        "A dataset's STAC collection: its raster inputs (Zarr), with their "
        "size, grid and how to open them, and its statistics precomputed per "
        "admin area (Parquet)."
    ),
)
async def get_collection(dataset: str, catalog: DataCatalog = Depends(data_catalog)):
    try:
        # Reading raster layouts blocks on storage.
        return await asyncio.to_thread(catalog.collection, dataset)
    except UnknownCollectionError:
        raise HTTPException(status_code=404, detail=f"Unknown dataset: {dataset}")
