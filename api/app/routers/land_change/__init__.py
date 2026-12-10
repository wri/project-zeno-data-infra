from fastapi import APIRouter

from .carbon_flux import carbon_flux
from .deforestation_luc_emissions_factor import deforestation_luc_emissions_factor
from .dist_alerts import dist_alerts
from .grasslands import grasslands
from .integrated_alerts import integrated_alerts
from .land_cover import land_cover_change, land_cover_composition
from .land_ghg_inventory import land_ghg_inventory
from .natural_lands import natural_lands
from .tree_cover import tree_cover
from .tree_cover_gain import tree_cover_gain
from .tree_cover_loss import (
    deforestation,
    eudr_supply_chain_deforestation,
    tree_cover_loss,
)
from .viirs_fire_alerts import viirs_fire_alerts

router = APIRouter(prefix="/v0/land_change", tags=["β Land Change"])
# hidden from the public OpenAPI docs, and so from the analytics tools, for now
# (routes still functional)
router.include_router(dist_alerts.router, include_in_schema=False)
router.include_router(integrated_alerts.router)
# hidden from the public OpenAPI docs, and so from the analytics tools, until
# agent analysis of fire alerts is in scope (PZB-1487; routes still functional)
router.include_router(viirs_fire_alerts.router, include_in_schema=False)
router.include_router(grasslands.router)
router.include_router(tree_cover.router)
router.include_router(tree_cover_loss.router)
router.include_router(deforestation.router)
router.include_router(eudr_supply_chain_deforestation.router)
router.include_router(tree_cover_gain.router)
router.include_router(land_cover_change.router)
router.include_router(land_cover_composition.router)
router.include_router(natural_lands.router)
# hidden from the public OpenAPI docs for now (routes still functional)
router.include_router(land_ghg_inventory.router, include_in_schema=False)
router.include_router(carbon_flux.router)
router.include_router(deforestation_luc_emissions_factor.router)
