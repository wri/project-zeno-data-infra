"""Every dataset that takes admin areas also takes the whole world, except
the deprecated DIST alerts."""

import json

import pytest

from app.models.land_change.carbon_flux import CarbonFluxAnalyticsIn
from app.models.land_change.deforestation import DeforestationAnalyticsIn
from app.models.land_change.dist_alerts import DistAlertsAnalyticsIn
from app.models.land_change.grasslands import GrasslandsAnalyticsIn
from app.models.land_change.integrated_alerts import IntegratedAlertsAnalyticsIn
from app.models.land_change.land_cover_change import LandCoverChangeAnalyticsIn
from app.models.land_change.land_cover_composition import (
    LandCoverCompositionAnalyticsIn,
)
from app.models.land_change.land_ghg_inventory import LandGHGInventoryAnalyticsIn
from app.models.land_change.natural_lands import NaturalLandsAnalyticsIn
from app.models.land_change.tree_cover import TreeCoverAnalyticsIn
from app.models.land_change.tree_cover_gain import TreeCoverGainAnalyticsIn
from app.models.land_change.tree_cover_loss import TreeCoverLossAnalyticsIn

DATASETS = [
    CarbonFluxAnalyticsIn,
    DeforestationAnalyticsIn,
    GrasslandsAnalyticsIn,
    IntegratedAlertsAnalyticsIn,
    LandCoverChangeAnalyticsIn,
    LandCoverCompositionAnalyticsIn,
    LandGHGInventoryAnalyticsIn,
    NaturalLandsAnalyticsIn,
    TreeCoverAnalyticsIn,
    TreeCoverGainAnalyticsIn,
    TreeCoverLossAnalyticsIn,
]


@pytest.mark.parametrize("dataset", DATASETS, ids=lambda model: model.__name__)
def test_the_global_area_is_one_of_the_datasets_areas(dataset):
    schema = json.dumps(dataset.model_json_schema())

    assert "GlobalAreaOfInterest" in schema


def test_dist_alerts_do_not_take_the_global_area():
    schema = json.dumps(DistAlertsAnalyticsIn.model_json_schema())

    assert "GlobalAreaOfInterest" not in schema
