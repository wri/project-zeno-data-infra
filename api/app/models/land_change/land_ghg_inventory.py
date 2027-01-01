from typing import Annotated, ClassVar, Optional, Union

from pydantic import Field, PrivateAttr

from ..common.analysis import AnalysisErrorCode, AnalysisStatus, AnalyticsIn
from ..common.areas_of_interest import (
    AdminAreaOfInterest,
    GlobalAreaOfInterest,
)
from ..common.base import Response, StrictBaseModel

ANALYTICS_NAME = "land_ghg_inventory"


class LandGHGInventoryAdminAreaOfInterest(AdminAreaOfInterest):
    """Land GHG inventory only has precomputed results, down to admin level 2."""

    max_admin_level: ClassVar[int] = 2


AoiUnion = Union[
    LandGHGInventoryAdminAreaOfInterest,
    GlobalAreaOfInterest,
]


class LandGHGInventoryAnalyticsIn(AnalyticsIn):
    totals_the_world: ClassVar[bool] = True
    _analytics_name: str = PrivateAttr(default=ANALYTICS_NAME)
    # Not bumped for the global AOI: the thumbprint (see AnalyticsIn) already
    # serializes the aoi, so a global request hashes to its own resource id.
    # Bumping would needlessly invalidate every cached admin analysis.
    _version: str = PrivateAttr(default="v20260803")
    aoi: Annotated[AoiUnion, Field(discriminator="type")] = Field(
        ...,
        title="AOI",
        description=(
            "Admin area (by aoi_id), or the whole world as a single aggregate "
            "(type='global'). Precomputed areas only, no on-the-fly."
        ),
    )


class LandGHGInventoryAnalytics(StrictBaseModel):
    result: Optional[dict] = None
    metadata: Optional[dict] = None
    message: Optional[str] = None
    status: Optional[AnalysisStatus] = None
    error_code: Optional[AnalysisErrorCode] = None

    model_config = {
        "from_attributes": True,
        "validate_by_name": True,
    }


class LandGHGInventoryAnalyticsResponse(Response):
    data: LandGHGInventoryAnalytics
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "data": {
                        # one table per category, each aggregated differently
                        "result": {
                            # column oriented for loading into a dataframe
                            "vegetation": {
                                "aoi_id": ["BRA.1", "BRA.1"],
                                "aoi_type": ["admin", "admin"],
                                "land_state_class": ["tree_loss", "tree_gain"],
                                "year": [2016, 2016],
                                "gross_emissions_MgCO2e": [438480933.0, 0.0],
                                "gross_removals_MgCO2": [-29404371.0, -3213337.0],
                                "net_flux_MgCO2e": [409076565.0, -3213337.0],
                                "area_ha": [1086087.0, 518423.0],
                            },
                            # single static snapshot per category (cropland,
                            # livestock), broadcast across every vegetation
                            # year (2016-2024) so the shape matches vegetation
                            "agriculture": {
                                "aoi_id": ["BRA.1", "BRA.1", "BRA.1", "BRA.1"],
                                "aoi_type": ["admin", "admin", "admin", "admin"],
                                "category": [
                                    "cropland",
                                    "cropland",
                                    "livestock",
                                    "livestock",
                                ],
                                "year": [2016, 2017, 2016, 2017],
                                "gross_emissions_MgCO2e": [
                                    123234500000.0,
                                    123234500000.0,
                                    45123400000.0,
                                    45123400000.0,
                                ],
                            },
                            # single static snapshot (2015-2020 SOC change
                            # interval), broadcast across every vegetation
                            # year (2016-2024) so the shape matches vegetation
                            "mineral_soil": {
                                "aoi_id": ["BRA.1", "BRA.1"],
                                "aoi_type": ["admin", "admin"],
                                "year": [2016, 2017],
                                "gross_emissions_MgCO2e": [4533948.0, 4533948.0],
                                "gross_removals_MgCO2": [-2740651.0, -2740651.0],
                                "net_flux_MgCO2e": [1793298.0, 1793298.0],
                                "area_ha": [8509086.0, 8509086.0],
                            },
                            # two 5-year blocks, broadcast across the
                            # vegetation years each block covers
                            "organic_soil": {
                                "aoi_id": ["BRA.1", "BRA.1"],
                                "aoi_type": ["admin", "admin"],
                                "year": [2016, 2021],
                                "gross_emissions_MgCO2e": [11.6, 313515.6],
                                "area_ha": [8509086.0, 8509086.0],
                            },
                        },
                        "metadata": {
                            "aoi": {
                                "type": "admin",
                                "ids": ["BRA.1"],
                            },
                        },
                        "message": "",
                        "status": "saved",
                    }
                }
            ]
        }
    }
