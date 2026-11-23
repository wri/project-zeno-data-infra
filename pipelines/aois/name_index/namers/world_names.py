from typing import Sequence

import pandas as pd
from pipelines.aois.name_index.namers.aoi_namer import AoiNamer


class WorldNames(AoiNamer):
    """Names the whole world as the single global area, sized as the sum of
    the undisputed countries in the GADM source."""

    aoi_type = "global"
    source = "gadm"

    def __init__(self, alternate_names: Sequence[str] = (), importance: float = 1.0):
        self.alternate_names = alternate_names
        self.importance = importance

    def names(self, aois: pd.DataFrame) -> pd.DataFrame:
        undisputed = aois[~aois["is_disputed"].fillna(False).astype(bool)]
        countries = undisputed[undisputed["adm_level"] == 0]
        world = {
            "aoi_id": "global",
            "name": "Global",
            "display_name": "Global",
            "alternate_names": list(self.alternate_names),
            "fallback_importance": self.importance,
            "area_ha": countries["area_ha"].sum(),
            "bbox": [-180.0, -90.0, 180.0, 90.0],
        }
        return pd.DataFrame([world])
