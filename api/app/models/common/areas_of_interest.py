import hashlib
import json
from typing import Annotated, Any, ClassVar, Dict, List, Literal, Optional
from uuid import UUID

from pydantic import Field, StringConstraints, field_validator, model_validator

from .base import StrictBaseModel

# The id the whole world goes by in area search and area paths.
GLOBAL_AOI_ID = "global"
ADMIN_REGEX = r"^[A-Z]{3}(\.\d+)*$"
MAX_OTF_FEATURES = 50
# Deeper admin areas have no precomputed results, so they're computed on the fly
DEEPEST_PRECOMPUTED_ADMIN_LEVEL = 2
AdminStr = Annotated[str, StringConstraints(pattern=ADMIN_REGEX)]


def admin_level(admin_id: str) -> int:
    """BRA is level 0, BRA.1 level 1, BRA.1.12 level 2, and so on."""
    return admin_id.count(".")


def has_precomputed_level(admin_id: str) -> bool:
    return admin_level(admin_id) <= DEEPEST_PRECOMPUTED_ADMIN_LEVEL


class AreaOfInterest(StrictBaseModel):
    async def get_geostore_id(self) -> Optional[UUID]:
        """Return the unique identifier for the area of interest."""
        raise NotImplementedError("This method is not implemented.")

    def has_precomputed_results(self) -> bool:
        """Whether every area of the request has precomputed results."""
        return False

    def covers_globe(self) -> bool:
        """Whether the request is for the whole world."""
        return False


class AdminAreaOfInterest(AreaOfInterest):
    """Analyses supporting fewer admin levels subclass this with a lower
    maximum."""

    max_admin_level: ClassVar[int] = 5
    type: Literal["admin"] = "admin"
    ids: List[AdminStr] = Field(
        ..., min_length=1, max_length=1000, title="List of Dot-delimited identifiers"
    )
    provider: str = Field("gadm", title="Administrative Boundary Provider")
    version: str = Field("4.1", title="Administrative Boundary Version")

    async def get_geostore_id(self) -> Optional[UUID]:
        # admin_level = self.get_admin_level()
        geostore_id = None
        return geostore_id

    def has_precomputed_results(self) -> bool:
        return all(has_precomputed_level(admin_id) for admin_id in self.ids)

    def get_ids_at_admin_level(self, admin_level):
        ids = []
        for id_str in self.ids:
            parts = id_str.split(".")
            if len(parts) == 1 and admin_level == 0:
                ids.append(parts[0])
            elif len(parts) == 2 and admin_level == 1:
                ids.append((parts[0], int(parts[1])))
            elif len(parts) == 3 and admin_level == 2:
                ids.append((parts[0], int(parts[1]), int(parts[2])))

        return ids

    @field_validator("ids", mode="after")
    def check_admin_levels(cls, v):
        if max(admin_level(admin_id) for admin_id in v) > cls.max_admin_level:
            raise ValueError(f"Maximum admin level allowed is {cls.max_admin_level}")
        return v

    @field_validator("ids", mode="after")
    def check_levels_not_mixed(cls, v):
        on_the_fly_ids = [i for i in v if not has_precomputed_level(i)]
        if on_the_fly_ids and len(on_the_fly_ids) < len(v):
            raise ValueError(
                f"Ids down to admin level {DEEPEST_PRECOMPUTED_ADMIN_LEVEL} and "
                "deeper ids must be sent as separate requests"
            )
        return v

    @field_validator("ids", mode="after")
    def check_on_the_fly_count(cls, v):
        on_the_fly_ids = [i for i in v if not has_precomputed_level(i)]
        if len(on_the_fly_ids) > MAX_OTF_FEATURES:
            raise ValueError(
                f"At most {MAX_OTF_FEATURES} ids below admin level "
                f"{DEEPEST_PRECOMPUTED_ADMIN_LEVEL} are allowed per request"
            )
        return v

    @field_validator("provider", mode="before")
    def set_provider_default(cls, v):
        return v or "gadm"

    @field_validator("version", mode="before")
    def set_version_default(cls, v):
        return v or "4.1"


class SavedCustomAreaOfInterest(AreaOfInterest):
    """Custom AOIs stored through the admin custom AOI endpoints, by id."""

    type: Literal["custom_aoi"] = "custom_aoi"
    ids: List[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_OTF_FEATURES,
        title="List of stored custom AOI ids",
    )


class GlobalAreaOfInterest(AreaOfInterest):
    """The whole world. Carries no ids. Datasets analyze it as every country,
    a row per country, unless they total the world themselves (see
    AnalyticsIn.totals_the_world)."""

    type: Literal["global"] = "global"

    async def get_geostore_id(self) -> Optional[UUID]:
        return None

    def covers_globe(self) -> bool:
        return True


class KeyBiodiversityAreaOfInterest(AreaOfInterest):
    type: Literal["key_biodiversity_area"] = "key_biodiversity_area"
    ids: List[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_OTF_FEATURES,
        title="List of Key Biodiversity Area site codes",
        examples=[["36"], ["18", "8111"]],
    )


class ProtectedAreaOfInterest(AreaOfInterest):
    type: Literal["protected_area"] = "protected_area"
    ids: List[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_OTF_FEATURES,
        title="List of WDPA protected area IDs",
        examples=[["555625448"], ["148322", "555737674"]],
    )


class IndigenousAreaOfInterest(AreaOfInterest):
    type: Literal["indigenous_land"] = "indigenous_land"
    ids: List[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_OTF_FEATURES,
        title="List of Landmark Indigenous lands object ID",
        examples=[["MEX11287"], ["CAN1", "CAN2"]],
    )


ConcessionType = Literal[
    "oil_palm_concession",
    "rspo_oil_palm_concession",
    "logging_concession",
    "mining_concession",
    "wood_fiber_concession",
]


class ConcessionAreaOfInterest(AreaOfInterest):
    """Concessions from GFW's concession datasets, by `gfw_fid`."""

    type: ConcessionType
    ids: List[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_OTF_FEATURES,
        title="List of GFW concession ids",
        examples=[["7"]],
    )


class CustomAreaOfInterest(AreaOfInterest):
    type: Literal["feature_collection"] = "feature_collection"
    feature_collection: Dict[str, Any] = Field(
        ...,
        title=f"Feature collection of 1-{MAX_OTF_FEATURES} features",
    )
    ids: List[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _extract_ids(self):
        fc = self.feature_collection

        if fc.get("type") != "FeatureCollection":
            raise ValueError("feature_collection.type must be 'FeatureCollection'")

        features = fc.get("features")
        if not isinstance(features, list) or not features:
            raise ValueError("feature_collection.features must be a non-empty list")

        if len(features) > MAX_OTF_FEATURES:
            raise ValueError(
                "feature_collection.features can have a maxmimum of "
                f"{MAX_OTF_FEATURES} features."
            )

        ids: List[str] = []
        missing_at: List[int] = []

        for i, feat in enumerate(features):
            if not isinstance(feat, dict):
                raise ValueError(f"feature_collection.features[{i}] must be an object")

            # get ID from top level or properties as backup
            fid = feat.get("id")
            if fid is None:
                props = feat.get("properties")
                if props is not None:
                    fid = props.get("id")
                else:
                    missing_at.append(i)

            if fid is None or (isinstance(fid, str) and not fid.strip()):
                missing_at.append(i)
            else:
                ids.append(str(fid))  # coerce int -> str if needed

        if missing_at:
            raise ValueError(
                "Each feature must have a non-empty 'id'. Missing/empty at indices: "
                + ", ".join(map(str, missing_at))
            )

        if len(set(ids)) != len(ids):
            raise ValueError("Feature ids must be unique")

        # Set "ids" this way to avoid re-triggering model_validator after hook again
        object.__setattr__(self, "ids", ids)

        return self

    def compute_geometry_hash(self) -> str:
        """Compute a deterministic SHA-256 hash of the feature_collection."""
        canonical = json.dumps(
            self.feature_collection,
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
