from typing import ClassVar

import pytest

from app.models.common.areas_of_interest import (
    AdminAreaOfInterest,
    CustomAreaOfInterest,
    GlobalAreaOfInterest,
    ProtectedAreaOfInterest,
)

SAMPLE_FEATURE_COLLECTION = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "id": "poly_1",
            "geometry": {
                "type": "Polygon",
                "coordinates": [
                    [
                        [10.0, 0.0],
                        [10.0, 1.0],
                        [11.0, 1.0],
                        [11.0, 0.0],
                        [10.0, 0.0],
                    ]
                ],
            },
        }
    ],
}


class TestAdminAreaOfInterest:
    def test_aaoi_happy_path(self):
        assert AdminAreaOfInterest(type="admin", ids=["ETH"])

    def test_aaoi_rejects_global_as_an_admin_id(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(type="admin", ids=["global"])

    def test_the_global_area_is_its_own_type_covering_the_globe(self):
        assert GlobalAreaOfInterest().covers_globe()
        assert not AdminAreaOfInterest(type="admin", ids=["BRA"]).covers_globe()

    def test_aaoi_regex_consecutive_periods(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(type="admin", ids=["ETH.1..2"])

    def test_aaoi_accepts_ids_down_to_level_5(self):
        assert AdminAreaOfInterest(type="admin", ids=["ETH.1.2.3.4.5"])

    def test_aaoi_max_level_is_5(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(type="admin", ids=["ETH.1.2.3.4.5.6"])

    def test_aaoi_allows_up_to_50_ids_below_level_2(self):
        assert AdminAreaOfInterest(
            type="admin", ids=[f"BRA.14.1.{i}" for i in range(50)]
        )

    def test_aaoi_rejects_mixing_levels_with_and_without_precomputed_results(self):
        with pytest.raises(ValueError, match="separate requests"):
            _ = AdminAreaOfInterest(type="admin", ids=["BRA.14", "BRA.14.1.2"])

    def test_aaoi_rejects_more_than_50_ids_below_level_2(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(
                type="admin", ids=[f"BRA.14.1.{i}" for i in range(51)]
            )

    def test_aaoi_regex_no_empty_strings(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(type="admin", ids=[""])

    def test_aaoi_regex_isos_must_have_len_3(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(type="admin", ids=["US"])

    def test_aaoi_regex_sub_admins_must_be_stringified_ints(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(type="admin", ids=["USA.1.lizard"])

    def test_over_max_admin_aois(self):
        with pytest.raises(ValueError):
            _ = AdminAreaOfInterest(
                type="admin", ids=[f"BRA.14.{i}" for i in range(1200)]
            )


class TestHasPrecomputedResults:
    def test_admin_areas_down_to_level_2_have_precomputed_results(self):
        aoi = AdminAreaOfInterest(ids=["BRA", "BRA.1", "BRA.1.12"])

        assert aoi.has_precomputed_results()

    def test_admin_areas_below_level_2_have_no_precomputed_results(self):
        assert not AdminAreaOfInterest(ids=["BRA.1.12.3"]).has_precomputed_results()

    def test_other_area_types_have_no_precomputed_results(self):
        aoi = ProtectedAreaOfInterest(ids=["555625448"])

        assert not aoi.has_precomputed_results()


class TestAdminAreaOfInterestSubclass:
    def test_subclasses_can_lower_the_maximum_admin_level(self):
        class LevelTwoAdminAreaOfInterest(AdminAreaOfInterest):
            max_admin_level: ClassVar[int] = 2

        with pytest.raises(ValueError, match="admin level allowed is 2"):
            LevelTwoAdminAreaOfInterest(ids=["ETH.1.2.3"])


class TestCustomAreaOfInterestHash:
    def test_compute_geometry_hash_is_deterministic(self):
        aoi = CustomAreaOfInterest(
            feature_collection=SAMPLE_FEATURE_COLLECTION,
        )
        assert aoi.compute_geometry_hash() == aoi.compute_geometry_hash()

    def test_same_geometry_produces_same_hash(self):
        aoi1 = CustomAreaOfInterest(
            feature_collection=SAMPLE_FEATURE_COLLECTION,
        )
        aoi2 = CustomAreaOfInterest(
            feature_collection=SAMPLE_FEATURE_COLLECTION,
        )
        assert aoi1.compute_geometry_hash() == aoi2.compute_geometry_hash()

    def test_different_geometry_produces_different_hash(self):
        aoi1 = CustomAreaOfInterest(
            feature_collection=SAMPLE_FEATURE_COLLECTION,
        )
        other_fc = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "id": "poly_2",
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [20.0, 0.0],
                                [20.0, 1.0],
                                [21.0, 1.0],
                                [21.0, 0.0],
                                [20.0, 0.0],
                            ]
                        ],
                    },
                }
            ],
        }
        aoi2 = CustomAreaOfInterest(feature_collection=other_fc)
        assert aoi1.compute_geometry_hash() != aoi2.compute_geometry_hash()

    def test_hash_is_sha256_hex(self):
        aoi = CustomAreaOfInterest(
            feature_collection=SAMPLE_FEATURE_COLLECTION,
        )
        h = aoi.compute_geometry_hash()
        assert len(h) == 64
        assert all(c in "0123456789abcdef" for c in h)

    def test_over_max_custom_aois(self):
        with pytest.raises(ValueError):
            big_fc = {
                "type": "FeatureCollection",
                "features": [
                    SAMPLE_FEATURE_COLLECTION["features"][0].copy() for i in range(60)
                ],
            }
            _ = CustomAreaOfInterest(
                feature_collection=big_fc,
            )
