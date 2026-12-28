"""Request model for VIIRS fire alert counts (PZB-1633, PZB-1634).

Ordered for TDD: make each test pass, in order, with the smallest change.
Names here (module, class, ANALYTICS_NAME) are a first guess; field names are a
contract other repos will mirror, so settle them before merging.
"""

import pytest
from pydantic import ValidationError

from app.models.land_change.viirs_fire_alerts import (
    ANALYTICS_NAME,
    UNSUPPORTED_AREA_TYPE,
    ViirsFireAlertsAnalyticsIn,
)


def make_request(**overrides) -> ViirsFireAlertsAnalyticsIn:
    """A valid request, with any field replaced."""
    fields = {
        "aoi": {"type": "admin", "ids": ["BRA.14"]},
        "start_date": "2026-08-01",
        "end_date": "2026-08-31",
        **overrides,
    }
    return ViirsFireAlertsAnalyticsIn(**fields)


class TestViirsFireAlertsAnalyticsIn:
    # 1. Something exists.
    def test_analytics_name(self):
        assert ANALYTICS_NAME == "viirs_fire_alerts"
        assert make_request()._analytics_name == "viirs_fire_alerts"

    # 2. The happy path for every supported level.
    @pytest.mark.parametrize(
        "admin_id",
        ["BRA", "BRA.14", "BRA.14.3", "BRA.14.3.1", "BRA.14.3.1.2", "BRA.14.3.1.2.4"],
    )
    def test_accepts_admin_areas_at_every_level(self, admin_id):
        analytics_in = make_request(aoi={"type": "admin", "ids": [admin_id]})

        assert analytics_in.aoi.ids == [admin_id]

    # 3. AC: "Given a request without confidence ... high-confidence alerts only."
    def test_confidence_defaults_to_high_only(self):
        assert make_request().alert_confidence == ["high"]

    # 4. AC: "confidence set to one or more of low, nominal and high".
    def test_accepts_explicit_confidence_levels(self):
        analytics_in = make_request(alert_confidence=["low", "nominal"])

        assert analytics_in.alert_confidence == ["low", "nominal"]

    @pytest.mark.parametrize(
        "levels",
        [
            ["high", "nominal"],
            ["nominal", "high"],
            ["high", "nominal", "high"],
            ["nominal", "nominal", "high"],
        ],
    )
    def test_confidence_levels_are_one_of_each_from_low_to_high(self, levels):
        assert make_request(alert_confidence=levels).alert_confidence == [
            "nominal",
            "high",
        ]

    def test_the_same_confidence_levels_in_any_order_share_a_thumbprint(self):
        thumbprints = {
            make_request(alert_confidence=levels).thumbprint()
            for levels in (["high", "low"], ["low", "high"], ["low", "high", "low"])
        }

        assert len(thumbprints) == 1

    def test_rejects_an_unknown_confidence_level(self):
        # "highest" is an integrated alerts level, not a VIIRS one.
        with pytest.raises(ValidationError):
            make_request(alert_confidence=["highest"])

    def test_rejects_an_empty_confidence_list(self):
        with pytest.raises(ValidationError):
            make_request(alert_confidence=[])

    # 5. Precomputed and on-the-fly areas can't share a request.
    def test_rejects_admin_areas_above_and_below_level_2_together(self):
        with pytest.raises(ValidationError):
            make_request(aoi={"type": "admin", "ids": ["BRA.14", "BRA.14.3.1"]})

    # 6. Custom areas are counted on the fly, saved or drawn.
    @pytest.mark.parametrize(
        "aoi",
        [
            {"type": "custom_aoi", "ids": ["0b6c1f8e-3d2a-4c55-9a8e-2f4d6b7c9e10"]},
            {
                "type": "feature_collection",
                "feature_collection": {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {"id": "drawn-1"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 0]]],
                            },
                        }
                    ],
                },
            },
        ],
    )
    def test_accepts_saved_and_drawn_custom_areas(self, aoi):
        analytics_in = make_request(aoi=aoi)

        assert analytics_in.aoi.type == aoi["type"]

    @pytest.mark.parametrize(
        "area_type", ["protected_area", "key_biodiversity_area", "indigenous_land"]
    )
    def test_accepts_protected_key_biodiversity_and_indigenous_areas(self, area_type):
        analytics_in = make_request(aoi={"type": area_type, "ids": ["1"]})

        assert analytics_in.aoi.type == area_type

    # 7. Other area types get a 422 naming the supported ones; FastAPI turns a
    # ValidationError into the 422, and the router test checks that.
    def test_rejects_unsupported_area_types(self):
        with pytest.raises(ValidationError) as error:
            make_request(aoi={"type": "oil_palm_concession", "ids": ["7"]})

        # One error naming the fix, not Pydantic's union of every type's errors.
        assert [e["msg"] for e in error.value.errors()] == [
            f"Value error, {UNSUPPORTED_AREA_TYPE}"
        ]

    def test_rejects_a_bad_date(self):
        with pytest.raises(ValidationError):
            make_request(start_date="2026-13-01")

    @pytest.mark.parametrize("field", ["start_date", "end_date"])
    @pytest.mark.parametrize("value", ["2026-02-30", "2026-04-31", "2025-02-29"])
    def test_rejects_a_date_not_on_the_calendar(self, field, value):
        # The pattern allows these; the calendar doesn't.
        dates = {"start_date": "2025-01-01", "end_date": "2026-12-31", field: value}
        with pytest.raises(ValidationError) as error:
            make_request(**dates)

        assert f"{value} is not a valid calendar date" in str(error.value)

    def test_accepts_a_leap_day(self):
        assert make_request(end_date="2028-02-29").end_date == "2028-02-29"

    def test_accepts_unpadded_months_and_days(self):
        assert make_request(start_date="2026-8-1").start_date == "2026-8-1"

    def test_rejects_an_end_date_before_the_start_date(self):
        with pytest.raises(ValidationError) as error:
            make_request(start_date="2026-08-11", end_date="2026-08-01")

        assert "end_date must be on or after start_date" in str(error.value)

    def test_accepts_a_one_day_range(self):
        analytics_in = make_request(start_date="2026-08-10", end_date="2026-08-10")

        assert analytics_in.start_date == analytics_in.end_date

    def test_accepts_a_start_date_long_before_the_data(self):
        # The counts cover the last 365 days, but a window reaching further
        # back isn't an error: the result's metadata states where they begin.
        assert make_request(start_date="2020-01-01").start_date == "2020-01-01"

    def test_rejects_year_only_date(self):
        # VIIRS alerts requires full YYYY-MM-DD dates, not year-only.
        with pytest.raises(ValidationError):
            ViirsFireAlertsAnalyticsIn(
                aoi={"type": "admin", "ids": ["IDN.24.9"]},
                start_date="2024",
                end_date="2024-12-31",
            )
