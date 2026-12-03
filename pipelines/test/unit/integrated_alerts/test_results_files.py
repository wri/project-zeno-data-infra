import pytest

from pipelines.integrated_alerts.results_files import (
    results_file_name,
    select_admin_type,
    select_dashboard_aoi_sources,
)
from pipelines.zeno_api import DashboardArea


@pytest.mark.parametrize(
    "gadm_id, expected",
    [
        ("BRA.16_1", ("admin", "BRA.16")),
        ("BRA.16.137.1_1", ("admin_subdistrict", "BRA.16.137.1")),
    ],
)
def test_admin_areas_below_district_have_a_results_file_of_their_own(gadm_id, expected):
    assert select_admin_type(gadm_id) == expected


def test_results_file_name_follows_the_results_name():
    assert (
        results_file_name("admin_subdistrict")
        == "admin_subdistrict-integrated-alerts.parquet"
    )


def _area(aoi_type, aoi_id):
    return DashboardArea(aoi_type=aoi_type, aoi_id=aoi_id)


def test_dashboard_areas_without_precomputed_results_get_their_own_sources():
    areas = [
        _area("protected_area", "351784"),
        _area("protected_area", "351784"),  # on two dashboards
        _area("key_biodiversity_area", "6060"),
        _area("indigenous_land", "BRA1038"),
        _area("admin", "IDN.12.2.12_1"),
    ]

    sources = select_dashboard_aoi_sources(areas)

    assert {name: source.aoi_ids for name, source in sources.items()} == {
        "admin_subdistrict": ("IDN.12.2.12",),
        "protected_area": ("351784",),
        "key_biodiversity_area": ("6060",),
        "indigenous_land": ("BRA1038",),
    }
    assert sources["admin_subdistrict"].aoi_type == "admin"
    assert sources["protected_area"].uri.endswith("/wdpa/v202512/aois.parquet")


def test_other_areas_are_left_out():
    areas = [
        _area("admin", "BRA.16_1"),
        _area("custom", "8f0c-saved"),
        _area("concession", "cmr-123"),
    ]

    sources = select_dashboard_aoi_sources(areas)

    assert all(source.aoi_ids == () for source in sources.values())
