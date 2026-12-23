import pytest

from pipelines import run_updates
from pipelines.globals import gadm_country_code_count
from pipelines.prefect_flows.common_stages import numeric_to_alpha3
from pipelines.run_updates import (
    VERSION_REQUIRED_FLOWS,
    UpdateFlow,
    _parse_bbox,
    _validate_flow_args,
    needs_cluster,
    update_flows,
)


def test_parse_bbox_parses_minx_miny_maxx_maxy():
    assert _parse_bbox("-74,-11.2,-66.5,-7").bounds == (-74.0, -11.2, -66.5, -7.0)


def test_parse_bbox_is_none_when_empty():
    assert _parse_bbox(None) is None
    assert _parse_bbox("") is None


def test_parse_bbox_rejects_wrong_coordinate_count():
    with pytest.raises(ValueError):
        _parse_bbox("-74,-11.2,-66.5")


@pytest.mark.parametrize("flow_name", VERSION_REQUIRED_FLOWS, ids=lambda f: f.value)
def test_version_required_for_versioned_flows(flow_name):
    with pytest.raises(ValueError):
        _validate_flow_args(flow_name, version=None)


@pytest.mark.parametrize(
    "flow_name",
    [f for f in UpdateFlow if f not in VERSION_REQUIRED_FLOWS],
    ids=lambda f: f.value,
)
def test_version_not_required_for_unversioned_flows(flow_name):
    _validate_flow_args(flow_name, version=None)  # must not raise


def test_cluster_is_only_created_for_remote_dask_flows():
    assert needs_cluster(UpdateFlow.DIST_UPDATE, local=False)
    assert not needs_cluster(UpdateFlow.DIST_UPDATE, local=True)
    assert not needs_cluster(UpdateFlow.AOIS_UPDATE, local=False)


def test_country_expected_groups_covers_every_iso_code():
    # flox silently drops group labels >= the expected_groups bound, so the country
    # axis must exceed the largest numeric ISO code we map.
    assert max(numeric_to_alpha3) < gadm_country_code_count


@pytest.mark.parametrize(
    "content_date", [None, "2026-9-30", "09/30/2026", "2026-02-30"]
)
def test_wur_update_requires_valid_content_date(content_date):
    with pytest.raises(ValueError, match="content_date"):
        _validate_flow_args(
            UpdateFlow.WUR_UPDATE, version="v20261018", content_date=content_date
        )


def test_wur_update_accepts_iso_content_date():
    _validate_flow_args(
        UpdateFlow.WUR_UPDATE, version="v20261018", content_date="2026-09-30"
    )


@pytest.mark.parametrize("gcsc_commit", [None, "4146ada0"])
def test_deforestation_luc_update_requires_a_full_gcsc_commit(gcsc_commit):
    with pytest.raises(ValueError, match="gcsc_commit"):
        _validate_flow_args(
            UpdateFlow.DEFORESTATION_LUC_EMISSIONS_FACTOR_UPDATE,
            version="v20261204",
            gcsc_commit=gcsc_commit,
        )


def test_deforestation_luc_update_accepts_a_full_gcsc_commit():
    _validate_flow_args(
        UpdateFlow.DEFORESTATION_LUC_EMISSIONS_FACTOR_UPDATE,
        version="v20261204",
        gcsc_commit="4146ada05c1ba75906066f275e6e6d3e309b95cc",
    )


def test_aoi_name_index_is_its_own_flow_run_without_a_cluster(monkeypatch):
    built = []
    monkeypatch.setattr(
        run_updates,
        "aoi_name_index_flow",
        lambda sources, build_date, **options: built.append(options) or "s3://index",
    )

    uris = update_flows[UpdateFlow("aoi_name_index")](refresh_importance=True)

    assert not needs_cluster(UpdateFlow("aoi_name_index"), local=False)
    assert uris == ["s3://index"]
    assert built == [{"overwrite": False, "refresh_importance": True}]
