import pytest
from fastapi.testclient import TestClient
from shapely.geometry import box

from app.authentication import get_authenticator
from app.dependencies import (
    get_aoi_geometry_repository,
    get_aoi_name_search,
    get_list_subregions,
)
from app.domain.models.aoi_match import AoiMatch
from app.domain.models.aoi_subregion import AoiSubregion
from app.domain.models.custom_aoi import CustomAoiSearchEntry
from app.domain.repositories.aoi_geometry_repository import AoiNotFoundError
from app.main import app
from app.models.common.authentication import User
from app.routers.aois import get_custom_aoi_repository_factory
from app.use_cases.aois.list_subregions import Subregions

client = TestClient(app)
ADMIN = {"Authorization": "Bearer admin"}


class FakeAuthenticator:
    async def get_user(self, token):
        roles = {"admin": "ADMIN", "user": "USER"}
        if token not in roles:
            return None
        return User(id=token, role=roles[token], extraUserData={})


class FakeNameSearch:
    def __init__(self):
        self.searches = []

    async def search(self, text, aoi_types, limit, custom_aois=()):
        self.searches.append((text, aoi_types, limit, list(custom_aois)))
        return [
            AoiMatch(
                "admin", "BRA.14", "Pará", "Pará, Brazil", (-58.9, -9.8, -46.1, 2.6)
            )
        ]


class FakeCustomAoiRepository:
    async def names_owned_by(self, user_id):
        return (
            [CustomAoiSearchEntry("home", "Home farm")] if user_id == "user-1" else []
        )


class FakeGeometryRepository:
    async def load(self, aoi):
        if aoi.ids != ["BRA.14"] and aoi.type == "admin":
            raise AoiNotFoundError(f"AOI ids not found: {aoi.ids}")
        return [box(0, 0, 1, 2)], [12.5]

    async def names(self, aoi):
        return ["Pará"]


class FakeListSubregions:
    requested: list = []

    async def within(self, parent, area_type, level, limit, offset=0):
        self.requested.append((area_type, level))
        if parent.type == "global":
            return Subregions(
                total=1,
                subregions=[AoiSubregion("admin", "BRA", "Brazil", 8.5e8)],
                next_offset=None,
            )
        if parent.ids == ["CAN"]:
            raise TimeoutError()
        if parent.ids != ["IDN"]:
            raise AoiNotFoundError(f"AOI ids not found: {parent.ids}")
        return Subregions(
            total=34,
            subregions=[
                AoiSubregion(
                    "admin", "IDN.24", "Papua", 3.2e7, (134.0, -9.1, 141.0, -2.6)
                )
            ],
            next_offset=offset + limit,
        )


@pytest.fixture
def name_index():
    index = FakeNameSearch()
    app.dependency_overrides[get_authenticator] = FakeAuthenticator
    app.dependency_overrides[get_aoi_name_search] = lambda: index
    app.dependency_overrides[get_custom_aoi_repository_factory] = lambda: (
        FakeCustomAoiRepository
    )
    app.dependency_overrides[get_aoi_geometry_repository] = FakeGeometryRepository
    app.dependency_overrides[get_list_subregions] = FakeListSubregions
    yield index
    app.dependency_overrides.clear()


@pytest.mark.parametrize(
    "headers, status", [({}, 401), ({"Authorization": "Bearer user"}, 403)]
)
def test_both_endpoints_require_an_admin(name_index, headers, status):
    search = client.get("/v0/aois/search", params={"q": "para"}, headers=headers)
    geometry = client.get("/v0/aois/admin/BRA.14", headers=headers)

    assert (search.status_code, geometry.status_code) == (status, status)


def test_search_returns_matching_aois(name_index):
    response = client.get(
        "/v0/aois/search",
        params={"q": "para", "type": "admin", "limit": 5},
        headers=ADMIN,
    )

    assert response.status_code == 200
    assert response.json()["data"] == [
        {
            "aoi_type": "admin",
            "aoi_id": "BRA.14",
            "name": "Pará",
            "display_name": "Pará, Brazil",
            "bbox": [-58.9, -9.8, -46.1, 2.6],
        }
    ]
    assert name_index.searches == [("para", ["admin"], 5, [])]


def test_long_search_text_is_rejected_before_searching(name_index):
    response = client.get("/v0/aois/search", params={"q": "a" * 101}, headers=ADMIN)

    assert response.status_code == 422
    assert name_index.searches == []


def test_search_includes_the_users_own_custom_aois(name_index):
    client.get(
        "/v0/aois/search", params={"q": "home", "user_id": "user-1"}, headers=ADMIN
    )

    assert name_index.searches[0][3] == [CustomAoiSearchEntry("home", "Home farm")]


def test_aoi_geometry_is_returned_as_a_geojson_feature(name_index):
    response = client.get("/v0/aois/admin/BRA.14", headers=ADMIN)

    assert response.status_code == 200
    feature = response.json()["data"]
    assert (feature["type"], feature["id"]) == ("Feature", "BRA.14")
    assert feature["geometry"]["type"] == "Polygon"
    assert feature["properties"] == {
        "aoi_type": "admin",
        "area_ha": 12.5,
        "name": "Pará",
        "bbox": [0.0, 0.0, 1.0, 2.0],
    }


def test_unknown_aoi_is_not_found(name_index):
    response = client.get("/v0/aois/admin/BRA.99", headers=ADMIN)

    assert response.status_code == 404


@pytest.mark.parametrize("aoi_type", ["custom_aoi", "mining_concession"])
def test_geometry_is_returned_for_custom_aois_and_concessions(name_index, aoi_type):
    response = client.get(f"/v0/aois/{aoi_type}/123", headers=ADMIN)

    assert response.status_code == 200
    assert response.json()["data"]["properties"]["aoi_type"] == aoi_type


def test_concessions_can_be_listed_as_subregions(name_index):
    response = client.get(
        "/v0/aois/admin/IDN/subregions",
        params={"subregion_type": "oil_palm_concession"},
        headers=ADMIN,
    )

    assert response.status_code == 200


def test_search_can_be_limited_to_custom_aois(name_index):
    response = client.get(
        "/v0/aois/search", params={"q": "home", "type": "custom_aoi"}, headers=ADMIN
    )

    assert response.status_code == 200
    assert name_index.searches[0][1] == ["custom_aoi"]


def test_subregions_are_listed_a_page_at_a_time(name_index):
    response = client.get(
        "/v0/aois/admin/IDN/subregions",
        params={"subregion_type": "admin_1", "limit": 1, "offset": 5},
        headers=ADMIN,
    )

    assert response.status_code == 200
    assert response.json()["total"] == 34
    assert response.json()["next_offset"] == 6
    assert response.json()["data"] == [
        {
            "aoi_type": "admin",
            "aoi_id": "IDN.24",
            "name": "Papua",
            "bbox": [134.0, -9.1, 141.0, -2.6],
        }
    ]


@pytest.mark.parametrize(
    "subregion_type, requested",
    [
        ("admin", ("admin", None)),
        ("admin_5", ("admin", 5)),
        ("protected_area", ("protected_area", None)),
    ],
)
def test_subregion_types_name_admin_levels(name_index, subregion_type, requested):
    FakeListSubregions.requested.clear()

    response = client.get(
        "/v0/aois/admin/IDN/subregions",
        params={"subregion_type": subregion_type},
        headers=ADMIN,
    )

    assert response.status_code == 200
    assert FakeListSubregions.requested == [requested]


def test_subregions_of_an_unknown_aoi_are_not_found(name_index):
    response = client.get("/v0/aois/admin/XYZ/subregions", headers=ADMIN)

    assert response.status_code == 404


def test_subregions_that_take_too_long_suggest_a_smaller_area(name_index):
    response = client.get(
        "/v0/aois/admin/CAN/subregions",
        params={"subregion_type": "mining_concession"},
        headers=ADMIN,
    )

    assert response.status_code == 503
    assert "smaller area" in response.json()["detail"]


def test_the_world_lists_countries_as_its_subregions(name_index):
    response = client.get("/v0/aois/global/global/subregions", headers=ADMIN)

    assert response.status_code == 200
    assert response.json()["data"] == [
        {"aoi_type": "admin", "aoi_id": "BRA", "name": "Brazil", "bbox": None}
    ]


def test_the_worlds_geometry_covers_the_globe(name_index):
    response = client.get("/v0/aois/global/global", headers=ADMIN)

    assert response.status_code == 200
    feature = response.json()["data"]
    assert feature["properties"]["aoi_type"] == "global"
    assert feature["geometry"]["coordinates"][0][0] in ([-180.0, -90.0], [180.0, -90.0])


def test_global_is_the_worlds_only_id(name_index):
    response = client.get("/v0/aois/global/BRA", headers=ADMIN)

    assert response.status_code == 422
