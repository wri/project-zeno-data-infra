from fastapi.testclient import TestClient

from app.authentication import get_authenticator
from app.dependencies import get_raster_layouts
from app.main import app
from app.models.common.authentication import User
from app.routers.data_catalog import get_dataset_files

client = TestClient(app)


class FakeAuthenticator:
    async def get_user(self, token):
        return User(id=token, role="ADMIN", extraUserData={})


class NoLayouts:
    def layout(self, href, open_kwargs):
        return None


def files():
    return {"tree_cover_loss": {"admin_results_uri": "s3://bucket/admin.parquet"}}


def test_the_catalog_and_its_collections_are_served():
    app.dependency_overrides[get_authenticator] = FakeAuthenticator
    app.dependency_overrides[get_dataset_files] = files
    app.dependency_overrides[get_raster_layouts] = NoLayouts
    headers = {"Authorization": "Bearer admin"}
    try:
        root = client.get("/v0/stac", headers=headers)
        collection = client.get("/v0/stac/collections/tree_cover_loss", headers=headers)
        missing = client.get("/v0/stac/collections/nothing", headers=headers)
    finally:
        app.dependency_overrides.clear()

    assert root.status_code == 200
    assert root.json()["type"] == "Catalog"
    assert collection.json()["assets"]["admin_results"]["href"] == (
        "s3://bucket/admin.parquet"
    )
    assert missing.status_code == 404
