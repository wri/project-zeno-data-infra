"""Every analysis endpoint declares the map layers that show its data."""

from app.main import app

ANALYSES_WITHOUT_MAP_LAYERS = {"deforestation_luc_emissions_factor", "dist_alerts"}


def analysis_operations():
    operations = {}
    for path, path_item in app.openapi()["paths"].items():
        if path.endswith("/analytics") and "post" in path_item:
            name = path.removesuffix("/analytics").rsplit("/", 1)[-1]
            operations[name] = path_item["post"]
    return operations


def test_each_analysis_declares_layers_with_absolute_tile_urls():
    for name, operation in analysis_operations().items():
        if name in ANALYSES_WITHOUT_MAP_LAYERS:
            continue
        layers = operation.get("x-map-layers")
        assert layers, f"{name} declares no map layers"
        for layer in layers:
            assert layer["tile_url"].startswith("https://"), name
            assert "{z}/{x}/{y}" in layer["tile_url"], name


def test_tree_cover_loss_has_a_layer_for_each_intersection():
    layers = analysis_operations()["tree_cover_loss"]["x-map-layers"]

    by_intersection = {layer.get("intersection") for layer in layers}

    assert by_intersection == {None, "driver", "fire"}
