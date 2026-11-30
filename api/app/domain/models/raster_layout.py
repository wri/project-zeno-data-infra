from dataclasses import dataclass, field


@dataclass(frozen=True)
class RasterLayout:
    """The size and grid of a raster, read from its metadata."""

    dimensions: dict[str, int]
    x_extent: tuple[float, float]
    y_extent: tuple[float, float]
    x_step: float
    y_step: float
    data_type: str
    labels: dict[str, list] = field(default_factory=dict)
    variables: dict[str, str] = field(default_factory=dict)
