from dataclasses import dataclass, field
from typing import Optional


@dataclass(frozen=True)
class PixelEncoding:
    """What a raster's stored pixel values mean: named classes, or a number
    decoded as value + offset in a unit. Stores holding several variables
    describe each by name."""

    classes: dict[int, str] = field(default_factory=dict)
    offset: Optional[float] = None
    unit: Optional[str] = None
    nodata: Optional[float] = None
    variables: dict[str, str] = field(default_factory=dict)
