from .viirs_fire_alerts import create

create.__doc__ = """
    VIIRS active fire alerts analytics.

    Returns the number of VIIRS active fire detections (not burned area) per
    day and confidence (low, nominal, high), for one or more GADM admin areas
    at levels 0 to 2 and a date range within the last year. Without
    alert_confidence, only high-confidence alerts are counted.

    Results are served from counts precomputed daily by admin area. Other
    area types are not supported yet.
"""
