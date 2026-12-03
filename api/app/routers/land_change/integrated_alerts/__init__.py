from .integrated_alerts import create

create.__doc__ = """
    Integrated disturbance alerts analytics.

    Returns the area (hectares) of forest and vegetation disturbance alerts
    from four systems (DIST-ALERT, GLAD-L, GLAD-S2, RADD), by confidence
    (low, high, highest), for the requested AOI and date range. Alert area is
    summed by day, calendar week, calendar month or the whole range. Weekly and
    monthly steps at the edges of the range can be partial.

    For GADM admin AOIs, results are served from precomputed zonal statistics.
    For all other AOI types, statistics are computed on-the-fly.
"""
